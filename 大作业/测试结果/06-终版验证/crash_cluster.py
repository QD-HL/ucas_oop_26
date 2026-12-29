"""Run only inside a fresh, IPv4 loopback-only Linux network namespace.
Three separate JVMs, file-backed SQLite, unmodified Main. No manual retry or DB edits.
"""
import contextlib, io, json, os, socket, socketserver, sqlite3, subprocess
import sys, tempfile, threading, time, uuid, zlib
from pathlib import Path

HOST = '127.0.0.1'
PORT = {1: 6101, 2: 6102, 3: 6103}
GATE = 6113
NODES = f'1:{HOST}:6101,2:{HOST}:6102,3:{HOST}:{GATE}'
gate_mode = 'open'
trace = []
procs = {}


def require(cond, msg):
    if not cond:
        raise AssertionError(msg)


def until(check, label, seconds=39):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        require(all(p.poll() is None for p in procs.values()), 'JVM exited early')
        if check():
            return
        time.sleep(.05)
    raise TimeoutError(label + ' ' + str(trace[-6:]))


def var(n):
    return bytes([n]) if n < 128 else bytes([128 | (n & 127)]) + var(n >> 7)


def string(s):
    b = s.encode()
    return var(len(b)) + b


def read_exact(f, n):
    b = f.read(n)
    if len(b) != n:
        raise EOFError
    return b


def number(f):
    n = 0
    for shift in range(0, 35, 7):
        b = read_exact(f, 1)[0]
        n |= (b & 127) << shift
        if b < 128:
            return n
    raise ValueError('varint')


def field(f):
    n = number(f)
    return None if n == 2147483647 else read_exact(f, n).decode()


def frame(f):
    h = number(f)
    b = read_exact(f, h >> 1)
    return var(h) + b, zlib.decompress(b) if h & 1 else b


class Proxy(socketserver.BaseRequestHandler):
    def handle(self):
        try:
            with socket.create_connection((HOST, PORT[3]), timeout=1) as dst:
                dst.settimeout(None)
                src = self.request
                ids = {}

                def pipe(left, right):
                    try:
                        with left.makefile('rb') as f:
                            while True:
                                raw, body = frame(f)
                                typ = body[0]
                                mode = gate_mode
                                if typ == 4:
                                    mid = str(uuid.UUID(bytes=body[17:33]))
                                    ids[body[1:17]] = mid
                                    trace.append((mode, 'sync', mid, len(raw)))
                                    if mode == 'cut':
                                        break  # complete request read, nothing forwarded to C
                                elif typ == 5:
                                    mid = ids.pop(body[1:17])
                                    trace.append((mode, 'reply', mid, len(raw), body[17]))
                                    if mode == 'no_reply':
                                        continue  # drop just the response, keep TCP alive
                                right.sendall(raw)
                    except (OSError, EOFError):
                        pass
                    finally:
                        for side in (left, right):
                            with contextlib.suppress(OSError):
                                side.shutdown(socket.SHUT_RDWR)
                t = threading.Thread(target=pipe, args=(dst, src), daemon=True)
                t.start()
                pipe(src, dst)
                t.join(2)
        except OSError:
            pass


def call(i, typ, key, tail=b''):
    rid = uuid.uuid4().bytes
    body = bytes([typ]) + rid + string('audit') + string(key) + tail
    with socket.create_connection((HOST, PORT[i]), timeout=5) as sock, sock.makefile('rb') as f:
        sock.sendall(var(len(body) << 1) + body)
        _, ans = frame(f)
    require(ans[:17] == bytes([typ + 1]) + rid, 'wrong response')
    if typ == 8:
        data = io.BytesIO(ans[17:])
        require(field(data) == 'audit' and field(data) == key, 'GET key')
        return field(data)
    require(ans[17:] == b'\1', 'write rejected')


def query(i, sql):
    with contextlib.closing(sqlite3.connect(f'n{i}.db', timeout=5)) as conn:
        return conn.execute(sql).fetchall()


def ids(i):
    return {r[0] for r in query(i, 'SELECT uuid FROM message UNION SELECT uuid FROM retired')}


def missing(peer=3):
    return {mid for mid, a in query(1, 'SELECT message_uuid,ack_nodes FROM ack') if peer not in json.loads(a)}


def snapshot(i):
    m, a, r = [query(i, 'SELECT count(*) FROM ' + t)[0][0] for t in ('message', 'ack', 'retired')]
    require(query(i, 'PRAGMA integrity_check') == [('ok',)], 'integrity')
    require(not query(i, 'PRAGMA foreign_key_check'), 'broken reference')
    require(query(i, 'SELECT count(*) FROM message m JOIN ack a ON a.message_uuid=m.uuid')[0][0] == a, 'orphan')
    return dict(live=m, progress=a, retired=r, file_bytes=Path(f'n{i}.db').stat().st_size)


def start(i):
    with open(f'node{i}.log', 'a') as log:
        procs[i] = subprocess.Popen(['java', '-Xmx128m', '-XX:ActiveProcessorCount=2',
            '-Dio.netty.eventLoopThreads=2', '-Djava.net.preferIPv4Stack=true',
            '-Dorg.slf4j.simpleLogger.defaultLogLevel=warn', f'-Did={i}', f'-Dnodes={NODES}',
            f'-Daddress={HOST}', f'-DapiPort={PORT[i]}', '-DuiPort=0',
            f'-DstorageLocation=n{i}.db', '-Dprotocol=star', '-jar', jar],
            stdout=log, stderr=subprocess.STDOUT)


def ready(i):
    try:
        with socket.create_connection((HOST, PORT[i]), timeout=.5):
            return True
    except OSError:
        return False


def kill(i):
    p = procs.pop(i)
    p.kill()
    require(p.wait(timeout=8) == -9, 'expected SIGKILL')


def values(i):
    return [call(i, 8, key) for key in ('versions', 'delta', 'deleted')]


def run(n):
    global gate_mode
    trace.clear()
    gate_mode = 'open'
    for i in (2, 3, 1):
        start(i)
    until(lambda: all(ready(i) for i in PORT), 'startup')
    time.sleep(1.7)
    call(1, 10, 'warm', string('ready'))
    until(lambda: not missing() and not missing(2) and len(ids(3)) == 1, 'warm-up')
    warm = ids(3)
    trace.clear()
    gate_mode = 'cut'
    call(1, 10, 'versions', string('v00'))
    until(lambda: any(e[0] == 'cut' for e in trace), 'pre-write disconnect')
    require(ids(3) == warm and len(missing()) == 1, 'false confirmation')
    kill(3)
    for i in range(1, 12):
        call(1, 10, 'versions', string('v%02d' % i))
    call(1, 10, 'delta', string('base'))
    base = query(1, "SELECT uuid FROM message WHERE item_key='delta'")[0][0]
    for i in range(1, 21):
        call(1, 16, 'delta', uuid.UUID(base).bytes + b'\0' + string('+' + str(i)))
    call(1, 10, 'deleted', string('old'))
    call(1, 6, 'deleted')
    expected = ['v11', 'base+20', None]
    require(values(1) == expected, 'local GET')
    until(lambda: not missing(2), 'healthy B')
    pending = missing()
    require(pending == ids(1) - warm and len(pending) == 35, 'lost pending message')
    kill(1)
    a0 = snapshot(1)
    require(missing() == pending and ids(3) == warm, 'cold snapshot')
    gate_mode = 'no_reply'
    start(3)
    until(lambda: ready(3), 'C restart')
    t = time.monotonic()
    start(1)
    until(lambda: {e[2] for e in trace if e[0:2] == ('no_reply','reply') and e[4] == 0} == pending,
          'C must commit all 35 before reply loss')
    t1 = round(time.monotonic() - t, 3)
    require(ids(3) == warm | pending and missing() == pending, 'missed ACK or content')
    require(values(3) == expected, 'GET before second crash')
    kill(1)
    kill(3)
    c0 = snapshot(3)
    require(missing() == pending and ids(3) == warm | pending, 'receipt lost on crash')
    gate_mode = 'open'
    start(3)
    until(lambda: ready(3), 'cold restart C')
    require(values(3) == expected, 'GET after restart before catch-up')
    t = time.monotonic()
    start(1)
    until(lambda: not missing(), 'ACK convergence')
    t2 = round(time.monotonic() - t, 3)
    require({e[2] for e in trace if e[:2] == ('open','reply') and e[4] == 1} == pending, 'missing duplicate receipt')
    require(all(e[4] == 1 for e in trace if e[:2] == ('open','reply')), 'double insertion')
    for i in PORT:
        require(values(i) == expected and ids(i) == warm | pending, 'wrong state at ' + str(i))
    final = [snapshot(i) for i in PORT]
    require(all(s['live'] == 10 and s['retired'] == 26 for s in final), 'GC')
    return dict(round=n, pending=len(pending), A_cold=a0, C_cold=c0, final=final,
                first_recovery_s=t1, ack_recovery_s=t2, values=expected,
                transport=trace.copy())


if __name__ == '__main__':
    require(os.environ.get('RIPPLE_LAB') == 'private-lo' and socket.if_nameindex() == [(1,'lo')]
            and len(Path('/proc/self/net/route').read_text().splitlines()) == 1, 'private network required')
    jar = str(Path(sys.argv[1]).resolve(strict=True))
    with socketserver.ThreadingTCPServer((HOST, GATE), Proxy) as server:
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
        for rep in range(1, int(sys.argv[2]) + 1):
            with tempfile.TemporaryDirectory() as work, contextlib.chdir(work):
                try:
                    print(json.dumps(run(rep)), flush=True)
                except BaseException:
                    for log in Path('.').glob('*.log'):
                        print(log, log.read_text()[-1800:], file=sys.stderr)
                    raise
                finally:
                    for i in list(procs):
                        kill(i)
        server.shutdown()
