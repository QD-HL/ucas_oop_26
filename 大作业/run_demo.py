"""Start three Ripple servers and one client. Python 3.12+ and JDK 17.
Use --smoke for a disposable, automatically checked installation.
"""
from contextlib import ExitStack, closing
from pathlib import Path
import argparse
import json
import shutil
import socket
import sqlite3
import subprocess as sp
import sys
import tarfile
import tempfile
import time
import urllib.request

ROOT = Path(__file__).resolve().parent
HOST = '127.0.0.1'
NODES = ','.join(f'{i}:{HOST}:{6200+i}' for i in (1, 2, 3))
WEB = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def unpack(role, tmp):
    filename = f'ripple-{role}-publish.tar.gz'
    archive = ROOT/'代码'/f'ripple-{role}'/'target'/filename
    if not archive.is_file():
        archive = ROOT/'运行包'/filename
    if not archive.is_file():
        raise SystemExit('请先在“代码”目录运行 mvn -B package。')
    with tarfile.open(archive) as src:
        src.extractall(tmp/role, filter='data')
    return tmp/role/f'ripple-{role}.jar'


def stop(p):
    if p.poll() is not None:
        return
    p.terminate()
    try:
        p.wait(timeout=8)
    except sp.TimeoutExpired:
        p.kill()
        p.wait()


def launch(stack, jar, index, data):
    log = stack.enter_context((data/f'node{index}.log').open('ab'))
    p = sp.Popen(['java', '-Xmx192m', '-XX:ActiveProcessorCount=2',
                  '-Dio.netty.eventLoopThreads=2', '-Dorg.slf4j.simpleLogger.defaultLogLevel=warn',
                  '-Djava.net.preferIPv4Stack=true', f'-Daddress={HOST}', f'-Dnodes={NODES}',
                  f'-Did={index}', '-Dprotocol=star',f'-DapiPort={6200+index}',
                  f'-DuiPort={8200+index}', f'-DstorageLocation=node{index}.sqlite',
                  '-jar', str(jar)], cwd=data, stdout=log, stderr=sp.STDOUT,
                 creationflags=getattr(sp, 'CREATE_NO_WINDOW', 0))
    stack.callback(stop, p)
    return p


def wait_until(procs, test, what):
    end = time.monotonic() + 65
    while time.monotonic() < end:
        for i,p in enumerate(procs,1):
            if p.poll() is not None:
                raise RuntimeError(f'进程 {i} 已退出，请查看 node{i}.log。')
        try:
            if test():
                return
        except (OSError, sqlite3.OperationalError):
            pass
        time.sleep(.25)
    raise RuntimeError('等待超时，未完成' + what)


def online(i):
    with WEB.open(f'http://{HOST}:{8200+i}/', timeout=2) as page:
        return page.status == 200 and len(page.read()) > 100


def delivered(data):
    ids = set()
    for i in (1,2,3):
        with closing(sqlite3.connect(data/f'node{i}.sqlite')) as db:
            rows = db.execute("SELECT uuid,new_value FROM message WHERE item_application_name='demo' "
                              "AND item_key='mode'").fetchall()
            if len(rows) != 1 or rows[0][1] != 'ready':
                return False
            ids.add(rows[0][0])
            if i == 1:
                row = db.execute('SELECT ack_nodes FROM ack WHERE message_uuid=?',(rows[0][0],)).fetchone()
                if not row or set(json.loads(row[0])) != {1,2,3}:
                    return False
    return len(ids) == 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--smoke', action='store_true', help='在临时库写入一条配置，核对三个副本后退出')
    parser.add_argument('--data', type=Path, default=ROOT/'演示数据', help='保存四份独立数据库的目录')
    args = parser.parse_args()
    if sys.version_info < (3,12) or not shutil.which('java'):
        raise SystemExit('需要 Python 3.12 或更高版本，并将 JDK 17 的 java 加入 PATH。')
    with ExitStack() as stack:
        tmp = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix='ripple-demo-')))
        data = tmp/'smoke' if args.smoke else args.data.resolve()
        data.mkdir(parents=True, exist_ok=True)
        print('数据目录', data, flush=True)
        for base in (6200,8200):
            for i in range(1,5):
                with socket.socket() as sock:
                    try:
                        sock.bind((HOST,base+i))
                    except OSError as exc:
                        raise SystemExit(f'端口 {base+i} 不可用。') from exc
        server, client = unpack('server',tmp), unpack('client',tmp)
        procs = [launch(stack,server,i,data) for i in range(1,4)]
        wait_until(procs, lambda: all(online(i) for i in (1,2,3)), '服务端启动')
        procs.append(launch(stack,client,4,data))
        wait_until(procs, lambda: online(4), '客户端启动')
        print('服务端 http://127.0.0.1:8201/   http://127.0.0.1:8202/   http://127.0.0.1:8203/')
        print('客户端 http://127.0.0.1:8204/', flush=True)
        if args.smoke:
            with WEB.open(f'http://{HOST}:8201/Config/Add',
                          data=b'applicationName=demo&key=mode&value=ready',timeout=8) as page:
                page.read()
            wait_until(procs,lambda: delivered(data),'三个副本写入与确认')
            print('PASS  4 个页面可用，三库 UUID 与值一致，源节点确认集为 {1,2,3}。')
            return
        print('按 Ctrl+C 停止本次启动的四个进程。再次运行将复用上述目录中的数据库。',flush=True)
        while all(p.poll() is None for p in procs):
            time.sleep(.5)
        raise RuntimeError('有节点已退出，请检查数据目录中的日志。')


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        print('已停止。')
