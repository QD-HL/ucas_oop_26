#!/usr/bin/env python3
"""
Ripple 3.3 弱网对照实验脚本（Baseline 468e9cb vs Phase 2）。
在 WSL2 / Linux 下以 3 节点星形集群 + 1 客户端运行，使用 tc netem 模拟多种边缘弱网，
采集端到端总耗时、单次写入 P50/P95 延迟、tcpdump 实测 TCP 载荷/IPv4 字节数、
TCP 重传次数以及三节点 /Config/Get 一致性。
"""
import hashlib
import json
import os
import signal
import socket
import struct
import subprocess
import sys
import time
import urllib.parse
import urllib.request
import zlib
from collections import Counter, defaultdict

BASE_EXP_DIR = "/var/tmp/ripple_base_exp"
P2_EXP_DIR = "/var/tmp/ripple_p2_exp"
OUT_DIR = "/var/tmp/ripple_weaknet_out"
os.makedirs(OUT_DIR, exist_ok=True)

MSG_TYPES = {
    0: "HEARTBEAT_REQUEST",
    1: "HEARTBEAT_RESPONSE",
    2: "ACK_REQUEST",
    3: "ACK_RESPONSE",
    4: "SYNC_REQUEST",
    5: "SYNC_RESPONSE",
    6: "DELETE_REQUEST",
    7: "DELETE_RESPONSE",
    8: "GET_REQUEST",
    9: "GET_RESPONSE",
    10: "PUT_REQUEST",
    11: "PUT_RESPONSE",
    12: "SUBSCRIBE_REQUEST",
    13: "SUBSCRIBE_RESPONSE",
    14: "UNSUBSCRIBE_REQUEST",
    15: "UNSUBSCRIBE_RESPONSE",
    16: "INCREMENTAL_UPDATE_REQUEST",
    17: "INCREMENTAL_UPDATE_RESPONSE",
    18: "DISPATCH_REQUEST",
    19: "DISPATCH_RESPONSE",
    20: "GET_CLIENT_LIST_REQUEST",
    21: "GET_CLIENT_LIST_RESPONSE",
    22: "SYSTEM_INFO_REQUEST",
    23: "SYSTEM_INFO_RESPONSE",
}


def make_json_payload(target_bytes: int) -> str:
    parts = ['{"services":[']
    length = len(parts[0])
    i = 0
    while length < target_bytes - 2:
        entry = f'{"," if i > 0 else ""}{{"id":{i},"host":"10.0.0.{(i % 250) + 1}","port":3001,"ok":true}}'
        parts.append(entry)
        length += len(entry)
        i += 1
    parts.append("]}")
    return "".join(parts)


def wait_port(port: int, timeout: float = 15.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.2)
    raise RuntimeError(f"Port {port} did not open within {timeout}s")


def http_post(url: str, data: dict):
    encoded = urllib.parse.urlencode(data).encode("utf-8")
    req = urllib.request.Request(url, data=encoded, method="POST")
    with urllib.request.urlopen(req, timeout=30) as resp:
        return resp.status, resp.read().decode("utf-8", errors="ignore")


def http_get(url: str):
    with urllib.request.urlopen(url, timeout=30) as resp:
        return resp.status, resp.read().decode("utf-8", errors="ignore")


def setup_netem(netem_args: str) -> str:
    """Attach tc netem ONLY to Ripple data ports (3001-3003, 5001) if u32 works; else root."""
    subprocess.run(["tc", "qdisc", "del", "dev", "lo", "root"], stderr=subprocess.DEVNULL)
    try:
        subprocess.check_call(["tc", "qdisc", "add", "dev", "lo", "root", "handle", "1:", "prio"], stderr=subprocess.DEVNULL)
        subprocess.check_call(
            ["tc", "qdisc", "add", "dev", "lo", "parent", "1:3", "handle", "30:", "netem"] + netem_args.split(),
            stderr=subprocess.DEVNULL,
        )
        for port in (3001, 3002, 3003, 5001):
            for direction in ("dport", "sport"):
                subprocess.check_call(
                    [
                        "tc", "filter", "add", "dev", "lo", "protocol", "ip",
                        "parent", "1:0", "prio", "3", "u32",
                        "match", "ip", "protocol", "6", "0xff",
                        "match", "ip", direction, str(port), "0xffff",
                        "flowid", "1:3",
                    ],
                    stderr=subprocess.DEVNULL,
                )
        return "port-filtered(3001-3003,5001)"
    except Exception:
        subprocess.run(["tc", "qdisc", "del", "dev", "lo", "root"], stderr=subprocess.DEVNULL)
        subprocess.check_call(["tc", "qdisc", "add", "dev", "lo", "root", "netem"] + netem_args.split())
        return "root-lo"


def clear_netem():
    subprocess.run(["tc", "qdisc", "del", "dev", "lo", "root"], stderr=subprocess.DEVNULL)


def parse_pcap(pcap_path: str, mode: str):
    with open(pcap_path, "rb") as f:
        raw = f.read()
    magic = struct.unpack("<I", raw[:4])[0]
    endian = "<" if magic == 0xA1B2C3D4 else ">"
    linktype = struct.unpack(endian + "I", raw[20:24])[0]
    offset = 24

    streams = defaultdict(dict)
    ipv4_total_bytes = 0
    tcp_data_packets = 0
    retransmissions = 0
    retrans_bytes = 0
    total_packets = 0

    while offset + 16 <= len(raw):
        _, _, incl_len, _ = struct.unpack(endian + "IIII", raw[offset : offset + 16])
        offset += 16
        pkt = raw[offset : offset + incl_len]
        offset += incl_len
        total_packets += 1

        if linktype == 1:
            if len(pkt) < 14 or struct.unpack("!H", pkt[12:14])[0] != 0x0800:
                continue
            ip_off = 14
        elif linktype == 113:
            ip_off = 16
        elif linktype == 0:
            ip_off = 4
        else:
            ip_off = 14

        ip_hdr = pkt[ip_off:]
        if len(ip_hdr) < 20 or (ip_hdr[0] >> 4) != 4:
            continue
        ihl = (ip_hdr[0] & 0x0F) * 4
        total_len = struct.unpack("!H", ip_hdr[2:4])[0]
        if ip_hdr[9] != 6:
            continue
        ipv4_total_bytes += total_len
        src_ip = socket.inet_ntoa(ip_hdr[12:16])
        dst_ip = socket.inet_ntoa(ip_hdr[16:20])

        tcp = ip_hdr[ihl:total_len]
        if len(tcp) < 20:
            continue
        sport, dport, seq, _, off_flags = struct.unpack("!HHIIH", tcp[:14])
        tcp_hdr_len = ((off_flags >> 12) & 0x0F) * 4
        payload = tcp[tcp_hdr_len:]
        if payload:
            tcp_data_packets += 1
            key = (src_ip, sport, dst_ip, dport)
            if seq in streams[key]:
                retransmissions += 1
                retrans_bytes += len(payload)
                if len(payload) > len(streams[key][seq]):
                    streams[key][seq] = payload
            else:
                streams[key][seq] = payload

    frame_counts = Counter()
    compressed_frames = 0
    total_tcp_payload = 0
    parse_errors = 0

    for _, segs in streams.items():
        ordered = sorted(segs.items())
        buf = bytearray()
        cur_seq = None
        for seq, data in ordered:
            if cur_seq is None:
                buf.extend(data)
                cur_seq = seq + len(data)
            elif seq >= cur_seq:
                buf.extend(data)
                cur_seq = seq + len(data)
            elif seq + len(data) > cur_seq:
                buf.extend(data[cur_seq - seq :])
                cur_seq = seq + len(data)

        total_tcp_payload += len(buf)
        pos = 0
        n = len(buf)
        while pos < n:
            if mode == "baseline":
                if pos + 4 > n:
                    parse_errors += 1
                    break
                plen = struct.unpack("!I", buf[pos : pos + 4])[0]
                pos += 4
                if pos + plen > n:
                    parse_errors += 1
                    break
                msg_type = buf[pos]
                pos += plen
            else:
                header = 0
                shift = 0
                ok = False
                while pos < n and shift < 35:
                    b = buf[pos]
                    pos += 1
                    header |= (b & 0x7F) << shift
                    if (b & 0x80) == 0:
                        ok = True
                        break
                    shift += 7
                if not ok:
                    parse_errors += 1
                    break
                compressed = (header & 1) == 1
                plen = header >> 1
                if pos + plen > n:
                    parse_errors += 1
                    break
                body = bytes(buf[pos : pos + plen])
                pos += plen
                if compressed:
                    compressed_frames += 1
                    try:
                        body = zlib.decompress(body)
                    except Exception:
                        parse_errors += 1
                        break
                msg_type = body[0]
            frame_counts[MSG_TYPES.get(msg_type, f"TYPE_{msg_type}")] += 1

    return {
        "sha256": hashlib.sha256(raw).hexdigest(),
        "total_packets": total_packets,
        "tcp_data_packets": tcp_data_packets,
        "retransmissions": retransmissions,
        "retrans_bytes": retrans_bytes,
        "ipv4_bytes": ipv4_total_bytes,
        "tcp_payload_bytes": total_tcp_payload,
        "total_frames": sum(frame_counts.values()),
        "compressed_frames": compressed_frames,
        "parse_errors": parse_errors,
        "frame_counts": dict(frame_counts),
    }


def percentile(values, p):
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, max(0, int(round((p / 100.0) * (len(s) - 1)))))
    return s[idx]


def run_single(scenario_id: str, mode: str, value_str: str, writes_a: int, writes_b: int, netem_args: str):
    exp_dir = BASE_EXP_DIR if mode == "baseline" else P2_EXP_DIR
    run_dir = f"/var/tmp/ripple_run_{mode}"
    os.makedirs(run_dir, exist_ok=True)
    for fn in os.listdir(run_dir):
        os.remove(os.path.join(run_dir, fn))

    pcap_path = os.path.join(OUT_DIR, f"weaknet-{scenario_id}-{mode}.pcap")
    if os.path.exists(pcap_path):
        os.remove(pcap_path)

    nodes_arg = "1:127.0.0.1:3001,2:127.0.0.1:3002,3:127.0.0.1:3003"
    server_cp = f"{exp_dir}/server/ripple-server.jar:{exp_dir}/server/lib/*"
    client_cp = f"{exp_dir}/client/ripple-client.jar:{exp_dir}/client/lib/*"
    procs = []

    try:
        clear_netem()
        for sid in (1, 2, 3):
            lf = open(f"{run_dir}/s{sid}.log", "w")
            p = subprocess.Popen(
                [
                    "java", "-Xmx256m",
                    f"-DstorageLocation={run_dir}/db_s{sid}.sqlite",
                    f"-DapiPort={3000 + sid}", f"-DuiPort={8000 + sid}",
                    "-Dprotocol=star", f"-Did={sid}", "-Daddress=127.0.0.1",
                    f"-Dnodes={nodes_arg}", "-cp", server_cp, "ripple.server.Main",
                ],
                stdout=lf, stderr=subprocess.STDOUT,
            )
            procs.append((p, lf))

        for port in (3001, 3002, 3003, 8001, 8002, 8003):
            wait_port(port)

        clf = open(f"{run_dir}/c1.log", "w")
        cp = subprocess.Popen(
            [
                "java", "-Xmx256m",
                f"-DstorageLocation={run_dir}/db_c1.sqlite",
                "-DapiPort=5001", "-DuiPort=8011", "-DnodeSelector=hashing",
                "-Daddress=127.0.0.1", f"-Dnodes={nodes_arg}",
                "-cp", client_cp, "ripple.client.Main",
            ],
            stdout=clf, stderr=subprocess.STDOUT,
        )
        procs.append((cp, clf))
        for port in (5001, 8011):
            wait_port(port)

        # Wait for all 3 servers to finish initial heartbeat handshake
        time.sleep(6.5)

        netem_scope = setup_netem(netem_args)
        time.sleep(0.3)

        td_lf = open(f"{run_dir}/tcpdump.log", "w")
        td = subprocess.Popen(
            [
                "tcpdump", "-i", "lo", "-nn", "-w", pcap_path,
                "tcp and (port 3001 or port 3002 or port 3003 or port 5001)",
            ],
            stdout=td_lf, stderr=subprocess.STDOUT,
        )
        time.sleep(0.5)

        latencies_ms = []
        t0 = time.perf_counter()
        http_post("http://127.0.0.1:8011/Subscription/Add", {"applicationName": "demo", "key": "hello"})

        for i in range(writes_a):
            wt0 = time.perf_counter()
            http_post("http://127.0.0.1:8011/Config/Add", {"applicationName": "demo", "key": "hello", "value": value_str})
            latencies_ms.append((time.perf_counter() - wt0) * 1000.0)

        for i in range(writes_b):
            wt0 = time.perf_counter()
            http_post("http://127.0.0.1:8011/Config/Add", {"applicationName": "demo", "key": f"k{i}", "value": value_str})
            latencies_ms.append((time.perf_counter() - wt0) * 1000.0)

        # Final sentinel write to measure true 3-node cluster convergence across tc netem
        sentinel_key = f"z_end_{scenario_id}_{mode}"
        http_post("http://127.0.0.1:8011/Config/Add", {"applicationName": "demo", "key": sentinel_key, "value": value_str})
        submit_elapsed_ms = (time.perf_counter() - t0) * 1000.0

        # Poll UI ports (unthrottled by port-filtered netem) until all 3 servers converge
        consistency = {"server-1": False, "server-2": False, "server-3": False}
        deadline = time.perf_counter() + 8.0
        while time.perf_counter() < deadline:
            for sid in (1, 2, 3):
                if not consistency[f"server-{sid}"]:
                    try:
                        _, body = http_get(f"http://127.0.0.1:{8000 + sid}/Config/Get")
                        if sentinel_key in body:
                            consistency[f"server-{sid}"] = True
                    except Exception:
                        pass
            if all(consistency.values()):
                break
            time.sleep(0.05)

        convergence_ms = (time.perf_counter() - t0) * 1000.0
        time.sleep(0.8)

        td.send_signal(signal.SIGINT)
        td.wait(timeout=5)
        td_lf.close()

        clear_netem()

        pcap_stats = parse_pcap(pcap_path, mode)
        result = {
            "scenario": scenario_id,
            "mode": mode,
            "netem": netem_args,
            "netem_scope": netem_scope,
            "writes": writes_a + writes_b + 1,
            "value_bytes": len(value_str.encode("utf-8")),
            "submit_elapsed_ms": round(submit_elapsed_ms, 1),
            "convergence_ms": round(convergence_ms, 1),
            "p50_ms": round(percentile(latencies_ms, 50), 1),
            "p95_ms": round(percentile(latencies_ms, 95), 1),
            "consistency": consistency,
            **pcap_stats,
        }
        print(
            f"[{scenario_id} | {mode:8s}] scope={netem_scope} | converge={result['convergence_ms']:7.1f} ms "
            f"(submit={result['submit_elapsed_ms']:5.1f} ms) | "
            f"TCP={result['tcp_payload_bytes']:7d} B | IPv4={result['ipv4_bytes']:7d} B | "
            f"frames={result['total_frames']:3d} (comp={result['compressed_frames']:3d}, err={result['parse_errors']}) | "
            f"retrans={result['retransmissions']:2d} | ok={all(consistency.values())}",
            flush=True,
        )
        return result
    finally:
        clear_netem()
        for p, lf in procs:
            try:
                p.terminate()
                p.wait(timeout=3)
            except Exception:
                p.kill()
            lf.close()
        time.sleep(0.5)


def main():
    json1k = make_json_payload(1024)
    json8k = make_json_payload(8192)
    scenarios = [
        ("S1-256kbps-30ms-4B", "test", 15, 15, "delay 30ms rate 256kbit"),
        ("S2-1Mbps-20ms-1KiB", json1k, 15, 15, "delay 20ms rate 1mbit"),
        ("S3-1Mbps-20ms-8KiB", json8k, 8, 7, "delay 20ms rate 1mbit"),
        ("S4-1Mbps-50ms-loss1pct-1KiB", json1k, 10, 10, "delay 50ms 10ms loss 1% rate 1mbit"),
        ("S5-1Mbps-50ms-loss2pct-8KiB", json8k, 6, 6, "delay 50ms 10ms loss 2% rate 1mbit"),
    ]
    all_results = []
    for sid, val, wa, wb, netem in scenarios:
        for mode in ("baseline", "phase2"):
            res = run_single(sid, mode, val, wa, wb, netem)
            all_results.append(res)

    summary_path = os.path.join(OUT_DIR, "weaknet_results.json")
    with open(summary_path, "w", encoding="utf-8") as f:
        json.dump(all_results, f, ensure_ascii=False, indent=2)
    print(f"\nSaved JSON summary to {summary_path}", flush=True)


if __name__ == "__main__":
    main()
