#!/usr/bin/env python3
"""
Ripple 3.3 多客户端订阅扇出真机实测脚本（Baseline 468e9cb vs Phase 2）。
在 WSL2 / Linux 下启动 3 个 ripple-server + k=1/2/4/8 个独立 ripple-client 进程，
全部客户端订阅同一配置键后由 client-1 连续写入 20 次（4B 短配置与 ~1KiB JSON），
通过 tcpdump 抓包实测线上 TCP 载荷、IPv4 总字节与帧数分布。
"""
import json
import os
import shutil
import signal
import subprocess
import sys
import time

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, SCRIPT_DIR)
import run_weaknet_benchmark as wb

OUT_DIR = "/var/tmp/ripple_fanout_out"
DEST_DIR = os.path.abspath(os.path.join(SCRIPT_DIR, "..", "04-多客户端扇出实测", "pcap"))
os.makedirs(OUT_DIR, exist_ok=True)
os.makedirs(DEST_DIR, exist_ok=True)


def run_fanout_cluster(k: int, mode: str, json1k: str, writes: int = 20):
    exp_dir = wb.BASE_EXP_DIR if mode == "baseline" else wb.P2_EXP_DIR
    run_dir = f"/var/tmp/ripple_fanout_run_{mode}_k{k}"
    os.makedirs(run_dir, exist_ok=True)
    for fn in os.listdir(run_dir):
        os.remove(os.path.join(run_dir, fn))

    nodes_arg = "1:127.0.0.1:3001,2:127.0.0.1:3002,3:127.0.0.1:3003"
    server_cp = f"{exp_dir}/server/ripple-server.jar:{exp_dir}/server/lib/*"
    client_cp = f"{exp_dir}/client/ripple-client.jar:{exp_dir}/client/lib/*"
    procs = []
    results = []

    try:
        wb.clear_netem()
        # Start 3 servers
        for sid in (1, 2, 3):
            lf = open(f"{run_dir}/s{sid}.log", "w")
            p = subprocess.Popen(
                [
                    "java", "-Xmx128m",
                    f"-DstorageLocation={run_dir}/db_s{sid}.sqlite",
                    f"-DapiPort={3000 + sid}", f"-DuiPort={8000 + sid}",
                    "-Dprotocol=star", f"-Did={sid}", "-Daddress=127.0.0.1",
                    f"-Dnodes={nodes_arg}", "-cp", server_cp, "ripple.server.Main",
                ],
                stdout=lf, stderr=subprocess.STDOUT,
            )
            procs.append((p, lf))

        for port in (3001, 3002, 3003, 8001, 8002, 8003):
            wb.wait_port(port)

        # Start k clients
        for cid in range(1, k + 1):
            clf = open(f"{run_dir}/c{cid}.log", "w")
            cp = subprocess.Popen(
                [
                    "java", "-Xmx128m",
                    f"-DstorageLocation={run_dir}/db_c{cid}.sqlite",
                    f"-DapiPort={5000 + cid}", f"-DuiPort={8010 + cid}",
                    "-DnodeSelector=hashing", "-Daddress=127.0.0.1",
                    f"-Dnodes={nodes_arg}", "-cp", client_cp, "ripple.client.Main",
                ],
                stdout=clf, stderr=subprocess.STDOUT,
            )
            procs.append((cp, clf))

        for cid in range(1, k + 1):
            wb.wait_port(5000 + cid)
            wb.wait_port(8010 + cid)

        # Wait for servers to finish initial heartbeat handshake
        time.sleep(6.5)

        bpf = "tcp and (port 3001 or port 3002 or port 3003 or portrange 5001-5008)"

        for label, key_name, val in (("4B", "fan4b", "test"), ("1KiB", "fan1k", json1k)):
            pcap_name = f"fanout-k{k}-{label}-{mode}.pcap"
            pcap_path = os.path.join(OUT_DIR, pcap_name)
            if os.path.exists(pcap_path):
                os.remove(pcap_path)

            td_lf = open(f"{run_dir}/td_{label}.log", "w")
            td = subprocess.Popen(
                ["tcpdump", "-i", "lo", "-nn", "-w", pcap_path, bpf],
                stdout=td_lf, stderr=subprocess.STDOUT,
            )
            time.sleep(0.5)

            # All k clients subscribe to the same key
            for cid in range(1, k + 1):
                wb.http_post(f"http://127.0.0.1:{8010 + cid}/Subscription/Add", {"applicationName": "demo", "key": key_name})
            time.sleep(0.5)

            # Client-1 performs `writes` paced writes
            for _ in range(writes):
                wb.http_post("http://127.0.0.1:8011/Config/Add", {"applicationName": "demo", "key": key_name, "value": val})
                time.sleep(0.03)

            time.sleep(2.0)
            td.send_signal(signal.SIGINT)
            td.wait(timeout=5)
            td_lf.close()

            stats = wb.parse_pcap(pcap_path, mode)
            shutil.copy2(pcap_path, os.path.join(DEST_DIR, pcap_name))
            fc = stats["frame_counts"]
            rec = {
                "k": k,
                "payload": label,
                "mode": mode,
                "writes": writes,
                **stats,
            }
            results.append(rec)
            print(
                f"[k={k} | {label:4s} | {mode:8s}] TCP={stats['tcp_payload_bytes']:7d} B | "
                f"IPv4={stats['ipv4_bytes']:7d} B | frames={stats['total_frames']:4d} "
                f"(PUT={fc.get('PUT_REQUEST',0):2d}, SYNC={fc.get('SYNC_REQUEST',0):3d}, "
                f"SUB={fc.get('SUBSCRIBE_REQUEST',0)}, comp={stats['compressed_frames']:3d}, err={stats['parse_errors']})",
                flush=True,
            )
    finally:
        for p, lf in procs:
            try:
                p.terminate()
                p.wait(timeout=3)
            except Exception:
                p.kill()
            lf.close()
        time.sleep(0.5)

    return results


def main():
    json1k = wb.make_json_payload(1024)
    all_results = []
    for k in (1, 2, 4, 8):
        for mode in ("baseline", "phase2"):
            all_results.extend(run_fanout_cluster(k, mode, json1k, writes=20))

    with open(os.path.join(DEST_DIR, "fanout_results.json"), "w", encoding="utf-8") as f:
        json.dump(all_results, f, ensure_ascii=False, indent=2)
    print("FANOUT_BENCHMARK_DONE", flush=True)


if __name__ == "__main__":
    main()
