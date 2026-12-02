# 测试结果与真机抓包总览

本目录存放 Ripple 3.3 网络带宽优化的全部真机三节点集群测试结果、原始 `tcpdump` 抓包（`.pcap`）与复现脚本，按实验主题分为四个子目录：

| 目录 | 内容说明 | 原始抓包数 |
|---|---|---:|
| [01-第一版-集群抓包/](./01-第一版-集群抓包/) | 第一版（UUID 16B 二进制化）三节点星形集群 4B / 1KiB 抓包原件、实测报告与 SHA256 校验说明 | 8 份 `.pcap` |
| [02-第二版-常规与跨拓扑实测/](./02-第二版-常规与跨拓扑实测/) | 第二版三节点星形集群（4B / 1KiB / 8KiB JSON）、`tree` 跨拓扑（`-Dprotocol=tree`）与高熵随机 Base64 负载真机抓包 | 8 份 `.pcap` |
| [03-边缘弱网对照实测/](./03-边缘弱网对照实测/) | Baseline `468e9cb` vs 第二版在 5 组 `tc netem` 端口级隔离边缘弱网下的对照实测（含 1%/2% 丢包 3 轮均值、重传与突发时长） | 22 份 `.pcap` |
| [04-多客户端扇出实测/](./04-多客户端扇出实测/) | 3 服务端 + `k = 1 / 2 / 4 / 8` 独立客户端 JVM 的 4B 与 1KiB JSON 订阅扇出真机对照实测 | 16 份 `.pcap` |
| [scripts/](./scripts/) | 弱网与多客户端扇出自动化复现脚本（`run_weaknet_benchmark.py`、`run_fanout_benchmark.py`） | — |

## 复现命令（WSL2 / Linux）

```bash
# 全量 38 项单元测试
cd 大作业/代码 && mvn test

# 5 场景 tc netem 边缘弱网真机对照
sudo python3 大作业/测试结果/scripts/run_weaknet_benchmark.py

# k=1/2/4/8 多客户端扇出真机对照
sudo python3 大作业/测试结果/scripts/run_fanout_benchmark.py
```
