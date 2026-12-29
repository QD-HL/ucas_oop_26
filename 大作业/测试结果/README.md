# 实验数据

[终版验证](06-终版验证/)下有两组用同一份源码分别构建、运行的实验。报告第 7 节的带宽和时延取自首次测量，第 10 节列出了两次运行的冷启动时间。

| 实验文件 | 首次测量 | 独立复跑 |
| --- | --- | --- |
| 源码与 53 项测试 | [源码摘要](06-终版验证/results/sources.json) · [构建日志](06-终版验证/results/final-build.log) | [源码摘要](06-终版验证/recheck/sources.json) · [构建日志](06-终版验证/recheck/final-build.log) |
| 120 批带宽与耗时 | [统计](06-终版验证/results/summary.csv) · [逐批记录](06-终版验证/results/batches.csv) | [统计](06-终版验证/recheck/summary.csv) · [逐批记录](06-终版验证/recheck/batches.csv) |
| 目标节点写入前断开 | [直发](06-终版验证/results/final-direct.log) · [转发](06-终版验证/results/final-chain.log) | [直发](06-终版验证/recheck/final-direct.log) · [转发](06-终版验证/recheck/final-chain.log) |
| 丢请求、丢回包与重启 | [逐帧记录](06-终版验证/results/cold.jsonl) | [逐帧记录](06-终版验证/recheck/cold.jsonl) |
| 500 次离线写入与回收 | [第三版](06-终版验证/results/P3-storage.csv) · [终版](06-终版验证/results/final-storage.csv) | [第三版](06-终版验证/recheck/P3-storage.csv) · [终版](06-终版验证/recheck/final-storage.csv) |
| 增量更新 | [第三版](06-终版验证/results/P3-delta.log) · [终版](06-终版验证/results/final-delta.log) | [第三版](06-终版验证/recheck/P3-delta.log) · [终版](06-终版验证/recheck/final-delta.log) |
| 模型遍历与反例 | [模型输出](06-终版验证/results/model.json) | [模型输出](06-终版验证/recheck/model.json) |

在本目录用 Python 3.12 检查已有记录，每次成功后都会输出 `All checks passed.`。重新运行整组实验的方法见[复现说明](06-终版验证/README.md#重做实验)。

```bash
cd 06-终版验证
python3 -B check.py results
python3 -B check.py recheck
```

## 早期实验

[第三版验证](05-第三版验证/)中有上游和第三版的源码快照、实验输入和 Java 测试程序。[复现脚本](06-终版验证/reproduce.py)会从相邻的 `05-第三版验证/` 读取这些文件。

[历史抓包](历史抓包/)收录了拓扑、弱网和订阅实验的 54 份原始抓包。弱网实验按 IPv4 总字节统计，包含协议头和重传，而终版带宽实验统计的是交给 TCP 之前的消息帧。
