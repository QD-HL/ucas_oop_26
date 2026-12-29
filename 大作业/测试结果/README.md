# 实验与复现

[终版实验说明](06-终版验证/README.md)　[项目运行说明](../README.md)　[终版报告](../报告/04-系统分析与设计报告-终版.pdf)

## 终版数据

报告第 8 页使用首次测量，第 11 页并列两组重启记录。两次实验独立构建，使用相同源码和场景。

| 核对内容 | 首次测量 | 独立复跑 |
| --- | --- | --- |
| 源码与 53 项测试 | [源码摘要](06-终版验证/results/sources.json) · [构建日志](06-终版验证/results/final-build.log) | [源码摘要](06-终版验证/recheck/sources.json) · [构建日志](06-终版验证/recheck/final-build.log) |
| 120 批带宽与耗时 | [统计](06-终版验证/results/summary.csv) · [逐批记录](06-终版验证/results/batches.csv) | [统计](06-终版验证/recheck/summary.csv) · [逐批记录](06-终版验证/recheck/batches.csv) |
| 目标节点写入前断开 | [直发](06-终版验证/results/final-direct.log) · [转发](06-终版验证/results/final-chain.log) | [直发](06-终版验证/recheck/final-direct.log) · [转发](06-终版验证/recheck/final-chain.log) |
| 丢请求、丢回包与重启 | [逐帧记录](06-终版验证/results/cold.jsonl) | [逐帧记录](06-终版验证/recheck/cold.jsonl) |
| 500 次离线写入与回收 | [第三版](06-终版验证/results/P3-storage.csv) · [终版](06-终版验证/results/final-storage.csv) | [第三版](06-终版验证/recheck/P3-storage.csv) · [终版](06-终版验证/recheck/final-storage.csv) |
| 增量更新 | [第三版](06-终版验证/results/P3-delta.log) · [终版](06-终版验证/results/final-delta.log) | [第三版](06-终版验证/recheck/P3-delta.log) · [终版](06-终版验证/recheck/final-delta.log) |
| 模型遍历与反例 | [模型输出](06-终版验证/results/model.json) | [模型输出](06-终版验证/recheck/model.json) |

在本目录用 Python 3.12 执行以下命令。每组复核通过后会输出 `All checks passed.`。如需重做实验，见[环境要求和命令](06-终版验证/README.md#重做实验)。

```bash
cd 06-终版验证
python3 -B check.py results
python3 -B check.py recheck
```

## 对照材料

- [05 · 第三版验证](05-第三版验证/) 保存汇报时的结果、上游和第三版源码快照、输入与 Java 测试程序。[终版复现脚本](06-终版验证/reproduce.py) 直接读取这些文件，请保留 05 和 06 两个同级目录。
- [01–04 · 历史抓包](历史抓包/) 保存早期拓扑、弱网和订阅扇出实验的 54 份原始抓包。弱网实验统计 IPv4 总字节，包含协议头和重传。终版带宽表统计交给 TCP 之前的消息帧，两项计数不能直接相减。
