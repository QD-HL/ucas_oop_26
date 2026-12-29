# 终版实验复现

实验比较了上游 `468e9cb`、[第三版](../05-第三版验证/)（P3）和[终版](../../代码/)（final）。[results](results/) 保存首次测量数据，[recheck](recheck/) 是在新目录中重新编译后独立运行的结果。报告第 7 节采用首次测量的带宽和时延，第 10 节列出了两组重启实验的结果。

## 检查已有结果

在本目录使用 Python 3.12 即可运行以下命令，无需启动服务器或安装第三方库。

```bash
python3 -B check.py results
python3 -B check.py recheck
python3 -B model.py
```

[check.py](check.py) 会比对源码摘要，根据日志重新计算带宽和耗时，并检查断连、冷启动、离线积压和增量更新的结果。前两条命令成功时都以 `All checks passed.` 结束，最后一条命令单独输出报告第 5、6 节所用的[状态模型](model.py)的遍历结果和反例。

## 重做实验

实验环境为 WSL2 上的 Ubuntu 24.04，使用 OpenJDK 17、Maven 3.8.7 和 Python 3.12。[reproduce.py](reproduce.py) 通过 `unshare -Urn` 创建独立的网络命名空间，在回环接口上用 `netem` 模拟受限链路，需要安装 `util-linux` 和 `iproute2`。

```bash
python3 -B reproduce.py /tmp/ripple-eval-01
```

如果本机已缓存 Maven 依赖，可以在命令末尾加上 `--offline`。每次运行请指定一个尚不存在的输出目录，整组实验通常需要几分钟，终端会显示当前版本和实验进度。随机生成的请求 UUID、实测时延、压缩字节数和数据库文件大小可能随运行略有变化。

## 结果文件

下面的链接指向首次测量，第二次运行的文件在 `recheck/` 下同名保存。

- [构建日志](results/final-build.log)和[源码摘要](results/sources.json)记录了三个模块的构建情况及实验所用的版本。
- [逐批记录](results/batches.csv)和[汇总表](results/summary.csv)包含带宽和时延。`wireB` 统计服务器间的帧字节，`elapsedUs` 计时到收齐 16 条成功响应，`verifiedUs` 还包含检查数据库的时间。
- [直发](results/final-direct.log)和[转发](results/final-chain.log)记录了写入前断连后的恢复过程。`reconnectedMs` 对应原链路恢复，`recoveredMs` 对应 C 已保存正文且源节点收齐确认。
- [冷启动日志](results/cold.jsonl)由 [crash_cluster.py](crash_cluster.py) 生成，按帧记录请求和响应。`cut` 阶段丢弃请求，`no_reply` 阶段只丢弃响应，`open` 阶段恢复双向通信。
- 离线积压和回收结果见[第三版](results/P3-storage.csv)与[终版](results/final-storage.csv)的存储统计。增量更新的两组日志分别为 [P3-delta.log](results/P3-delta.log) 和 [final-delta.log](results/final-delta.log)。
- [model.json](results/model.json) 保存可达状态、迁移次数和三个反例。

报告第 8、9 节还使用了[弱网](../历史抓包/03-边缘弱网对照实测/)、[订阅扇出](../历史抓包/04-多客户端扇出实测/)和[第三版断连实验](../05-第三版验证/validation/results/recovery.csv)的历史数据。
