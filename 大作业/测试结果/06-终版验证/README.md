# 终版验证与复现

报告第 6–12 页的数据和实验入口。基线为上游 `468e9cb`，P3 为结题研讨时的源码快照，final 为本仓库 `大作业/代码`。三份构建均由源码生成。报告第 9 页和第 10 页中的旧阶段对照另用 [03](../历史抓包/03-边缘弱网对照实测/)、[04](../历史抓包/04-多客户端扇出实测/) 和 [05](../05-第三版验证/) 的历史记录。

## 快速复核

在本目录执行以下命令。只需要 Python 3.12 标准库，不启动服务器，也不改写原始结果。

```bash
python3 -B check.py results
python3 -B check.py recheck
python3 -B model.py
```

[check.py](check.py) 先比对当前代码、POM、测试资源的摘要，再从每批日志重算两份 CSV，检查增量、断连、积压和冷启动记录，最后重新遍历模型。末行应为 `All checks passed.`。摘要算法见 [reproduce.py](reproduce.py) 的 `digest_source`，输入为按相对路径排序的 Java、XML、BIN 文件。文本统一为 LF，忽略 target。

## 两次独立运行

[results](results/) 对应报告首次测量。[recheck](recheck/) 来自将 Git 暂存内容导出到新目录后重新编译并运行，三份源码的摘要一致。第二次的 120 批对照、6 次解码后断开、两种增量对照、500 条存储压力试验、三轮冷启动及模型检查均通过。报告第 8 页保留首次测量值，第 11 页并列两组冷启动时间。

复跑第 2 轮第一段，代理先截获 33 个不同 UUID 的请求和成功响应，再截获 35 个请求。后一批有 2 次成功和 33 次已处理，共计 68 个请求、5,262 B。此时代理仍在吞掉回包，A 不知道 C 已经落库。第一段用时 12.932 秒。逐帧记录支持两批请求的事实，未采集到第一批开始时的连接状态。第二段的 35 个请求均返回已处理，源端不再缺确认。详见 [复跑逐帧记录](recheck/cold.jsonl)。

## 重做实验

实测为 WSL2 的 Ubuntu 24.04，OpenJDK 17、Maven 3.8.7、Python 3.12、util-linux、iproute2。要求支持 `unshare -Urn`、回环接口及 netem。用户网络命名空间不可用时，仍可执行 Maven 测试和上面的离线复核。脚本不会退回到修改宿主机网络。

```bash
python3 -B reproduce.py /tmp/ripple-eval-01
# Maven 依赖已缓存时可另选新目录并启用离线构建
python3 -B reproduce.py /tmp/ripple-eval-02 --offline
```

两个命令任选其一。输出路径必须尚不存在。单机整轮需数分钟。构建临时目录退出时自动清理。控制台按版本和场景打印进度。重新运行的随机请求 UUID、时延、文件分配及少量压缩字节可能有变化。请将新目录中的原始记录与本次保存结果分开。

## 证据索引

| 证据 | 方法及可复查结果 |
| --- | --- |
| [构建日志](results/final-build.log) · [源码摘要](results/sources.json) | 本版执行 42 + 11 项 JUnit，三模块打包成功。故意拒绝的 ACK 写入、无效依赖、超长帧和 SQL 故障会产生警告。上游和 P3 的构建跳过单元测试，实际运行同一基准。 |
| [逐批记录](results/batches.csv) · [统计](results/summary.csv) | 复用 [Lab.java](../05-第三版验证/validation/Lab.java) 及 [Batch.java](../05-第三版验证/validation/matched/Batch.java)。单 JVM 中的三节点各用独立文件库，在新网络命名空间用 TCP 通信。plain 不限速，limited 加 1 Mbit/s 和 20 ms 延迟。每组有一批预热及五批有效数据。 |
| [写前断开，转发组](results/final-chain.log) · [直发组](results/final-direct.log) | [Auto.java](../05-第三版验证/validation/Auto.java) 在 C 解码后关闭连接，等待原生 Worker。reconnectedMs 取原链路恢复时刻，recoveredMs 取 C 已有正文且源确认完整的时刻。A 可绕开 B 补给 C。 |
| [冷启动逐帧记录](results/cold.jsonl) | [crash_cluster.py](crash_cluster.py) 运行三个独立服务端 JVM。每轮使用全新数据库，强制终止后在同轮复用原库。代理在 cut 阶段截断请求，在 no_reply 阶段只丢回包，在 open 阶段全部放行。每条记录为阶段、方向、消息 UUID、帧字节，回复另含 0 成功或 1 已处理。 |
| [第三版存储](results/P3-storage.csv) · [终版存储](results/final-storage.csv) | [StorageCost.java](StorageCost.java) 直接调用节点接口，模拟 B 确认、C 离线。500 条写入后补齐确认并触发回收。文件长度与空闲页分别计量。 |
| [第三版增量](results/P3-delta.log) · [终版增量](results/final-delta.log) | [Delta.java](../05-第三版验证/validation/Delta.java) 通过三个发布客户端、三个服务器和一个订阅者核验。refresh=false 始终引用同一基准，true 每两次更新重建基准。 |
| [状态与反例](results/model.json) | [model.py](model.py) 枚举已提交的一条消息和两个目标。逻辑确认在源端回收后作为证明历史保留。反例分别对应发送即确认、提前回收与写失败误答。模型不包含磁盘内部实现、恶意节点和永久失联。 |

## 如何解释这些计数

- `wireB` 是三台服务器之间的帧字节，包含帧头和回复。`elapsedUs` 到收齐 16 条成功回复为止，`verifiedUs` 还包含数据库核对。每组字节取均值，时间取中位数，最小值和最大值一并保留。
- 进程重启后，A 的 `pending` 内存表从空开始。冷启动记录中的 `pending` 是数据库中仍缺 C 的消息数。`live` 是某库目前保有的正文数，`retired` 是已回收 UUID 数，`progress` 是 ACK 表行数，含已确认行。
- “收齐”针对消息 UUID 的服务器副本。它不承诺所有旧正文永久可读，也不承诺订阅端离线期间的回调会逐条重放。
