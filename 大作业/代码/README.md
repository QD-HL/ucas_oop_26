# Ripple 课程版源码

[运行说明](../README.md)　[核心类图](../报告/终版图/01-核心类图.svg)　[补发时序图](../报告/终版图/02-补发时序.svg)　[终版报告](../报告/04-系统分析与设计报告-终版.pdf)

## 构建

在本目录用 JDK 17 和 Maven 3.8.7 执行 `mvn -B package`。[父 POM](pom.xml) 管理三个模块。

| 模块 | 职责 | 构建结果 |
| --- | --- | --- |
| [ripple-common](ripple-common/) | 消息编解码、版本合并、SQLite 存储 | 公共库、42 项测试 |
| [ripple-server](ripple-server/) | 接收写入、追踪副本确认、重连与补发 | `target/ripple-server-publish.tar.gz`、11 项测试 |
| [ripple-client](ripple-client/) | [RippleClient](ripple-client/src/main/java/ripple/client/RippleClient.java) 提供发布、订阅与读取接口 | `target/ripple-client-publish.tar.gz` |

从本目录运行 `python3 ../run_demo.py --smoke` 可直接验证本次构建。课程版修改了报文格式，服务器和客户端应使用同一版构建产物。

## 沿一次写入读代码

| 环节 | 源码入口 | 要核对的行为 |
| --- | --- | --- |
| 1　受理 | [Node.propagateMessage](ripple-server/src/main/java/ripple/server/core/Node.java) | 写入、增量更新和删除进入同一条处理路径。 |
| 2　提交 | [ReplicaStorage](ripple-common/src/main/java/ripple/common/storage/ReplicaStorage.java) · [SqliteStorage.accept](ripple-common/src/main/java/ripple/common/storage/sqlite/SqliteStorage.java) | 正文、目标与自身确认同事务提交。区分首次写入、已提交和写入失败。 |
| 3　传输 | [TypeHelper](ripple-common/src/main/java/ripple/common/helper/TypeHelper.java) · [编码](ripple-common/src/main/java/ripple/common/tcp/CompactFrameEncoder.java) · [解码](ripple-common/src/main/java/ripple/common/tcp/CompactFrameDecoder.java) | UUID 用 16 字节表示，按压缩收益选帧，解码时检查长度。 |
| 4　确认与补发 | [Tracker.onSyncResponse](ripple-server/src/main/java/ripple/server/core/Tracker.java) · [Worker.run](ripple-server/src/main/java/ripple/server/core/Worker.java) | 按请求和连接匹配回复，后台巡检未收齐的目标。 |
| 5　回收与读取 | [回收策略](ripple-common/src/main/java/ripple/common/storage/sqlite/SqliteMaxNumberRecycleStrategy.java) · [版本选择](ripple-common/src/main/java/ripple/common/resolver/LastWriteWinsResolver.java) | 保留待补发正文及所需基准。读取时按确定顺序选择最新版本。 |

## 对应测试

- [SqliteRecoveryTest](ripple-common/src/test/java/ripple/common/storage/sqlite/SqliteRecoveryTest.java) 检查提交失败、回收以及重启后的状态。
- [ReplicaAckTest](ripple-server/src/test/java/ripple/server/core/ReplicaAckTest.java) 和 [AckReplayTest](ripple-server/src/test/java/ripple/server/core/AckReplayTest.java) 检查副本确认及历史请求重放。
- [CompactFrameTest](ripple-common/src/test/java/ripple/common/tcp/CompactFrameTest.java) 和 [CodecRoundTripTest](ripple-common/src/test/java/ripple/common/tcp/CodecRoundTripTest.java) 检查帧边界和消息往返。
- [独立进程实验](../测试结果/06-终版验证/crash_cluster.py) 用三个 JVM 验证丢请求、丢回包和原库重启，运行方法见[实验说明](../测试结果/06-终版验证/)。

## 上游版本与许可

基于 [ISCAS-SSG/Ripple · 468e9cb](https://github.com/ISCAS-SSG/Ripple/tree/468e9cb4296110467e3cfdafed412b3dbecfd52a)，沿用 [Mulan PSL v2](LICENSE)。[上游原版 README](documents/README-upstream.md) 和 [早期中文部署说明](documents/QuickStart-old.zh-cn.md) 保留供查阅。
