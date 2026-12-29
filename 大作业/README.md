# Ripple 消息引擎的网络带宽优化与断网恢复

中国科学院大学 · 面向对象程序设计（2026 秋）· 选题 3.3

钱翰林　2023K8009929010

[终版报告 PDF](报告/04-系统分析与设计报告-终版.pdf) · [Markdown 正文](报告/04-系统分析与设计报告-终版.md) · [Maven 源码](代码/) · [实验与复现](测试结果/06-终版验证/) · [模型检查](测试结果/06-终版验证/model.py)

基于 [ISCAS-SSG/Ripple 的 468e9cb](https://github.com/ISCAS-SSG/Ripple/tree/468e9cb4296110467e3cfdafed412b3dbecfd52a)，保留 [Mulan PSL v2 许可证](代码/LICENSE)。上游发布包与本版报文不同，服务端、客户端应使用同一份代码构建。

## 先看结论

| 问题 | 本次实现与证据 |
| --- | --- |
| 正常同步节省多少流量 | 1 Mbit/s、20 ms、每批 8 键直发两个副本。与上游相比，4 B 短值节省 55.61%，8,223 B 服务列表节省 88.88%，等长伪随机文本节省 24.27%。[每批记录](测试结果/06-终版验证/results/batches.csv) |
| 断网后能否找回未确认消息 | 文件库中同时提交正文、目标和自身确认。缺失目标由后台线程重试。两组共六轮，每轮均补齐 35 条。[原实验](测试结果/06-终版验证/results/cold.jsonl) · [复跑](测试结果/06-终版验证/recheck/cold.jsonl) |
| 旧版本被回收后再收到重传 | 保留已回收 UUID，返回已处理。未收齐确认的正文和所需基准保持可用。[500 次离线写入](测试结果/06-终版验证/results/final-storage.csv) |
| 证明到什么程度 | 第 6–7 页对固定目标、原库可恢复的副本协议作归纳与活性分析。有限模型遍历 232 个状态，附三种错误规则的反例。[模型结果](测试结果/06-终版验证/results/model.json) |

## 构建、启动与检查

以下命令从本目录运行。实测环境为 WSL2 Ubuntu 24.04、JDK 17、Maven 3.8.7 和 Python 3.12。全新 Maven 环境首次构建需要下载依赖。工程本身无需 Python，下面的启动和实验脚本只用 Python 标准库。

```bash
cd 代码
mvn -B package
cd ..
python3 run_demo.py --smoke
```

Maven 会执行 common 42 项、server 11 项测试，并在各模块 `target` 下生成 `ripple-server-publish.tar.gz` 和 `ripple-client-publish.tar.gz`。`--smoke` 使用临时数据库，检查 4 个页面，通过 HTTP 在 1 号节点写入配置，核对三个数据库的 UUID、值及源端确认集，打印 `PASS` 后自动停止。若使用随附运行包的本地归档，可直接执行脚本。Windows 可将 `python3` 换成 `python`。

**交互演示**　在受信任的本地环境执行 `python3 run_demo.py`。请预留 6201–6204 和 8201–8204 端口。上游 Jetty 管理页不带身份验证，请勿将端口暴露给公网。

1. 打开 [节点 A](http://127.0.0.1:8201/Config/Add)，输入应用名 `demo`、键 `mode`、值 `ready` 后提交。
2. 在 [节点 B](http://127.0.0.1:8202/Config/Get)、[节点 C](http://127.0.0.1:8203/Config/Get) 查看配置，必要时等待一次巡检后刷新。[客户端](http://127.0.0.1:8204/) 可用于订阅和主动读取。
3. 在启动终端按 Ctrl+C 停止本次启动的进程。再次执行相同命令会复用 `演示数据` 中的四个独立库。用 `--data 新目录` 可另建一组。要验证写库前断开和回包丢失，请运行下节的实验。

## 复核结果

```bash
cd 测试结果/06-终版验证
python3 -B check.py results
python3 -B model.py
```

第一条 Python 命令逐批核对源码摘要、流量、回复数、数据库和故障记录，并重算有限模型。第二条单独打印状态数和反例。在允许非特权用户创建网络命名空间的 Linux 上，可执行 `python3 -B reproduce.py /tmp/ripple-final-01` 从头重做。目标必须是新目录。[具体环境与数据口径](测试结果/06-终版验证/README.md)。

## 源码导航

| 源码 | 责任 |
| --- | --- |
| [TypeHelper](代码/ripple-common/src/main/java/ripple/common/helper/TypeHelper.java)、[帧编码](代码/ripple-common/src/main/java/ripple/common/tcp/CompactFrameEncoder.java)、[帧解码](代码/ripple-common/src/main/java/ripple/common/tcp/CompactFrameDecoder.java) | 二进制 UUID、变长字段、有条件压缩、帧长度上限 |
| [Node](代码/ripple-server/src/main/java/ripple/server/core/Node.java)、[Tracker](代码/ripple-server/src/main/java/ripple/server/core/Tracker.java)、[Worker](代码/ripple-server/src/main/java/ripple/server/core/Worker.java) | 写入协调、按请求与连接匹配、后台重连补发 |
| [ReplicaStorage](代码/ripple-common/src/main/java/ripple/common/storage/ReplicaStorage.java)、[SqliteStorage](代码/ripple-common/src/main/java/ripple/common/storage/sqlite/SqliteStorage.java) | 原子受理、落库错误、基准恢复、已回收 UUID |
| [回收策略](代码/ripple-common/src/main/java/ripple/common/storage/sqlite/SqliteMaxNumberRecycleStrategy.java)、[版本合并](代码/ripple-common/src/main/java/ripple/common/resolver/LastWriteWinsResolver.java) | 将近期读视图与补发保留集合分开，按同一顺序选取最新版 |
| [存储测试](代码/ripple-common/src/test/java/ripple/common/storage/sqlite/SqliteRecoveryTest.java)、[副本测试](代码/ripple-server/src/test/java/ripple/server/core/ReplicaAckTest.java) | 子进程强制退出、并发、迟到及错误回复、数据库拒绝等 |

保证范围止于服务器对消息 UUID 的提交。若节点永久失联、原库丢失、磁盘耗尽或所有响应始终晚于超时，不能承诺最终收齐。订阅回调无持久化队列，重连后应重新订阅并主动拉取。历史报告和实验见 [报告目录](报告/) 与 [测试总览](测试结果/README.md)。
