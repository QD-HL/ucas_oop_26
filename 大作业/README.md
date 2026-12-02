# Ripple 消息引擎网络带宽优化（选题 3.3）

- **课程**：面向对象程序设计（2026 秋）
- **姓名 / 学号**：钱翰林 / `2023K8009929010`
- **基础项目**：[ISCAS-SSG/Ripple](https://github.com/ISCAS-SSG/Ripple)（提交基线 `468e9cb`）

---

## 1. 目录结构与交付物索引

| 路径 | 说明 |
|---|---|
| `报告/02-系统分析与设计报告-第二版.md` / `.pdf` | **系统分析与设计报告（第二版）**：完整整合字段级变长与枚举编码、紧凑帧头与自适应 Deflate 压缩、`ThreadLocal` 复用与策略扩展、38 项单测及全场景真机集群/弱网/多客户端扇出/跨拓扑实测数据 |
| `报告/01-系统分析与设计报告-初版.md` / `.pdf` | 系统分析与设计报告（第一版）：基于 UUID 16 字节二进制编码的初版分析与抓包验证 |
| `核心类图.png` | 核心类图：展示报文继承层次、`TypeHelper` 与 24 对编解码器、`CompactFrameEncoder/Decoder` 与 `FrameCompressor` 接口以及同步拓扑层 |
| `代码/` | 完整可编译 Maven 多模块工程（`ripple-common`、`ripple-server`、`ripple-client`） |
| `演示/` | 第一次课堂研讨 PPT、导出 PDF 与配套讲稿 |
| `证据/` | 全部真机抓包原件（第一版 8 份、第二版普通/弱网/扇出/跨拓扑共 36 份 `.pcap`）、实测报告及复现脚本（`run_weaknet_benchmark.py`、`run_fanout_benchmark.py`） |

---

## 2. 核心代码改动清单

全部改动集中在线格式原语工具类 `TypeHelper`、Netty 帧编解码与压缩接口以及 8 对报文编解码器中，上层业务实体、拓扑路由与 SQLite 存储层接口保持不变：

| 文件路径 | 改动类型 | 内容说明 |
|---|---|---|
| `代码/ripple-common/.../helper/TypeHelper.java` | 修改 | `readUuid` / `writeUuid` 改为 16B 二进制；`readString` / `writeString` 长度前缀改为无符号 `VarInt`；新增 `VarInt`、`SVarInt`、`VarLong`、`SVarLong`、`Timestamp` 及 1B 枚举 `OperationType`、`AtomicOperation`（带 `0xFF` 未知值回退） |
| `代码/ripple-common/.../tcp/FrameCompressor.java` | 新增 | 帧级载荷压缩接口，声明 `compress(byte[] raw)` 与 `decompress(byte[] compressed, int maxLength)` |
| `代码/ripple-common/.../tcp/DeflateFrameCompressor.java` | 新增 | 默认 Deflate 压缩实现（`ThreadLocal` 复用 `Deflater`/`Inflater`，内置 `INSTANCE` 与 `FAST` 策略），支持解压输出上限防炸弹校验 |
| `代码/ripple-common/.../tcp/CompactFrameEncoder.java` | 新增 | 替换 `LengthFieldPrepender(4)`，采用单 `VarInt((payloadLen << 1) \| flag)` 帧头，带 1 MiB 发送侧超长保护、256B 阈值与 4B 最小收益余量的自适应压缩 |
| `代码/ripple-common/.../tcp/CompactFrameDecoder.java` | 新增 | 替换 `LengthFieldBasedFrameDecoder`，支持流式 VarInt 帧头探测、半包/粘包切分、异常帧防护与按需解压 |
| `代码/ripple-common/.../tcp/{encoder,decoder}/*`（7 对）<br>`代码/ripple-server/.../tcp/{encoder,decoder}/AckRequest*`（1 对） | 修改 | `SyncRequest`、`DispatchRequest`、`GetResponse`、`IncrementalUpdateRequest`、`SubscribeRequest`、`UnsubscribeRequest`、`GetClientListResponse`、`AckRequest` 切换至紧凑编码原语 |
| `代码/ripple-server/.../tcp/ServerChannelInitializer.java`<br>`代码/ripple-client/.../tcp/ClientChannelInitializer.java` | 修改 | Netty 管线首部装配 `CompactFrameDecoder` 与 `CompactFrameEncoder` |
| `代码/ripple-common/src/test/java/ripple/common/tcp/CodecRoundTripTest.java` | 新增 | 原语边界、枚举回退、全部改动报文往返与 7 种报文精确字节数契约（22 项测试） |
| `代码/ripple-common/src/test/java/ripple/common/tcp/CompactFrameTest.java` | 新增 | 紧凑帧头、大包压缩、高熵回退、逐字节拆包粘包、非法 VarInt/超长帧/解压炸弹/损坏压缩体及策略互操作测试（10 项测试） |
| `代码/ripple-common/src/test/java/ripple/common/tcp/BandwidthBenchmarkTest.java` | 新增 | 单帧尺寸对比、多客户端扇出与弱网开销模型、以及 `FAST` vs `DEFAULT` 压缩级别 CPU 权衡测试（4 项测试） |
| `代码/ripple-server/src/test/java/ripple/server/tcp/AckRequestCodecTest.java` | 新增 | 服务端 `AckRequest` 往返、35B 字节数契约及负节点 ID ZigZag 编解码测试（2 项测试） |

---

## 3. 编译与测试复现

环境要求：JDK 11+（实测环境为 OpenJDK 17）、Maven 3.8+。

```bash
cd 大作业/代码
mvn test
# ripple-common: 36/36, ripple-server: 2/2 -> Total: 38 tests, 0 failures, 0 errors
```

---

## 4. 关键实测数据汇总

### 4.1 单帧含帧头 TCP 载荷字节数对比（单测契约与真机抓包一致）

| 报文与负载 | 原始基线 | 第一版（UUID 二进制） | 第二版（紧凑编码 + 自适应帧压缩） | 第二版相比基线降幅 |
|---|---:|---:|---:|---:|
| `HEARTBEAT_REQUEST` | 45 B | 21 B | 18 B | −60.0% |
| `SYNC_RESPONSE` / `PUT_RESPONSE` / `ACK_RESPONSE` | 46 B | 22 B | 19 B | −58.7% |
| `ACK_REQUEST` | 93 B | 45 B | 36 B | −61.3% |
| `PUT_REQUEST`（4B 值） | 70 B | 46 B | 34 B | −51.4% |
| `SYNC_REQUEST`（update，4B 值） | 136 B | 88 B | 59 B | −56.6% |
| `SYNC_REQUEST`（incremental，5B 值） | 201 B | 129 B | 76 B | −62.2% |
| `SYNC_REQUEST`（~1 KiB JSON，真机抓包均值） | ~1,200 B | ~1,152 B | 255.1 B | −78.7% |
| `SYNC_REQUEST`（~8 KiB JSON，真机抓包均值） | 8,356 B | 8,308 B | 911.0 B | −89.1% |

### 4.2 真机三节点集群弱网对照与多客户端扇出实测（`tcpdump` + `tc netem`）

| 实验维度与真实场景 | 原始基线 `468e9cb` | 第二版实测 | 变化 |
|---|---:|---:|---:|
| `tc netem` 256 kbps / 30 ms（4B 短配置，31 写） | 15,216 B / 3,060.3 ms / 6 重传 | 7,600 B / 2,481.2 ms / 2 重传 | 载荷 −50.1%，时长 −18.9% |
| `tc netem` 1 Mbps / 20 ms（1 KiB JSON，31 写） | 100,799 B / 重传 3,499 B | 21,799 B / 重传 772 B | 载荷 −78.4%，重传字节 −77.9% |
| `tc netem` 1 Mbps / 20 ms（8 KiB JSON，16 写） | 303,447 B / 4,910.8 ms / 45 重传 | 40,224 B / 2,518.6 ms / 2 重传 | 载荷 −86.7%，时长 −48.7%，重传字节 −99.5% |
| `tc netem` 1 Mbps / 50±10 ms / 1% 丢包（1 KiB，3 轮均值） | 74,436 B / 2,670.1 ms / 2.3 重传 | 16,493 B / 2,350.6 ms / 0.3 重传 | 载荷 −77.8%，时长 −12.0%，重传字节 −99.3% |
| `tc netem` 1 Mbps / 50±10 ms / 2% 丢包（8 KiB，3 轮均值） | 254,217 B / 3,643.0 ms / 22.3 重传 | 36,326 B / 3,201.7 ms / 2.3 重传 | 载荷 −85.7%，时长 −12.1%，重传字节 −98.4% |
| 真机多客户端扇出 `k = 1 / 2 / 4 / 8`（1 KiB JSON，20 写） | 98.3 / 123.3 / 173.3 / 274.2 KB | 21.3 / 26.9 / 38.1 / 62.5 KB | 全档稳定 −77.2% ~ −78.3%（边际 −77.6%/客户端） |
| `tree` 拓扑真机验证（`-Dprotocol=tree -Dbranch=2`，1 KiB） | 592.3 B/帧（82 帧） | 129.0 B/帧（122 帧） | 单帧均长 −78.2%，与 `star` 拓扑一致 |
| 压缩 CPU 权衡（`ThreadLocal` 复用，8 KiB × 210 帧往返） | — | `FAST` 28.5 ms / `DEFAULT` 29.5 ms | 0.14 ms/帧，`DEFAULT` 多省 12 B/帧 |
