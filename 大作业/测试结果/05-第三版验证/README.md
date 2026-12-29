# 第三阶段验证存档

[当时的结果与限制](validation/验证结果.md) · [写库前断开](validation/results/recovery.csv) · [缺失确认补发](validation/results/selective.csv) · [拓扑对照](validation/results/platform.csv)

本目录保留汇报时的源码快照、历史结果表、关键日志和终版继续使用的验证程序。本文中的 P3 为第三版。最终代码在 [代码目录](../../代码/)，本轮复测见 [06-终版验证](../06-终版验证/README.md)。

- [上游快照](validation/Ripple-468e9cb.zip) 与 [第三版快照](Ripple-P3-src.zip) 的 SHA-256 见 [历史构建清单](validation/results/build.json)。清单中的旧 P2-backup.zip 是原实验备份，终版不依赖它。第二版源码可从 [课程仓库 70228bf](https://github.com/QD-HL/ucas_oop_26/tree/70228bf8feca1b1e5f4568596ea9bee7eea9b956/大作业/代码) 取得。
- [sizes.zip](validation/inputs/sizes.zip) 为先前录制的负载，来自 [Ripple 历史测试代码](https://github.com/ISCAS-SSG/Ripple/tree/24b5a34469e19bceb9bf3771a4967b116330f80f/ripple-test) 的生成器。终版选取其中的基准和增量输入，未连接任何外部实验集群。
- [Lab](validation/Lab.java) 在独立回环网络上计量帧，[Batch](validation/matched/Batch.java) 生成等量负载，[Auto](validation/Auto.java) 关闭到达处理器之前的连接，[Delta](validation/Delta.java) 使用 [Replay](validation/Replay.java) 中的客户端环境。由 [终版复现程序](../06-终版验证/reproduce.py) 统一编译和运行。
- `构建日志` 中第二版对照断言失败是历史反例。实际提交工程的通过记录见 [终版构建日志](../06-终版验证/results/final-build.log)。历史原始发布包、早期备份、上游裸仓库和未使用的负载归档未重复纳入提交。
