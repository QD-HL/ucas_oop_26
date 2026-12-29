# 第三版实验存档

这里保留了结题研讨时使用的源码和[实验结果](validation/验证结果.md)。第三版在日志中记作 `P3`，主要实验包括[写入前断连](validation/results/recovery.csv)、[定向补发](validation/results/selective.csv)和[拓扑对照](validation/results/platform.csv)。

[终版复现脚本](../06-终版验证/reproduce.py)仍会读取这里的源码、输入和测试程序。

- [上游快照](validation/Ripple-468e9cb.zip) 与 [第三版快照](Ripple-P3-src.zip) 的 SHA-256 见 [历史构建清单](validation/results/build.json)。清单中的旧 P2-backup.zip 是原实验备份，终版不依赖它。第二版源码可从 [课程仓库 70228bf](https://github.com/QD-HL/ucas_oop_26/tree/70228bf8feca1b1e5f4568596ea9bee7eea9b956/大作业/代码) 取得。
- [sizes.zip](validation/inputs/sizes.zip) 为先前录制的负载，来自 [Ripple 历史测试代码](https://github.com/ISCAS-SSG/Ripple/tree/24b5a34469e19bceb9bf3771a4967b116330f80f/ripple-test) 的生成器。终版选取其中的基准和增量输入。
- [Lab](validation/Lab.java) 在独立回环网络上计量帧，[Batch](validation/matched/Batch.java) 生成等量负载，[Auto](validation/Auto.java) 关闭到达处理器之前的连接，[Delta](validation/Delta.java) 使用 [Replay](validation/Replay.java) 中的客户端环境。
