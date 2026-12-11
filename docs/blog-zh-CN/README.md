> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](datafusion-comet-blog-full.md) · [Kindle EPUB 下载（2:1 等宽字体）](datafusion-comet-blog-zh-CN.epub) · [进阶：源码导读系列](../study-guide/README.md)

# Apache DataFusion Comet 原理与架构设计：如何给 Spark 装上一颗 Rust 向量化心脏

> 面向普通软件工程师的原理与架构设计系列。不需要懂 JNI 底层细节，也不需要熟悉 Arrow C Data Interface、JVM GC 调优或 Rust/DataFusion 源码——在打开代码仓库之前，先把 Comet 每一层的来龙去脉与工程权衡彻底讲透。

---

## 为什么要先看这组原理博客？

如果你在日常工作里写过 Spark SQL 或 PySpark，大概率遇到过这些困惑：

- 明明集群给了几百个 CPU 核心，为什么跑一张大表聚合时，CPU 利用率总是不温不火，或者时不时因为 Full GC 卡顿十几秒？
- 同样是一台机器，为什么用 DuckDB 或 ClickHouse 扫 Parquet 文件快如闪电，而 Spark 却要多花两三倍的时间和云账单？
- 既然原生执行这么快，为什么不能直接把 Spark 换掉，而是要造出 DataFusion Comet、Gluten（Velox）、Auron 这些 **原生加速器插件** 塞进 Spark 内部？
- 把计算从 Java 卸载到 Rust，跨语言调用不会慢吗？内存怎么统一管才不会 OOM？Spark 那些稀奇古怪的 NaN、溢出和时区行为怎么保证算出来一模一样？

直接扎进跨 Scala、Java、Protobuf、JNI 和 Rust 五种边界的庞大源码仓库，非常容易在各种胶水代码里迷路。本系列博客旨在充当 **源码前的原理导游**：用通俗的类比、清晰的 ASCII 架构图和横向竞品对比，先把 **JVM 分布式调度 + Rust 原生向量化计算** 这套混合架构的核心设计讲明白。

---

## 阅读路线图

本系列共 6 篇，每篇都严格遵循同一条认知路径：零门槛前置背景 → 现有方案痛点与竞品对比 → 核心设计原理与架构权衡 → 性能收益与适用边界 → 下一步源码入口。

| 章节 | 文件 | 核心主题 | 你将搞懂的问题 |
| :--- | :--- | :--- | :--- |
| 第 00 篇 | [00-why-datafusion-comet.md](00-why-datafusion-comet.md) | 为什么需要 DataFusion Comet | Spark JVM 的性能天花板在哪里？为什么原生加速器成为主流，Comet 与 Gluten/Velox、Auron 有何不同 |
| 第 01 篇 | [01-spark-plugin-and-plan-offloading.md](01-spark-plugin-and-plan-offloading.md) | 无侵入接管 Spark 执行计划 | Catalyst 扩展规则如何拦截物理计划？哪些算子下推、哪些回退，以及频繁回退为何反而变慢 |
| 第 02 篇 | [02-jni-and-arrow-zero-copy-bridge.md](02-jni-and-arrow-zero-copy-bridge.md) | 跨越 JVM 与 Rust 的鸿沟 | JNI 调用为什么贵？Protobuf 计划如何下发？Arrow C Data Interface 如何靠两个指针实现零拷贝 |
| 第 03 篇 | [03-native-parquet-and-vectorized-exec.md](03-native-parquet-and-vectorized-exec.md) | 原生 Parquet 扫描与向量化执行 | 原生列式解码与 DataFusion 向量化流水线如何绕开 JVM GC，把 CPU 缓存与 SIMD 指令跑满 |
| 第 04 篇 | [04-native-shuffle-and-memory-management.md](04-native-shuffle-and-memory-management.md) | 原生 Shuffle 与统一内存管控 | 列式 Shuffle 如何省掉行式序列化？Rust 内存池如何与 Spark TaskMemoryManager 协同防 OOM |
| 第 05 篇 | [05-spark-compatibility-and-tradeoffs.md](05-spark-compatibility-and-tradeoffs.md) | Spark 语义兼容与选型对比 | NaN、NULL、整数溢出、Decimal 与时区的兼容深坑，以及 Comet vs Gluten/Velox vs Auron 选型指南 |

---

## 全链路全景图（先建立直觉）

贯穿整个系列的核心主线，就是一条 Spark SQL 如何在 **不改一行用户代码** 的前提下，悄悄切换进 Rust 原生快车道的完整旅程：

```text
  Spark SQL / DataFrame / PySpark（用户代码零修改）
                      │
                      ▼  [第 01 篇] Driver 端：Catalyst 物理计划拦截与改写
  Spark PhysicalPlan ──► CometRule（算子支持度判定：下推 vs 回退）
                      │
                      ▼  [第 02 篇] 计划序列化与跨语言下发
  Protobuf Plan ────► JNI Bridge（最小化跨界次数，批处理拉取）
                      │
                      ▼  [第 03/04 篇] Executor 端：Rust 原生执行引擎
  DataFusion NativeExec（原生 Parquet 扫描 + SIMD 向量化算子 + 原生 Shuffle）
                      │
                      ▼  [第 04 篇] 双向内存协同（防 OOM）
  Comet MemoryPool ◄──► Spark TaskMemoryManager（统一堆外内存记账与溢写）
                      │
                      ▼  [第 02 篇] 结果零拷贝回传（必要时）
  Arrow C Data Interface（仅传递内存指针，无序列化拷贝）──► Spark JVM
```

读完这 6 篇后，你可以无缝衔接配套的源码精读指南 [../study-guide/README.md](../study-guide/README.md)，带着清晰的架构地图逐层验证每一处工程实现。
