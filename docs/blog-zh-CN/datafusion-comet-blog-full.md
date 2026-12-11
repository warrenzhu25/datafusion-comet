# Apache DataFusion Comet 原理与架构设计（完整单页版）

> 本文件由分章原理博客自动汇总，适合在 GitHub 浏览器中一页到底连续阅读。需要离线或 Kindle 阅读可下载 [datafusion-comet-blog-zh-CN.epub](datafusion-comet-blog-zh-CN.epub)；理解原理后可继续阅读 [源码导读系列](../study-guide/README.md)。

## 目录

- [Apache DataFusion Comet 原理与架构设计：如何给 Spark 装上一颗 Rust 向量化心脏](#part-0)
- [00 为什么需要 DataFusion Comet：Spark JVM 的性能天花板与原生向量化加速器之争](#part-1)
- [01 无侵入接管 Spark 执行计划：Catalyst 规则拦截、算子下推与回退机制](#part-2)
- [02 跨越 JVM 与 Rust 的鸿沟：JNI、Protobuf 计划传输与 Arrow C Data Interface 零拷贝](#part-3)
- [03 原生 Parquet 扫描与向量化执行：如何绕开 JVM GC 跑满 CPU SIMD](#part-4)
- [04 原生 Shuffle 与统一内存管控：如何和 Spark TaskMemoryManager 协同防 OOM](#part-5)
- [05 100% Spark 语义兼容的血泪细节与选型对比：Comet vs Gluten/Velox vs Auron](#part-6)

---

<a id="part-0"></a>

## Apache DataFusion Comet 原理与架构设计：如何给 Spark 装上一颗 Rust 向量化心脏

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


---

<a id="part-1"></a>

## 00 为什么需要 DataFusion Comet：Spark JVM 的性能天花板与原生向量化加速器之争

如果你所在的公司跑着大规模离线数仓或湖仓一体平台，Apache Spark 几乎一定是绕不开的底座。但近年来，越来越多的大数据团队开始面临一个非常现实的焦虑：数据量越来越大，云上计算账单越来越贵，而把 Spark 换成全新的引擎（比如全部迁去 ClickHouse 或重写成 Rust 服务）几乎是不可能完成的迁移工程。

于是，一条看似巧妙的技术路线迅速崛起：**保留 Spark 的生态、调度器和全部业务 SQL，只把底层最耗 CPU 的计算内核悄悄换成 C++ 或 Rust 原生引擎**。Apache DataFusion Comet 正是这条赛道上最受瞩目的新星。

---

## 一、前置背景知识（零门槛）

在聊 Comet 之前，我们先花两分钟搞懂三个决定计算引擎快慢的底层概念：**JVM 行式执行**、**原生向量化执行** 和 **堆外内存与 GC**。

### 1. 逐行执行 vs 按列向量化执行

假设你有一张 1 亿行的订单表，要计算所有金额大于 100 的订单总和。

- **行式逐行处理**：像收银员一张一张翻看纸质小票。每看一张，先找到金额那一栏，判断是否大于 100，再加到总和里。这种方式每次只处理一条数据，CPU 频繁在条件分支上跳转，很难发挥现代 CPU 的并行计算指令。
- **列式向量化处理**：像把 1 亿张小票里的金额全部单独抄在一张连续的长纸条上，每次抓起 4096 个数字作为一批（Batch），直接送进 CPU 的 **SIMD 向量指令**（单指令多数据）里，一条指令同时比较或累加 8 个甚至 16 个数字。数据在 CPU 缓存里紧凑连续，几乎没有浪费的缓存行。

### 2. JVM 垃圾回收（GC）与硬件隔阂

Spark 是用 Scala 和 Java 写的，运行在 JVM（Java 虚拟机）上。JVM 最大的福利是自动内存管理，但在处理 TB 级数据时，这也是沉重的负担：

- **对象头开销大**：在 Java 里，哪怕一个 4 字节的整数被包装成对象，也要附带十几字节的对象头和指针引用。
- **GC 停顿抖动**：海量短生命周期对象会频繁触发垃圾回收，一旦进入 Full GC，整个 Executor 线程暂停几秒甚至几十秒，任务尾延迟急剧恶化。
- **难以直接驾驭 SIMD**：JVM 的即时编译器（JIT）虽然聪明，但在复杂的 SQL 表达式、空值判断和变长字符串处理上，远不如 C++ 或 Rust 编译器能稳定生成高效的 AVX2 / AVX-512 / NEON 向量指令。

### 3. 什么是 Spark 原生加速器？

Spark 原生加速器并不是要取代 Spark，而是以 **Spark 插件**（Plugin） 的形态挂载在 Spark 集群上。它让 Spark 继续负责你最依赖的那些脏活累活——解析 SQL、管理集群资源、失败重试、动态分区裁剪、读写 Hive Metastore 和 Iceberg 目录——而把最吃 CPU 的扫描、过滤、聚合、Join 和 Shuffle 卸载给底层原生引擎去跑。

---

## 二、现有方案的痛点与竞品对比

其实 Spark 团队早就意识到了 JVM 的性能墙。过去十年里，社区尝试了四条演进路线，每一条都有清晰的得失：

### 1. 原生 Spark（Tungsten + WholeStageCodegen）

Spark 2.0 推出的 Tungsten 引擎已经非常优秀：它把数据从 Java 对象搬到了紧凑的堆外二进制行格式（UnsafeRow），并用 Janino 在运行时动态生成 Java 字节码，把多个算子拼成一个紧凑的 `while` 循环（全阶段代码生成）。

但 Tungsten 依然撞上了三堵天花板：
- **本质仍是逐行执行**：生成的代码依然是一行一行迭代，难以触发现代 CPU 的宽向量 SIMD 加速。
- **编译与字节码限制**：复杂 SQL 生成的 Java 方法一旦超过 JVM 字节码大小阈值，JIT 优化就会直接失效，退回解释执行。
- **堆外与堆内仍难彻底隔离**：字符串操作、Parquet 解码、Shuffle 缓冲区依然制造大量 JVM 内存压力。

### 2. Apache Gluten（基于 C++ Velox）

Gluten 是 Intel 等团队推动的先驱方案，底层主要对接 Meta 开源的 C++ 向量化引擎 Velox。它的性能非常强悍，但工程上也有明显的权衡：
- **C++ 构建与依赖链沉重**：编译 Velox 涉及 Boost、Folly、Arrow、Protobuf 等庞大 C++ 生态，跨平台打包、排查段错误（Segfault）和内存泄漏的运维门槛较高。
- **中间表示转换成本**：Gluten 采用通用关系代数协议 Substrait 作为 Spark 到 Velox 的桥梁，当 Spark 特有语义与 Substrait 标准不完全一致时，需要不少适配扩展。

### 3. Apache Auron（原 Blaze）与 Apache DataFusion Comet

两者都选择了 **Rust + Apache DataFusion + Apache Arrow** 这条更现代的路线：编译期内存安全（告别野生指针和大部分内存崩溃）、单一 Cargo 构建链、原生贴合 Arrow 列式内存。

它们之间也有细微而关键的差异：Auron 更早从生产环境孵化，侧重在 Spark 算子层做大块替换；而 **DataFusion Comet** 由 Apple 等社区核心力量深度推动并直接孵化于 Apache DataFusion 旗下，极度强调 **端到端 Arrow 原生**、与 Spark 统一内存管理器的深度耦合、以及更细粒度的表达式级兼容与渐进式接管。

用一张表把四条路线摊开对比：

| 对比维度 | 原生 Spark（Tungsten） | Apache Gluten（Velox） | Apache Auron（原 Blaze） | Apache DataFusion Comet |
| :--- | :--- | :--- | :--- | :--- |
| 计算内核语言 | Java / Scala（JVM） | C++（Velox） | Rust（DataFusion） | Rust（DataFusion） |
| 内存执行模型 | 堆外行式 UnsafeRow | 列式 Velox Vector | 列式 Apache Arrow | 端到端列式 Apache Arrow |
| 跨语言计划协议 | 无（纯 JVM） | Substrait（通用 IR） | 自定义 Protobuf | 自定义 Protobuf（紧贴 Spark 语义） |
| 内存安全与构建难度 | 零原生依赖，极简 | C++ 依赖重，排障门槛高 | Rust 工具链，单动态库 | Rust 工具链，单动态库 |
| 社区演进耦合度 | Spark 官方内建 | 需同步 Spark 与 Velox | 独立跟进 DataFusion | 直属 DataFusion 社区，协同演进极快 |

---

## 三、核心设计原理与架构权衡

DataFusion Comet 的整体架构可以概括为一句话：**Driver 端无侵入拦截计划，Executor 端用 Rust 原生流水线替代 JVM 计算，跨语言边界用 Arrow 零拷贝桥接**。

```text
  [ Spark Driver (JVM) ]
    Spark SQL ──► Catalyst 优化器 ──► Spark PhysicalPlan
                                            │
                                            ▼  CometRule 拦截改写
                                     混合 PhysicalPlan
                              (能下推的变成 CometExec，不能的留给 Spark)
                                            │
                                            ▼  Protobuf 序列化计划片段
  ══════════════════════════ 网络分发 Task 到各节点 ══════════════════════════
  [ Spark Executor (JVM + Rust 原生动态库) ]
    CometExec ──► JNI Bridge ──► Rust DataFusion 执行器
                                   ├─ 原生 Parquet 扫描器
                                   ├─ SIMD 向量化算子 (Filter/HashAgg/Join)
                                   └─ 原生列式 Shuffle
                                            │
                                            ▼  Arrow C Data Interface (零拷贝)
                                     结果返回给 Spark (或继续原生算子)
```

这套设计背后有三个非常关键的架构权衡：

1. **为什么选择自定义 Protobuf，而不是通用标准 Substrait**？
   Spark SQL 积累了十余年的独特行为（比如特定的 Cast 规则、ANSI 溢出模式、空值语义）。如果强行经过通用标准 IR，很多 Spark 细节会丢失或变形。Comet 直接为 Spark 算子和表达式定制 Protobuf 协议，虽然牺牲了跨引擎通用性，但换来了极高的语义保真度和更低的序列化复杂度。
2. **为什么不直接把整个 Spark 替换掉，而要做混合执行**？
   真实企业的 Spark 作业里充斥着自定义 UDF、冷门数据源、老旧 Hive 函数。如果遇到一个不支持的函数就报错，没人敢在生产环境开启。Comet 选择 **渐进式接管 + 自动回退**：支持的部分进 Rust 快车道，不支持的无缝退回 Spark JVM，保证作业永远能跑通。
3. **为什么押注 Rust + DataFusion，而不是自研引擎**？
   查询引擎的 Hash Join、外部溢写、Parquet 解码、表达式向量化都是极其深厚的基础设施。Comet 直接复用 Apache DataFusion 与 arrow-rs，既享受了 Rust 零成本抽象和内存安全，又能把整个社区的 Parquet 优化、SIMD 改进第一时间反哺给 Spark。

---

## 四、性能收益与适用边界

在官方公开的 TPC-DS 1TB（SF 1000）基准测试中，开启 DataFusion Comet 后，相比原生 Spark 可以带来 **约 2 倍的端到端查询加速**，在扫描密集型与聚合密集型查询上甚至可达 3 到 5 倍提速，直接意味着云上计算集群成本接近减半。

但 Comet 绝不是无脑开启就能加速的银弹，它有清晰的适用边界：

- **Comet 大获全胜的场景**：大规模 Parquet / Iceberg 表扫描、高选择率过滤、大表 Hash 聚合、等值 Hash Join、以及 Shuffle 数据量庞大的宽表 ETL 作业。这些场景下 CPU 和内存带宽是瓶颈，原生向量化优势拉满。
- **Comet 收益有限甚至可能变慢的场景**：
  - **高频回退的碎片化计划**：如果查询中夹杂了大量 Comet 不支持的 Java/Python UDF，数据会在 Rust 列式格式和 Spark JVM 行式格式之间反复转换，跨界开销可能抵消计算加速。
  - **极小数据量的短查询**：几百毫秒就能跑完的小表查询，耗时主要花在 Spark 调度和元数据通信上，换原生引擎感知微弱。
  - **纯 IO 瓶颈或外部慢速数据源**：如果瓶颈卡在远程数据库或极慢的网络读取上，计算层再快也只能干等。

---

## 五、下一步看源码

建立起这套混合加速架构的全景直觉后，你可以前往配套源码指南的 [总览 README](../study-guide/README.md) 了解双语言仓库目录布局，再阅读 [第 1 章：从 Spark 到原生执行器的完整桥接](../study-guide/01-architecture-spark-to-native-bridge.md)，看清一条查询如何穿越 JVM 与 Rust 边界。


---

<a id="part-2"></a>

## 01 无侵入接管 Spark 执行计划：Catalyst 规则拦截、算子下推与回退机制

很多工程师听说 DataFusion Comet 只需要在 `spark-submit` 里加几个配置参数和 jar 包、业务 SQL 一行不改就能提速，第一反应往往是觉得不可思议：Spark 自己有一套完整的 SQL 编译与执行体系，Comet 是怎么在不修改 Spark 源码的前提下，把计算悄悄偷梁换柱成 Rust 的？

答案就在 Spark 预留的扩展后门——**Catalyst 物理计划规则**，以及 Comet 精心设计的 **算子支持度判定与回退机制**。

---

## 一、前置背景知识（零门槛）

要看懂 Comet 如何接管执行计划，只需要先理解 Spark 里的三个概念。

### 1. Catalyst 优化器与物理计划树

当你提交一条 SQL 给 Spark Driver 时，它并不会立刻去读数据，而是经历三步变身：

1. **逻辑计划**（LogicalPlan）：只表达你要算什么，比如读订单表、过滤状态、按地区分组求和。
2. **逻辑优化**：Spark 帮你想办法省力气，比如把过滤条件尽量推到最底层、提前裁掉用不到的列。
3. **物理计划**（PhysicalPlan）：决定具体怎么算，比如是用 HashAggregate 还是 SortAggregate，是用 BroadcastHashJoin 还是 SortMergeJoin。物理计划是一棵由算子（SparkPlan）组成的树，数据从叶子节点（扫描表）一路往上流向根节点（输出结果）。

### 2. SparkSessionExtensions：官方预留的插件口

Spark 允许外部插件通过 `SparkSessionExtensions` 往 Catalyst 的不同阶段注入自定义规则。其中最关键的一个钩子叫 **ColumnarRule**（列式转换规则）。Spark 在真正把物理计划打包发给 Executor 之前，会把整棵物理计划树交给注册好的 ColumnarRule 过一遍，允许插件把树上的原生 Spark 算子替换成自定义的列式算子。

### 3. 列式（Columnar）与行式（Row）的转换代价

Spark 默认的算子习惯一行一行地收发数据（UnsafeRow），而 Comet 的算子习惯一批一批按列收发数据（ColumnarBatch）。如果树上相邻的两个算子，一个是 Spark 行式算子，一个是 Comet 列式算子，中间就必须插入一个翻译官——**行转列**（RowToColumnar） 或 **列转行**（ColumnarToRow）。这种格式翻译需要遍历每一个字段并拷贝内存，非常昂贵。

---

## 二、现有方案的痛点与竞品对比

把 Spark 物理计划翻译给原生引擎，听起来像是简单的树遍历替换，但在真实生产环境中，所有原生加速器都会踩进同一个大坑：**算子碎片化与频繁回退**。

想象一棵 10 层的物理计划树，如果第 1、3、5、7、9 层被替换成了原生算子，而第 2、4、6、8 层因为包含某个不支持的表达式留在了 Spark JVM 里，会发生什么？数据每走一层就要做一次 **列转行 → JVM 算一行 → 行转列 → 原生算一批**。这种乒乓球式的格式转换，会让查询比原生 Spark 还慢好几倍！

不同引擎应对这个痛点的策略各有侧重：

| 应对维度 | 原生 Spark（仅部分列式扫描） | Apache Gluten（Velox） | Apache Auron（原 Blaze） | Apache DataFusion Comet |
| :--- | :--- | :--- | :--- | :--- |
| 介入时机 | 仅 Parquet 扫描输出列式，随后迅速转行式 | 通过 ColumnarRule 全局改写 | 通过 ColumnarRule 改写算子 | 精细拆分 ScanRule 与 ExecRule 两阶段改写 |
| 表达式不兼容处理 | 全部在 JVM 执行 | 往往导致整个父算子回退到 Spark | 通常算子级整体回退 | 分级判定，部分场景支持管线内回退单个表达式 |
| 回退原因可观测性 | 无 | 提供回退摘要日志 | 提供基础回退日志 | 详细的 Explain 标注，精确指出哪个表达式触发回退 |
| 与 AQE 协同 | 原生支持 | 需在每次 AQE 重规划后重新改写 | 支持 AQE 重规划拦截 | 深度适配 AQE，支持运行时动态阶段重新下推 |

---

## 三、核心设计原理与架构权衡

Comet 的计划接管并不是一刀切地把整棵树全换掉，而是像外科手术一样，分阶段扫描、标记、成片合并并自动清理无意义的转换。

### 1. 两段式拦截与树自底向上改写

当 Spark 物理计划树进入 Comet 的规则管线时，大致经历以下流程：

```text
  Spark 原始物理计划树
  (例如: HashAgg -> Filter -> Project -> FileSourceScan)
          │
          ▼  阶段 1：ScanRule（识别可原生扫描的数据源）
  将兼容的 Parquet/Iceberg 扫描替换为 CometScanExec
          │
          ▼  阶段 2：ExecRule（自底向上逐个检查算子与表达式）
  检查每个节点的 SupportLevel：
    ├─ Compatible（完全兼容）     ──► 转换为 Comet 原生算子
    ├─ Incompatible（不兼容）     ──► 保留原 Spark 算子，记录原因
    └─ Unsupported（明确不支持）  ──► 保留原 Spark 算子，向上阻断
          │
          ▼  阶段 3：连续原生算子融合（CometNativeExec）
  把紧挨着的一整串 Comet 算子打包成单个 Protobuf 执行子图
          │
          ▼  阶段 4：插入边界转换与消除冗余
  在 Spark 与 Comet 交界处自动补上 ColumnarToRow / RowToColumnar
  如果某段原生子图太碎、转换得不偿失，直接整体回退给 Spark
```

### 2. 为什么必须把连续的原生算子打包成一个子图？

这是一个非常核心的设计。假设 `Scan -> Filter -> Project -> HashAgg` 四个算子 Comet 都支持。如果每个算子都单独调用一次 Rust，中间每次都要跨 JNI 返回 Java 再传回 Rust，开销会大到无法接受。

Comet 的做法是：**把整串连续兼容的原生算子折叠进一个原生执行包（NativeExec）里**，序列化成一份完整的 Protobuf 执行计划。到了 Executor 端，Rust DataFusion 直接在内部把 Scan、Filter、Project、HashAgg 拼成一条全原生的内存流水线，数据全程不离开 Rust，直到整段子图算完才通过边界交出结果。

### 3. 三级支持度判定与表达式级兜底

Comet 在评估一个算子或表达式能不能下推时，不是简单的布尔值是或否，而是做了细致的分级：

- **完全兼容**（Compatible）：语义与 Spark 100% 一致，直接下推。
- **不兼容但语义接近**（Incompatible）：比如某些极端边界行为（如特定时区、特殊浮点处理或非 ANSI 模式下的细节）尚未完全对齐。默认情况下 Comet 为了保证结果绝对正确会选择回退，但允许高阶用户通过开关手动放行以换取性能。
- **明确不支持**（Unsupported）：比如任意用户自定义 Java UDF 或暂未实现的复杂类型操作，果断回退。

更巧妙的是，Comet 还探索了 **单表达式回退兜底机制**：当一个包含几十个字段计算的 Project 算子里，只有其中 1 个表达式是 Comet 不支持的，传统做法会把整个 Project 甚至上下游都踢回 JVM；而通过细粒度兜底，可以只把那 1 个表达式留给 Spark 处理，其余 99% 的工作依然留在原生流水线中。

### 4. 与 Spark AQE（自适应查询执行）的默契配合

现代 Spark 默认开启 AQE，它会在上一个 Shuffle 阶段跑完后，根据真实数据量动态修改后续的物理计划（比如把 SortMergeJoin 临时改成 BroadcastHashJoin，或者合并倾斜的小分区）。Comet 的规则会自然地挂载在 AQE 每次重新规划的钩子上——只要 AQE 改了计划，Comet 就会立刻对新计划重新做一轮下推评估，保证动态优化和原生加速两不误。

---

## 四、性能收益与适用边界

这套计划拦截与回退机制，带来了两个极高的工程价值：

1. **零迁移风险的灰度上线**：线上几千条历史 SQL，开启 Comet 后，支持 90% 的直接大幅提速，剩下 10% 含复杂 UDF 的自动回退到 Spark 照常跑通，不会导致业务报错。
2. **清晰的调优抓手**：通过 Spark 的 `EXPLAIN` 输出，工程师可以直接看到每一层算子为什么没下推（例如某个冷门日期函数触发了回退），从而有针对性地微调 SQL 或升级 Comet 版本，把碎片化的计划连成一整块原生子图。

需要注意的边界情况：
- **警惕半截回退**：如果一个查询的底层 Scan 走了 Comet，但紧接着第一层 Filter 就因为一个正则或 UDF 回退了，结果多了一次全量数据的列转行，反而可能比关闭 Comet 慢 10% 到 20%。上线前务必通过回退日志检查 **全链路原生覆盖率**。
- **Driver 端规划耗时微增**：对超宽表（上千列）或极复杂的嵌套 SQL，Comet 规则遍历和 Protobuf 序列化会给 Driver 带来几十到几百毫秒的额外规划开销，对超短点查需要留意。

---

## 五、下一步看源码

搞清了 Catalyst 规则如何像手术刀一样切分和接管执行计划后，你可以前往配套源码指南的 [第 2 章：Catalyst 计划翻译与回退机制](../study-guide/02-catalyst-plan-translation-and-fallback.md)，查看规则编排、支持度枚举与序列化器的真实代码实现。


---

<a id="part-3"></a>

## 02 跨越 JVM 与 Rust 的鸿沟：JNI、Protobuf 计划传输与 Arrow C Data Interface 零拷贝

上一章我们看到，Spark Driver 已经把能加速的一整段算子打包成了一份 Protobuf 计划，并下发给了各个 Executor 节点。但真正的工程难题现在才刚刚开始：Executor 是一个运行着 Java 代码的 JVM 进程，而 DataFusion 是编译成原生机器码的 Rust 动态库（`.so` 或 `.dylib`）。

这两种语言住在完全隔离的两个内存世界里——Java 有自己的垃圾回收堆，Rust 直接操作操作系统原生内存。**JVM 怎么发号施令给 Rust？更要命的是，每秒钟几十 GB 的查询数据，怎么在两个世界之间来回传递，而不把 CPU 全浪费在内存拷贝上**？

---

## 一、前置背景知识（零门槛）

要理解跨语言桥接的精髓，先建立三个基础认知：**JNI 边界开销**、**Protobuf 序列化** 和 **Arrow C Data Interface**。

### 1. 什么是 JNI？为什么不能高频调用？

JNI（Java Native Interface）是 Java 官方提供的调用 C/C++/Rust 原生代码的桥梁。你可以把 JVM 和 Rust 想象成两座戒备森严的堡垒，JNI 就是连接两座堡垒的海关检查站。

每次 Java 通过 JNI 调一次 Rust 函数，JVM 都要做一系列安全检查：切换线程执行状态、固定内存防止 GC 移动对象、转换数据类型、捕获异常上下文。单次过海关只要几十到几百纳秒，看似极快；但如果你对 1 亿行数据 **每行调用一次 JNI**，光过海关就要消耗十几秒，算力瞬间化为乌有。

### 2. 控制流与数据流分离

正因为跨边界昂贵，高性能混合引擎都有一条铁律：**控制流和数据流彻底分开**。
- **控制流**（体积小、频率极低）：比如告诉 Rust 要执行什么查询计划、要拉取下一批数据了。这类信息用 **Protobuf** 序列化成几 KB 的字节数组，整个 Task 生命周期里只传一两次。
- **数据流**（体积巨大、频率高）：比如几千万行计算结果。绝对不能用 Protobuf 或 Java 对象逐个拷贝，必须用 **按批（Batch）零拷贝** 的方式直接共享内存指针。

### 3. 什么是 Arrow C Data Interface？

如果 Java 和 Rust 想共享同一块内存里的列式数据，它们需要一份双方都看得懂的 **内存地图**。Apache Arrow 定义了一套极其精简的 C 语言结构体标准，叫 **Arrow C Data Interface**，核心只有两个结构体：

- **ArrowSchema**：描述这张表有哪几列、每列是什么数据类型（比如 Int64、Utf8 字符串、是否可为空）。
- **ArrowArray**：不包含实际数据本身，只存放指向底层原始内存缓冲区的 **指针地址**（内存门牌号）、行数、空值数，以及一个 **释放回调函数指针**（Release Callback）。

注意这个释放回调函数：谁分配的内存，最终还是由谁的释放函数来回收。这样一来，Rust 把内存地址塞进这两个结构体里交给 Java，Java 直接拿着门牌号去读内存，读完后调用一下释放回调通知 Rust 回收——全程 **零字节数据拷贝**！

---

## 二、现有方案的痛点与竞品对比

在跨语言大数据引擎的发展史上，如何在 JVM 和原生引擎之间传数据，业界走过不少弯路：

1. **早期方案：进程间通信**（Socket / Pipe / Pickle）
   比如早期的 PySpark 或外部协进程，把数据序列化成字节流通过本地管道发给另一个进程。CPU 动辄有 50% 以上耗费在序列化、反序列化和内核态内存拷贝上。
2. **折中方案：JNI 字节数组拷贝**（`GetByteArrayElements`）
   把一批数据在 Rust 里编码成 Arrow IPC 字节流，拷贝到 JVM 的 `byte[]` 数组里，Java 再解码。虽然比跨进程快，但依然存在至少一到两次全量内存拷贝，且给 JVM GC 制造了大块临时数组。
3. **现代标准方案：同进程 JNI + Arrow C Data Interface**
   Gluten（Velox）、Auron 和 DataFusion Comet 不约而同选择了这条终极路线：把原生引擎以动态库形式直接加载进 Executor 进程内部，通过 JNI 只传递两个 64 位整数（即 `ArrowArray` 和 `ArrowSchema` 的内存地址），彻底消除数据拷贝。

对比一下几种主流实现在跨语言桥接上的细节取舍：

| 对比维度 | 原生 Spark（纯 JVM） | Apache Gluten（Velox） | Apache Auron（原 Blaze） | Apache DataFusion Comet |
| :--- | :--- | :--- | :--- | :--- |
| 计划传输协议 | 无（Java 序列化 Task） | Substrait Protobuf | 自定义 Protobuf | 自定义 Protobuf（直译 Spark 算子） |
| 数据跨界机制 | 无（全在 JVM 内） | Arrow C Data Interface（经 Velox 适配层） | Arrow C Data Interface | 原生 Arrow C Data Interface（零格式适配） |
| 执行驱动模式 | Iterator 拉取模型 | 批式 JNI 拉取 | 批式 JNI 拉取 | 同步拉取 + 异步 Tokio 驱动双模式 |
| 跨界频率控制 | 无 | 每批（如 4096 行）一次 JNI | 每批一次 JNI | 每批一次 JNI，且支持多算子融合减少边界 |

Comet 相比 Velox 有一个天然红利：DataFusion 内部本身就是 100% 标准的 Apache Arrow 内存布局，导出给 Arrow C Data Interface 几乎不需要任何格式转换；而 Velox 内部使用自研的 Velox Vector，部分复杂类型在导出到 Arrow 时偶尔需要做轻量级的结构适配。

---

## 三、核心设计原理与架构权衡

下面我们把 Comet Executor 端的一次完整跨语言执行过程画出来，看看控制流和数据流如何严丝合缝地咬合：

```text
  [ Spark Executor (JVM / Scala) ]              [ Rust Native Library (.so) ]
  
  1. Task 启动：创建 CometExecIterator
     把 Protobuf 计划字节数组通过 JNI 发给 Rust
     ─── JNI: createPlan(planBytes, inputs) ───►  2. 反序列化 Protobuf
                                                     构建 DataFusion PhysicalPlan
                                                     返回原生执行上下文句柄 (long planId)
     ◄─────────── 返回 planId (指针句柄) ──────────

  3. Spark 驱动拉取循环（每次拉一整批，例如 8192 行）：
     在堆外分配空的 ArrowArray / ArrowSchema 结构体
     只把它们的内存地址 (long arrayAddr, schemaAddr) 传下去
     ─── JNI: executePlan(planId, addrs...) ───►  4. Rust 运行 DataFusion 流水线
                                                     产出 1 个 Arrow RecordBatch (8192 行)
                                                     将底层 Buffer 指针写入 arrayAddr
     ◄─────────── 返回：成功 / 结束 / 异常 ──────────

  5. Java Arrow 零拷贝包装该内存地址为 ColumnarBatch
     交给下游 Spark 算子消费；消费完毕后触发 Release 回调
     ──────────── Release Callback ────────────►  6. Rust 安全释放该批内存引用计数
```

这套桥接设计里有四个非常讲究的工程权衡：

### 1. 批大小（Batch Size）的黄金平衡点

每次 JNI 调用只拉取 1 批（Batch）数据，那 1 批设多大合适？默认通常在 **8192 行** 左右。
- **设得太小**（比如 128 行）：JNI 过海关的次数暴增，而且每批太短，CPU 向量指令还没热身就结束了。
- **设得太大**（比如 100 万行）：单批数据撑爆 CPU 的 L2/L3 缓存，内存访问频繁掉进慢速主存，而且容易导致并发 Task 瞬间峰值内存飙高引发 OOM。

### 2. 双向通道：当原生算子的输入来自 Spark 时

如果一个原生聚合算子上面是 Comet，但它的输入偏偏来自一个没被下推的 Spark 算子（比如读了一张老旧格式的表），怎么办？Comet 在 Rust 里放了一个特殊的占位算子叫 **ScanExec**（JVM 回调输入源）。当 Rust 执行需要数据时，会反过来通过 JNI 回调 Java 端的迭代器，让 Java 把一批列式数据通过 Arrow C Data Interface 零拷贝 **推** 进 Rust。这让 Comet 可以在物理计划树的任意中间段落独立加速，而不必强求从叶子节点开始。

### 3. 异常传播与安全性防线

在 C++ 原生扩展里，一旦发生空指针解引用或数组越界，整个 JVM Executor 进程会直接 Segfault 崩溃退出，连报错堆栈都很难抓全。Comet 依托 Rust 的内存安全特性和 Panic 捕获机制：在每个 JNI 入口的最外层都包裹了 `catch_unwind`，哪怕 Rust 内部发生意外 Panic 或业务异常（如除以零、溢出报错），也会被安全拦截并转换成标准的 Java 异常（`CometNativeException`）抛回给 Spark，绝不轻易炸毁整个 Executor 进程。

### 4. JNI 类与方法 ID 缓存

JNI 每次按字符串名字查找 Java 类和方法（`FindClass` / `GetMethodID`）非常耗时。Comet 在动态库初始化加载阶段，就把所有高频回调的 Java 类和方法 ID 一次性查好并全局缓存下来，避免在热路径上做任何反射式查找。

---

## 四、性能收益与适用边界

通过 **Protobuf 一次下发 + Arrow C Data Interface 零拷贝按批拉取**，Comet 把跨语言桥接的开销压低到了几乎可以忽略的水平：在典型的 8192 行批大小下，跨 JNI 传递一批几 MB 的数据，耗时仅在微秒级别，占总查询时间往往不到 1%。

但也必须认清跨语言边界的硬约束：
- **指针零拷贝不等于列行零转换**：只有当上下游都是列式（例如 Comet 交给 Spark 的 Arrow 消费者，或 Comet 原生 Shuffle 接管）时，才真正是零拷贝。如果下游是传统 Spark 行式算子，Java 拿到零拷贝的 Arrow Batch 后，依然要在 JVM 里执行一次 **ColumnarToRow** 遍历转换，这部分成本是省不掉的。
- **字符串切片的偏移量陷阱**：Arrow 里的子切片（Slice）为了零拷贝往往只修改逻辑偏移量而不移动底层数组，但 Spark 某些旧版 Arrow 导入代码对非零偏移支持不佳，Comet 在导出边界有时需要做一次轻量级的偏移归零处理以防踩坑。

---

## 五、下一步看源码

理解了 JNI、Protobuf 与 Arrow C Data Interface 如何打通 JVM 与 Rust 后，你可以前往配套源码指南的 [第 1 章：JNI 桥接与双模式执行循环](../study-guide/01-architecture-spark-to-native-bridge.md) 和 [第 3 章：Arrow FFI 零拷贝实现](../study-guide/03-arrow-ffi-zero-copy-and-memory-management.md)，亲眼看看 `FFI_ArrowArray` 与 `NativeUtil` 是如何安全交换内存指针的。


---

<a id="part-4"></a>

## 03 原生 Parquet 扫描与向量化执行：如何绕开 JVM GC 跑满 CPU SIMD

在真实的大数据离线数仓里，一条 SQL 查询往往有 50% 到 70% 的时间花在两件事上：**把磁盘或 S3 上的 Parquet 文件解压缩、解码读进内存**，以及 **对读出来的海量数据做过滤、表达式计算和聚合**。

如果说前面两章讲的计划拦截和跨语言桥接是帮数据修好了通往快车道的匝道，那么这一章要拆解的 **原生 Parquet 扫描器** 与 **DataFusion 向量化执行流水线**，就是让 Comet 真正跑出 2 到 5 倍加速度的 V8 发动机。

---

## 一、前置背景知识（零门槛）

要看懂原生扫描和向量化为什么这么快，先花两分钟认识三个底层事实。

### 1. Parquet 文件里到底装了什么？

Parquet 是大数据世界最主流的列式存储文件格式。它不是把数据乱糟糟堆在一起，而是像一本目录极其精细的书：
- **RowGroup**（行组）：把几百万行数据切成一块一块，默认每块几十到上百 MB。
- **ColumnChunk & Page**（列块与数据页）：在每个行组内部，每一列单独存放，再切分成更小的压缩数据页，且常用字典编码、游程编码（RLE）加上 Zstd 或 Snappy 压缩。
- **Footer 统计信息**（Min / Max / NullCount）：文件末尾记着每个行组、每一列的最小值和最大值。比如你要查 `order_date = '2026-10-01'`，引擎先瞄一眼 Footer，发现某个行组的最大日期是 `2026-09-30`，直接整块跳过，连磁盘都不用读。

### 2. 为什么 CPU 缓存和 SIMD 如此重要？

现代 CPU 计算速度极快，但去主内存取数据却慢上百倍。为了让 CPU 不饿肚子，硬件设计了多级高速缓存（L1 / L2 / L3 Cache）和 **SIMD 向量指令**（一条指令同时对 4 个、8 个甚至 16 个连续排列的数字做加减或比较）。

如果内存里的数据是连续紧密排列的纯数字数组（Arrow 列式格式），CPU 硬件预取器能精准把下一批数据提前搬进 L1 缓存，再交给 SIMD 一次性批量算完；反之，如果数据散落在 JVM 堆里的一个个 Java 对象里，CPU 每次跳指针都要等主存，90% 的时钟周期全在发呆。

### 3. 什么是向量化执行（Vectorized Execution）？

简单说就是 **按列、按批算，而不是按行算**。比如计算 `price * quantity > 1000`：
- 传统行式循环：第 1 行取 price、取 quantity、相乘、比较；第 2 行再来一遍……
- 向量化执行：把 8192 个 price 和 8192 个 quantity 两个连续数组直接送进乘法内核，一口气算出 8192 个结果数组，再一口气和 1000 比较，产出一个 8192 位的布尔掩码（Bitmap）。整个过程没有虚函数调用，几乎没有分支预测失败。

---

## 二、现有方案的痛点与竞品对比

你可能会问：原生 Spark 早就支持向量化读取 Parquet（`spark.sql.parquet.enableVectorizedReader`）了，为什么 Comet 还要大费周章在 Rust 里重写一套扫描和执行引擎？

原生 Spark 的 Parquet 向量化读其实是个 **半吊子向量化**：
1. **读完立刻变回行**：Spark 的 Parquet 读取器虽然把数据解码成了列式批次（ColumnarBatch），但因为下游绝大多数算子（Filter、Project、Join、Agg）都是基于行式 UnsafeRow 的，Spark 不得不在 Scan 节点上面立刻加一个 `ColumnarToRow`，辛辛苦苦解码出来的列式数据还没热乎就被拆散成一行一行。
2. **解码与解压仍受 JVM 掣肘**：在 Java 里做 Zstd/Snappy 解压、位解包（Bit-Unpacking）和变长字符串解码，不仅产生大量临时 byte 数组刺激 GC，而且 JVM 很难把复杂的位操作自动向量化成最优 SIMD 指令。
3. **复杂类型直接退化**：一旦表里包含 Struct、Array、Map 等嵌套复杂类型，Spark 的向量化 Parquet 读取器往往直接放弃，退回最慢的逐行读取模式。

把主流方案在扫描与执行层做个对比：

| 对比维度 | 原生 Spark（Parquet + Tungsten） | Apache Gluten（Velox） | Apache DataFusion Comet |
| :--- | :--- | :--- | :--- |
| Parquet 解压与解码 | JVM 内存内解码，易触发 GC | C++ 原生解码（DWRF / Parquet） | Rust 原生 `parquet-rs` 解码，零 JVM GC |
| 扫描后数据流向 | 迅速执行 ColumnarToRow 退回行式 | 全程列式进入 Velox 流水线 | 全程列式进入 DataFusion Arrow 流水线 |
| 延迟物化与谓词下推 | 支持基础 RowGroup 过滤 | 支持深度谓词下推与延迟物化 | 支持 RowGroup / Page 裁剪 + 延迟物化（Late Materialization） |
| 表达式 SIMD 优化 | 依赖 JVM JIT，复杂表达式受限 | C++ 手写 SIMD 与编译器向量化 | Rust/LLVM 自动向量化 + arrow-rs 显式内核 |
| 嵌套类型支持 | 向量化读取受限，常退化为行读 | 支持较好 | 依托 Arrow 原生支持嵌套列式布局 |

---

## 三、核心设计原理与架构权衡

Comet 的原生扫描与执行引擎，把一条数据从对象存储到计算结果的整条链路都压榨到了极致。

```text
  [ S3 / HDFS / 本地磁盘上的 Parquet 文件 ]
                     │
                     ▼  1. 元数据预取 & 分片并发读取 (Rust 异步 I/O)
  [ 原生 Parquet 扫描器 (CometNativeScanExec) ]
    ├─ 裁剪：利用 Footer Min/Max 与布隆过滤器直接跳过无关 RowGroup / Page
    ├─ 延迟物化：先只解码 Filter 用到的列，算出命中行号，再按需解码其余宽表列
    └─ 输出：紧凑的 Apache Arrow RecordBatch (全程堆外，0 JVM 对象)
                     │
                     ▼  2. 流水线推入 DataFusion 算子链 (全在 Rust 内部)
  [ FilterExec ] ──► 布尔掩码过滤 (SIMD 比较 + 位图操作)
        │
        ▼
  [ ProjectionExec ] ──► 向量化表达式求值 (Spark 兼容内核：算术/Cast/字符串)
        │
        ▼
  [ HashAggregateExec / HashJoinExec ] ──► 向量化分组哈希与批量探测
        │
        ▼
  产出结果 RecordBatch（直接进入原生 Shuffle 或按需回传 Spark）
```

这里面有三个极具含金量的底层设计：

### 1. 延迟物化（Late Materialization）：宽表过滤的杀手锏

假设一张日志宽表有 100 列，你的查询只挑出 `status_code = 500` 的那 1% 错误日志，但要返回全部 100 列。
如果傻傻地把 100 列全解压解码出来再过滤，99% 的解码工作都白干了。Comet 依托 DataFusion 的 Parquet 读取能力，可以采用 **延迟物化**：先只读取并解码 `status_code` 这一列，算出哪 1% 的行符合条件，然后再拿着精确的行号列表去解压和解码另外 99 列对应的极少数数据页。高选择率过滤场景下，这一招就能省掉 80% 以上的 CPU 解码开销。

### 2. 绕开 JVM 的对象存储与文件分片直读

Comet 的原生扫描支持两种路径：一种由 Spark 负责打开底层文件流，另一种更激进、性能更强的 **全原生扫描**（native_datafusion / native_iceberg_compat） 则直接让 Rust 层的 `object_store`（支持本地文件系统、S3、GCS、Azure、HDFS 等）接管 I/O。Spark Driver 只负责把文件路径和分片偏移量（Start Offset / Length）告诉 Rust，接下来的并发预取、解压缩和 Arrow 构建全程在 Rust 原生内存里完成，JVM 堆连原始字节的影子都看不到，GC 压力近乎归零。

### 3. Spark 语义专用的向量化算子与表达式库

DataFusion 自带的表达式遵循标准 SQL 语义，但 Spark 有不少自己的脾气。Comet 专门在 Rust 侧维护了一套独立的 Spark 表达式与算子库，把 Spark 的高频算子（Filter、Project、Expand、Explode、HashAggregate、Sort、Window、HashJoin、SortMergeJoin）和表达式全部用 Arrow 向量化方式重写了一遍。既有 DataFusion 的异步流式调度和 SIMD 吞吐，又严格对齐 Spark 的执行结果。

---

## 四、性能收益与适用边界

把 Parquet 扫描和计算流水线彻底搬进 Rust 后，硬件指标上会出现非常直观的变化：
- **CPU 利用率更实**：在性能剖析火焰图里，JVM GC 线程、Java 对象分配、UnsafeRow 编解码的时间几乎消失，CPU 绝大部分周期都实打实花在数据解压、哈希探查和向量计算上。
- **内存占用更省且更稳**：Arrow 列式压缩与字典编码在内存中可以直接参与计算（无需提前把字典展开成海量重复字符串），加上没有 Java 对象头膨胀，同规模查询的内存峰值和尾延迟波动显著降低。

适用边界与注意事项：
- **极度依赖压缩与文件规范**：如果你的上游数据全是几百 KB 一个的碎小 Parquet 文件，或者用的是 CSV/JSON 文本格式，主要瓶颈会卡在元数据列举与文本解析上，原生 Parquet 扫描的红利会大打折扣。
- **高基数字符串操作仍有成本**：虽然整数和浮点计算能吃满 SIMD，但如果查询充斥着极其复杂的正则表达式（RLike）或超长 JSON 字符串解析，性能提升幅度会相对温和（通常在 1.3 到 1.8 倍，而非数值计算的 3 到 5 倍）。

---

## 五、下一步看源码

看懂了原生 Parquet 扫描和向量化算子如何吃满 CPU 后，你可以前往配套源码指南的 [第 4 章：原生 Parquet 扫描与 Spark 表达式实现](../study-guide/04-native-parquet-scan-and-spark-expressions.md)，深入了解分片序列化、元数据预取以及 Rust 表达式内核的具体代码。


---

<a id="part-5"></a>

## 04 原生 Shuffle 与统一内存管控：如何和 Spark TaskMemoryManager 协同防 OOM

跑过大规模 Spark 作业的工程师都知道，Spark 最让人头疼的两个噩梦：一个是 **Shuffle 阶段漫长的读写与序列化**，另一个是 **莫名其妙的 Executor OOM（内存溢出）被 YARN 或 Kubernetes 强杀**。

引入 Rust 原生引擎后，这两个问题不仅不会自动消失，反而变得更加微妙：
1. 如果扫描和聚合都进了 Rust，但一到 Shuffle 又得把列式数据转回行式交给 Spark JVM 写盘，前面省下的时间岂不全吐回去了？
2. 现在一个 Executor 容器里同时住着 **JVM 堆内存** 和 **Rust 原生堆外内存** 两个吃内存大户，如果两边各自为战、互不通气，容器内存瞬间就会爆掉，直接触发操作系统的 OOM Killer！

这一章我们就来拆解 Comet 是如何用 **原生列式 Shuffle** 和 **双向统一内存管控** 彻底治服这两只拦路虎的。

---

## 一、前置背景知识（零门槛）

先用大白话搞懂 Spark 里的 **Shuffle** 和 **内存管理** 是怎么回事。

### 1. 什么是 Shuffle？为什么它是大数据性能黑洞？

假设你有 100 台机器，每台机器上都存着一部分订单数据，现在要按用户 ID（`user_id`）分组统计每个人的消费总额。因为同一个用户的订单散落在不同机器上，必须先把所有数据按 `user_id` 的哈希值重新洗牌分发——相同 `user_id` 的数据必须送到同一台下游机器上汇总。这个 **跨节点重新分区、写磁盘、走网络拉取** 的过程，就是 Shuffle。

在传统 Spark 里，Shuffle 极其沉重：每条数据要先在 JVM 里算出分区号、序列化成行式二进制流、按分区排序或缓冲、压缩落盘；下游拉过来后再解压、反序列化变回行对象。

### 2. 什么是堆内内存、堆外内存与 OOM Killer？

在一个给足了 16GB 内存的容器（Pod）里运行 Spark Executor 时，内存大致被切分成两块：
- **JVM 堆内内存**（On-Heap）：受 Java `-Xmx` 限制，由 JVM 垃圾回收器管理。
- **堆外内存**（Off-Heap）：绕过 JVM 堆，直接向操作系统 `malloc` 申请的内存。Rust 原生算子（比如 HashJoin 建哈希表、Sort 排序缓冲区、Shuffle 写缓冲）用的全都是这块内存。

Spark 内部有一个总管账先生叫 **TaskMemoryManager**。原生 Spark 之所以能做到内存不够时自动把数据 **溢写（Spill）到磁盘** 而不崩溃，就是因为所有算子申请大块内存前，都要先向这位总管账先生打报告批预算；预算不够了，总管账先生就逼大家把手里的缓冲刷到磁盘上腾空间。

---

## 二、现有方案的痛点与竞品对比

当原生引擎介入后，如果 Shuffle 和内存管控没做好，立刻会暴露出两大灾难：

1. **只加速计算、不加速 Shuffle 的短板效应**：在 TPC-DS 或宽表 Join 作业中，Shuffle 往往占总耗时的 30% 到 50%。如果原生算子算完数据还要 `ColumnarToRow` 转回 JVM 走 Spark 默认的 `SortShuffleWriter`，下游读进来再 `RowToColumnar`，不仅多出两次全量格式转换，而且行式数据的压缩率远不如列式数据，网络和磁盘 IO 反而居高不下。
2. **内存双头管理导致的隐形 OOM**：如果 Rust 引擎只管自己设一个静态内存上限（比如写死 4GB），完全不理会 Spark 的 TaskMemoryManager，那么当同一台 Executor 上并发跑着 4 个 Task、既有 Spark 原生算子又有 Rust 原生算子时，两边的内存峰值一旦叠加，容器立刻因为超出物理上限被直接杀进程。

看看主流原生加速器在这两件事上的不同做法：

| 对比维度 | 原生 Spark（SortShuffle） | Apache Gluten（Velox） | Apache Auron（原 Blaze） | Apache DataFusion Comet |
| :--- | :--- | :--- | :--- | :--- |
| Shuffle 数据格式 | 行式 UnsafeRow 序列化流 | 列式压缩块（Velox / Arrow） | 列式 Arrow IPC 压缩块 | 列式 Arrow IPC 压缩块（LZ4 / Zstd / Snappy） |
| Shuffle 调度兼容 | 原生 Spark ShuffleManager | 自定义 ShuffleManager 对接 Spark 元数据 | 自定义 ShuffleManager 对接 Spark 元数据 | `CometShuffleManager` 无缝复用 Spark MapStatus 与网络传输 |
| 原生内存池与 Spark 联动 | 全部直连 TaskMemoryManager | 通过 JNI 回调 Spark 申请与释放 | 桥接 Spark TaskMemoryManager | `CometUnifiedMemoryPool` / `CometFairMemoryPool` 深度耦合 Spark 堆外池 |
| 内存不足处理 | 触发 Spark 算子溢写磁盘 | 触发 Velox 算子溢写磁盘 | 触发 DataFusion 溢写磁盘 | 双向联动：可触发 Rust 侧 Spill，也可通知 Spark 侧释放缓存 |

---

## 三、核心设计原理与架构权衡

### 1. 原生列式 Shuffle：复用 Spark 骨架，换掉 JVM 肌肉

Comet 在 Shuffle 上的设计极其务实：**不去重复造分布式网络传输和容错的轮子，而是替换掉最耗 CPU 的编码、分区、压缩与溢写环节**。

```text
  [ 上游 Map 端：Rust DataFusion 产出 Arrow RecordBatch ]
                     │
                     ▼  1. 向量化分区计算 (SIMD Murmur3 哈希，与 Spark 完全一致)
  [ CometShuffleExec (Rust 原生分区缓冲) ]
    ├─ 按目标分区把列式数据拆桶攒批
    ├─ 内存超限时自动按分区溢写 (Spill) 到本地临时磁盘
    └─ 编码为 Arrow IPC 格式 + 复用压缩器上下文 (LZ4 / Zstd) 压缩
                     │
                     ▼  2. 输出标准 Spark 格式的「数据文件 + 索引文件」
  [ 本地磁盘：shuffle_data + shuffle_index ]
                     │
                     ▼  3. 完全复用 Spark 原生网络服务 (BlockManager / RSS) 传输
  [ 下游 Reduce 端：CometShuffleBlockIterator ]
    └─ 直接读取压缩的 Arrow IPC 块 ──► 解压还原为 Arrow RecordBatch
       全程不经过 JVM 行式反序列化，直接喂给下游 Rust 算子！
```

这里有三个很巧妙的工程细节：
- **列式压缩率红利**：把同一列的数据挨在一起做 LZ4 或 Zstd 压缩，因为同列数据的分布高度相似，压缩体积通常比 Spark 行式 Shuffle 小 **20% 到 40%**，直接省下了宝贵的磁盘 IO 和集群网络带宽。
- **单文件多分区合并与压缩上下文复用**：为了避免打开成千上万个小文件耗尽操作系统的文件句柄，Comet 沿用了 Spark 经典的数据文件加索引文件布局，并在 Rust 侧复用压缩器内存缓冲区，避免每压一块数据就反复分配和释放大块内存。
- **天然兼容远程 Shuffle 服务**（RSS）：因为 Comet 依然遵守 Spark ShuffleManager 的元数据协议（汇报标准的 `MapStatus` 和分区字节数），它可以顺滑地对接外部 Shuffle 服务和 Spark AQE 的动态分区合并。

### 2. 统一内存管控：让 Rust 听从 Spark 总管账先生的指挥

为了彻底消灭双头管理导致的 OOM，Comet 给 DataFusion 定制了一套专属的 **内存池桥梁**，把 Rust 的内存账本直接接入了 Spark 的 `TaskMemoryManager`：

```text
  [ Rust DataFusion 算子 (如 HashJoin / Sort / Shuffle) ]
         │
         │  申请 16MB 内存 (try_grow)
         ▼
  [ CometMemoryPool (Rust 侧本地账本) ]
         │  本地预留池够用？直接扣减，0 次 JNI！
         │  不够用？批量向上申请一块大额预算 (减少 JNI 频次)
         ▼  JNI: acquireMemory(bytes)
  [ CometTaskMemoryManager (Java 侧，借用 org.apache.spark 包名) ]
         │  向 Spark 官方 TaskMemoryManager 统一记账
         ▼
  [ Spark UnifiedMemoryManager (堆外内存池) ]
    ├─ 预算充足 ──► 批准分配，返回给 Rust
    └─ 预算紧张 ──► 触发其他消费者溢写磁盘腾出空间；
                    若实在腾不出，返回失败 ──► Rust 算子优雅执行 Spill 落盘！
```

这套双向协同有两个极为关键的权衡设计：

1. **为什么把桥接类放进 `org.apache.spark` 包路径**？
   Spark 的内存管理器和 Shuffle 内部接口大量标记为包私有（`private[spark]`）。Comet 在 Java/Scala 侧直接把 `CometTaskMemoryManager` 放在 `org.apache.spark` 命名空间下，得以零反射开销、直接合法地和 Spark 内部内存账本对话。
2. **统一模式（Unified）与公平模式（Fair）的取舍**
   - **公平模式**（Fair Memory Pool）：把可用堆外内存平均切给每个并发算子，简单可控，防止单个大胃王算子饿死别人，但如果某个算子其实用不到那么多内存，会造成一定浪费。
   - **统一模式**（Unified Memory Pool）：彻底与 Spark 堆外池打通，谁需要谁申请，甚至允许极短时间的轻微超额记账（Overcommit）来避免频繁跨 JNI 申请小块内存带来的抖动，把内存利用率压榨到最高。

---

## 四、性能收益与适用边界

开启原生列式 Shuffle 与统一内存管控后，带来的收益是立竿见影的：
- **Shuffle 密集型查询提速显著**：大表 Join、全局 `GROUP BY` 和宽表重分区作业，由于省去了 JVM 行式序列化与反序列化，且磁盘和网络读写量减少 20% 到 40%，往往能贡献整个查询总提速的三分之一以上。
- **超大规模数据稳如磐石**：在内存受限的集群上跑 TB 级排序与聚合，Rust 算子会在预算触顶时精准触发磁盘 Spill，而不是像野生 C++ 扩展那样直接触发 OOM Killer 导致 Task 反复重试失败。

生产部署时的关键注意事项（适用边界）：
- **必须重新规划 Executor 内存配比**：原生 Spark 习惯把 80% 内存分给 JVM 堆内（`spark.executor.memory`），只留极少堆外内存。开启 Comet 后，计算主力搬到了堆外，必须显式调大堆外内存比例（`spark.memory.offHeap.enabled=true` 及 `spark.memory.offHeap.size`），同时适当缩小 JVM 堆内内存，否则会出现堆内闲得发慌、堆外频繁溢写的尴尬局面。
- **关注复杂类型的 Shuffle 支持度**：基础类型与常见嵌套类型都能走原生列式 Shuffle，但如果 Shuffle 的 Key 或 Value 包含 Comet 暂未支持的冷门复杂类型，Comet 会自动回退到 Spark 默认 Shuffle，此时需留意边界转换成本。

---

## 五、下一步看源码

看清了列式 Shuffle 如何复用 Spark 骨架、以及 Rust 与 JVM 如何共用一本内存总账后，你可以前往配套源码指南的 [第 3 章：统一内存池与双向耦合](../study-guide/03-arrow-ffi-zero-copy-and-memory-management.md) 和 [第 5 章：原生 Shuffle 与列式交换](../study-guide/05-native-shuffle-and-columnar-exchange.md)，深入阅读 `CometTaskMemoryManager` 与 `CometShuffleManager` 的核心代码。


---

<a id="part-6"></a>

## 05 100% Spark 语义兼容的血泪细节与选型对比：Comet vs Gluten/Velox vs Auron

把一个查询引擎跑快，其实只完成了一半工作；把一个 Spark 原生加速器真正推上核心生产集群，最折磨人、也最见功底的另一半工作只有六个字：**结果一模一样**。

在离线数仓和财务报表场景里，哪怕快了 5 倍，只要算出来的金额差了一分钱、某个字符串转日期的结果多了一个 `NULL`、或者本来该报错的整数溢出被静默绕过了，业务方就会立刻要求下线。这一章，我们揭开 Spark 语义兼容背后的血泪细节，并给出一份务实的选型决策指南。

---

## 一、前置背景知识（零门槛）

你可能觉得奇怪：大家跑的不都是标准 SQL 吗，加减乘除、大小比较、字符串转数字还能算得不一样？

其实，几乎每个成熟数据库都有一套历史包袱和 **方言怪癖**（SQL Dialect Quirks），Spark SQL 更是其中的集大成者。下面这五个高频边界，足以让任何照搬标准 SQL 引擎的加速器栽大跟头：

1. **浮点数的 `-0.0` 与 `NaN`**
   在 IEEE 754 浮点标准里，`NaN` 不等于任何数，甚至 `NaN != NaN`；而且 `+0.0` 和 `-0.0` 二进制位不同。但 Spark SQL 在做 `GROUP BY` 分组或 `JOIN` 关联时，规定 **所有 `NaN` 彼此相等且排在最大值之后**，并且把 `-0.0` 归一化为 `+0.0`。如果直接套用 Rust 或标准 SQL 的浮点哈希，同一组数据会被拆成两组！
2. **ANSI 模式 vs 传统宽容模式**（Legacy Mode）
   在 Spark 默认的传统模式下，除以零返回 `NULL`、`CAST('abc' AS INT)` 返回 `NULL`、整数加法溢出直接静默回绕（变成负数）；而开启 `spark.sql.ansi.enabled=true` 后，这些操作全部必须立刻抛出异常终止查询。加速器必须同时完美复刻这两种截然相反的行为。
3. **Decimal 精度与舍入规则**
   金融和电商报表最爱用 `Decimal(38, 10)`。两个高精度 Decimal 相乘相除后，结果应该保留几位整数、几位小数、超出 38 位时是截断还是四舍五入（HALF_UP vs HALF_EVEN），Spark 有一套极其严苛的内部公式，稍有偏差就会导致对账失败。
4. **时区与夏令时**（Timezone & DST）
   Spark 的时间戳转换深度依赖 Java 的 `java.time` 与 `ZoneId` 规则，不同历史年份的夏令时跳变、甚至遗留的儒略历与格里高利历切换（1582 年以前），Rust 生态的日期库默认行为与 JVM 存在细微差别。
5. **NULL 排序与三值逻辑**
   `ORDER BY` 默认 `NULLS FIRST` 还是 `NULLS LAST`、`IN` 列表里混入 `NULL` 时的逻辑判定、以及空字符串与 `NULL` 在 `CAST` 中的细微区别，都需要逐项对齐。

---

## 二、现有方案的痛点与竞品对比

面对这成百上千条 Spark 语义细节，行业里主流的三个开源原生加速器——**Apache DataFusion Comet**、**Apache Gluten**（Velox） 和 **Apache Auron**（原 Blaze）——走出了各具特色的工程路线。

把它们放在同一张选型决策表里，优劣一目了然：

| 对比维度 | Apache DataFusion Comet | Apache Gluten（Velox） | Apache Auron（原 Blaze） |
| :--- | :--- | :--- | :--- |
| 底层内核与语言 | Rust + Apache DataFusion | C++ + Meta Velox | Rust + Apache DataFusion |
| 算子覆盖率与成熟度 | 快速追赶，TPC-H/TPC-DS 核心链路已非常成熟 | 生态最久、算子与复杂类型覆盖最广 | 经过字节/阿里等超大规模生产验证，核心批处理极稳 |
| 语义对齐策略 | 极度严格：默认保守回退，独立维护 `spark-expr` 逐项复刻 Spark 语义 | 依赖 Velox 的 Spark 函数库，部分冷门行为需开关控制 | 针对生产高频算子深度定制 DataFusion，务实对齐 |
| 编译打包与运维成本 | 低：单一 Rust Cargo 工程，编译产物为一个静态链接动态库 | 高：C++ 工具链与第三方依赖庞大，排障与交叉编译较重 | 低：单一 Rust Cargo 工程，打包部署轻量 |
| 内存安全与稳定性 | 高：Rust 编译期防内存越界 + JNI 层 Panic 捕获转 Java 异常 | 中：C++ 存在段错误崩溃风险，需配合核心转储排查 | 高：Rust 内存安全 + Panic 隔离 |
| 社区与长期演进 | 直属 Apache DataFusion 旗下，Arrow/Parquet/DataFusion 红利同步最快 | Apache 顶级生态，Intel、Meta、IBM 等大厂重度投入 | Apache 孵化项目，国内大数据社区活跃度高 |

---

## 三、核心设计原理与架构权衡

为了在 **极致性能** 与 **100% 正确性** 之间找到平衡，Comet 在架构上做了三项非常硬核的设计决策：

```text
  Spark SQL 表达式 / 算子
          │
          ▼  第 1 道防线：Driver 端静态兼容校验
  CometRule + SupportLevel 检查
    ├─ 确认 100% 语义等价 (Compatible) ──► 下推至 Rust `spark-expr`
    ├─ 存在细微语义差异 (Incompatible) ──► 默认安全回退 JVM（允许显式配置放行）
    └─ 暂未实现 (Unsupported)          ──► 回退 JVM
          │
          ▼  第 2 道防线：Rust 侧独立 Spark 语义层
  native/spark-expr（不强改上游 DataFusion 通用逻辑）
    ├─ 浮点归一化（-0.0 -> +0.0，统一 NaN 排序与哈希）
    ├─ 双模式计算（严格读取 EvalMode：LEGACY / ANSI / TRY）
    └─ 对齐 JVM 的 Decimal 精度推导、Cast 与正则匹配
          │
          ▼  第 3 道防线：自动化回归测试矩阵
  直接拉起 Spark 官方 SQL 测试套件（Spark SQL Test Suite）
  逐条比对「原生 Spark 结果」vs「Comet 加速结果」（逐行逐列校验）
```

### 1. 宁可慢一点回退，绝不静默算错

这是 Comet 团队最核心的工程信条。很多时候，一个函数（比如某个特殊的字符串转时间戳格式）在 99.9% 的数据上和 Spark 一致，但在 0.1% 的非法输入上行为不同。Comet 选择把这类表达式标记为 **Incompatible**（不兼容），默认直接回退给 Spark 执行，同时给用户留出配置开关（例如允许对特定表达开启非严格兼容模式）。把 **正确性设为默认选项，把激进提速交给知情的工程师手动开启**，极大降低了生产落地的心智负担。

### 2. EvalMode 显式透传：一份内核支持三种模式

Spark 表达式其实有三种求值模式：**LEGACY**（宽容返回 NULL）、**ANSI**（严格抛出异常） 和 **TRY**（如 `try_cast`，强制吞掉错误返回 NULL）。Comet 在序列化 Protobuf 计划时，会把每个表达式对应的 `EvalMode` 一起传给 Rust。底层 Rust 内核根据这个枚举精准决定遇到溢出或非法格式时是填 NULL 还是立刻抛 `CometNativeException`，彻底避免了模式错乱。

### 3. 站在 Spark 官方测试套件的肩膀上

手写几百个单元测试远远不够覆盖 Spark 十年积累的边角料。Comet 直接在持续集成流水线里挂载了 **Spark 官方自带的数千个 SQL 集成测试**，把每条测试分别在原生 Spark 和开启 Comet 的 Spark 上跑一遍，对输出结果、数据类型甚至异常类型做逐一比对。只要有一丝偏差，立刻修补或标记回退。

---

## 四、性能收益与适用边界：团队应该怎么选型？

落到实际技术选型上，没有绝对完美的引擎，只有最契合你团队现状的方案：

- **优先选择 Apache DataFusion Comet 的场景**：
  - 你的团队正在拥抱 **Rust / Arrow / Iceberg / Parquet** 现代湖仓技术栈，希望用最低的编译和维护成本给 Spark 提速。
  - 你极度看重 **语义严格一致** 与 **进程稳定性**（不想半夜起来查 C++ Executor Segfault）。
  - 你的核心负载是标准 Parquet/Iceberg 上的离线数仓 ETL、BI 聚合查询与宽表 Join，且希望跟随 DataFusion 社区持续享受底层 SIMD 和对象存储优化红利。
- **优先考虑 Apache Gluten（Velox）的场景**：
  - 你们集群重度依赖非常复杂的 Hive/Spark 老旧函数或冷门特性，需要当前全行业最广的算子覆盖面。
  - 团队具备深厚的 C++ 基础设施维护能力，或者同时也在使用 Presto/Velox 希望统一底层计算引擎。
- **优先考虑 Apache Auron（原 Blaze）的场景**：
  - 团队希望在 Rust + DataFusion 路线上参考国内超大规模离线批处理（特别是特定 Spark 版本与远程 Shuffle 深度定制）的成熟生产经验。
- **暂不建议盲目上原生加速器的场景**：
  - 作业逻辑 80% 都在跑重度 Java/Scala 自定义 UDF 或 PySpark Pandas UDF（算子下推率极低，反而增加列行转换负担）。
  - 集群规模很小、单次作业只跑几秒钟，此时优化数据分区与小文件合并的投入产出比远高于引入原生加速器。

### 生产灰度落地的三步最佳实践

如果你决定在团队里试点 Comet，建议按这三步稳扎稳打：
1. **先做影子比对与覆盖率审计**：挑 10 条最耗资源的离线核心 SQL，开启 Comet 的回退解释日志，确认主要 Scan、Join、Agg 和 Shuffle 都能顺利下推，再对产出表做全量数据 Diff 校验。
2. **调优堆外内存配比**：把一部分原本分给 JVM 堆内的内存划拨给堆外内存，避免原生池空间捉襟见肘导致无谓的磁盘 Spill。
3. **按队列逐步放量**：先在只读 BI 查询和非核心数仓队列开启，监控 Executor 内存水位与任务耗时曲线稳定后，再推广至核心链路。

---

## 五、下一步看源码

至此，你已经完整掌握了 DataFusion Comet 从计划拦截、跨语言零拷贝、原生扫描执行、列式 Shuffle 内存协同到语义兼容的全部核心设计。你可以前往配套源码指南的 [第 4 章：Spark 语义表达式实现](../study-guide/04-native-parquet-scan-and-spark-expressions.md) 和 [第 6 章：Comet 与 Auron 的权衡与架构启示](../study-guide/06-comet-vs-auron-tradeoffs-and-lessons.md)，对照真实代码进一步验证这些工程取舍。

