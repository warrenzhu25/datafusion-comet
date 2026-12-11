# 00 为什么需要 DataFusion Comet：Spark JVM 的性能天花板与原生向量化加速器之争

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
