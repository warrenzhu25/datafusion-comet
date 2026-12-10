# Apache DataFusion Comet 原理与源码导读（完整单页版）

> 本文件由分章文档自动汇总，方便在 GitHub 浏览器中一页到底连续阅读。需要离线或 Kindle 阅读可下载 [datafusion-comet-study-guide-zh-CN.epub](datafusion-comet-study-guide-zh-CN.epub)。

## 目录

- [Apache DataFusion Comet 源码精读与原理指南](#part-0)
- [第 1 章：架构总览与 Spark 到 Native 的桥接机制](#part-1)
- [第 2 章：Catalyst 物理计划翻译、兼容性分级与智能回退](#part-2)
- [第 3 章：Arrow FFI 零拷贝交换与统一堆外内存管理](#part-3)
- [第 4 章：原生 Parquet 扫描与 Spark SQL 语义对齐](#part-4)
- [第 5 章：原生列式 Shuffle 与 Arrow IPC 数据交换](#part-5)
- [第 6 章：混合引擎的架构权衡、Comet vs. Auron 对照与工程启示](#part-6)
- [术语表（Glossary）](#part-7)

---

<a id="part-0"></a>

## Apache DataFusion Comet 源码精读与原理指南

> 基于 `apache/datafusion-comet`（版本 `1.3.0`，提交 `ad87148`，底层依赖 Apache Arrow `59.2.0` 与 Apache DataFusion `55.2.0`）编写的原理博客 + 核心源码导读 + 术语表。

Apache DataFusion Comet 是 Apache Spark 的原生列式执行加速器。它的核心目标非常直接：**在不修改任何现有 Spark SQL、DataFrame 或 PySpark 业务代码的前提下，将 Spark 的查询算子、表达式求值、Parquet/Iceberg 扫描与 Shuffle 全链路替换为基于 Apache Arrow 内存布局的 Rust 原生实现（由 Apache DataFusion 驱动）**，从而彻底摆脱 JVM 逐行执行与 GC 停顿的瓶颈。在官方 TPC-DS 1TB（SF 1000）基准测试中，Comet 相比原生 Spark 4.2 可带来约 2 倍的端到端加速，对应约 50% 的计算成本节省。

本系列指南面向希望深入理解「JVM 分布式调度框架 + Rust 原生向量化引擎」混合架构的工程师。每一章都遵循**先讲清原理与动机、再贴出带精确行号和中文注释的真实源码、最后总结工程取舍**的节奏，所有文件路径、结构体名称与行号均严格对应当前克隆仓库。

---

## 一、阅读路线图

| 章节 | 文件 | 核心问题与覆盖内容 |
| :--- | :--- | :--- |
| 导读 | `README.md` | 仓库双语言布局、Comet 定位、与 Tungsten / Gluten-Velox / Auron 的全景对比 |
| 第 1 章 | `01-architecture-spark-to-native-bridge.md` | 为什么 Spark JVM 会遇到性能墙？从 Catalyst 扩展、Protobuf 计划序列化、JNI 边界到 DataFusion 双模式执行循环的完整调用链 |
| 第 2 章 | `02-catalyst-plan-translation-and-fallback.md` | Comet 如何遍历 Spark 物理计划树、按 `SupportLevel` 判定原生执行或回退、通过 `CodegenDispatchFallback` 留住单表达、以及如何避免过渡频繁的回退抖动 |
| 第 3 章 | `03-arrow-ffi-zero-copy-and-memory-management.md` | 跨 JNI 零拷贝的 Arrow C Data Interface（`FFI_ArrowArray` / `FFI_ArrowSchema`），以及 Spark `TaskMemoryManager` 与 DataFusion `MemoryPool` 的双向耦合与超额记账（overcommit） |
| 第 4 章 | `04-native-parquet-scan-and-spark-expressions.md` | 原生 Parquet 扫描器（分片拆分序列化、行组裁剪、预取元数据）与 `native/spark-expr/` 如何逐项对齐 Spark SQL 语义（Cast、溢出报错、Decimal、正则与浮点归一化） |
| 第 5 章 | `05-native-shuffle-and-columnar-exchange.md` | `CometShuffleManager` 与 `native/shuffle/` 如何绕开 JVM 序列化开销，实现 Murmur3 向量化分区、Arrow IPC 块压缩（LZ4/Zstd/Snappy）复用上下文与单文件多分区溢写 |
| 第 6 章 | `06-comet-vs-auron-tradeoffs-and-lessons.md` | 深入剖析混合引擎的四大工程权衡（JNI 边界代价、列行转换回退代价、Spark 语义一致性成本、内存池耦合），以及与 Apache Auron 的路线对照和架构启示 |
| 术语表 | `glossary.md` | 用通俗中文速查 Spark（Catalyst、Tungsten、UnsafeRow、Shuffle、TaskMemoryManager）、Arrow FFI 与 Rust/JNI 核心概念 |

---

## 二、JVM + Rust 双栈仓库全景

Comet 采用「上层 Scala/Java 负责与 Spark Catalyst、调度器和内存管理器对接，底层 Rust Workspace 负责向量化计算、存储 I/O 与列式 Shuffle」的清晰分层。整个仓库的核心目录结构如下：

```text
datafusion-comet/
├── common/                          # JVM 公共异常与共享基础类（CometNativeException 等）
├── spark/                           # Spark 集成层（Scala + Java）
│   └── src/main/
│       ├── java/org/apache/
│       │   ├── comet/               # NativeBase, NativeLibrary, CometShuffleBlockIterator 等
│       │   └── spark/               # CometTaskMemoryManager（直接访问 Spark 包内私有 API）
│       └── scala/org/apache/
│           ├── comet/               # CometSparkSessionExtensions, Native, CometExecIterator
│           │   ├── rules/           # CometRule, CometScanRule, CometExecRule, 回退与去重规则
│           │   ├── serde/           # QueryPlanSerde, SupportLevel, 各类算子与表达式序列化器
│           │   └── vector/          # NativeUtil（Arrow C Data Interface 导入导出封装）
│           └── spark/sql/comet/     # CometNativeScanExec, CometShuffleManager, CometNativeShuffleWriter 等
└── native/                          # Rust Cargo Workspace（edition = 2021, rust-version = 1.95.0）
    ├── proto/                       # Protobuf 定义（operator.proto, expr.proto, partitioning.proto 等）
    ├── jni-bridge/                  # JNI 类/方法缓存与桥接（CometTaskMemoryManager, ShufflePartitionPusher）
    ├── common/                      # 跨 crate 公共工具（如 zero_offsets 偏移归零、UTF-8 有损解码）
    ├── spark-expr/                  # Spark 兼容表达式与聚合函数（Cast、溢出算术、Decimal、RLike、HLL）
    ├── operators/                   # 独立原生算子（Filter, Projection, Expand, Explode, RankLimit 等）
    ├── shuffle/                     # 原生列式 Shuffle（Hash/Range 分区、IPC 块编码、LZ4/Zstd、Spill）
    ├── core/                        # 核心运行时（jni_api.rs, PhysicalPlanner, memory_pools, parquet_exec）
    ├── local/                       # 无 Shuffle 本地执行路径
    └── comet-udf-sdk/               # 原生 C/Rust UDF SDK
```

值得注意的一个工程细节是：在 `spark/src/main/java/org/apache/spark/` 目录下放了 `CometTaskMemoryManager.java`，而在 `spark/src/main/scala/org/apache/spark/sql/comet/` 下放了各类 `Comet*Exec`。之所以借用 `org.apache.spark` 包路径，是因为 Spark 的 `MemoryManager`、`MapStatus`、`IndexShuffleBlockResolver` 等大量关键内部接口都被标记为 `private[spark]`，只有处于同一包命名空间下才能无反射或低开销地直接集成。

---

## 三、Comet 如何加速 Spark：与同类引擎的全景对比

在 Spark 生态中，针对「如何突破 JVM 瓶颈」主要有四条技术路线：Spark 自带的 **Tungsten**、基于 C++ Velox 的 **Apache Gluten**、以及同属 Rust + DataFusion 阵营的 **Apache DataFusion Comet** 与 **Apache Auron**（原 Blaze）。下面从核心维度做一张横向对照表：

| 对比维度 | 原生 Spark（Tungsten） | Apache Gluten（Velox） | Apache DataFusion Comet | Apache Auron（原 Blaze） |
| :--- | :--- | :--- | :--- | :--- |
| 实现语言与原生内核 | Java/Scala + Janino 动态代码生成 | C++（Meta Velox） | Rust（Apache DataFusion `55.2.0`） | Rust（Apache DataFusion） |
| 内存数据模型 | `UnsafeRow`（行式紧凑二进制） | Velox Vector / Arrow | 端到端 Apache Arrow 列式（`59.2.0`） | Apache Arrow 列式 |
| 跨语言计划协议 | 无（纯 JVM 内部对象） | Substrait（标准化关系代数 IR） | 自定义 Protobuf（紧贴 Spark 算子/表达式语义） | 自定义 Protobuf |
| 跨 JNI 数据交换 | 无 | Arrow C Data Interface | Arrow C Data Interface（`FFI_ArrowArray` + `FFI_ArrowSchema`） | Arrow C Data Interface |
| 内存管理集成 | Spark `TaskMemoryManager` | 自管内存池 + Spark 回调 | `CometUnifiedMemoryPool` / `CometFairMemoryPool` 对接 Spark 堆外池 | 对接 Spark `TaskMemoryManager` |
| 不兼容表达式处理 | 原生执行 | 整个算子回退到 Spark JVM | 支持分级 `SupportLevel` + `CodegenDispatchFallback` 管线内执行单表达 | 算子级回退到 Spark JVM |
| 编译与部署复杂度 | 零原生依赖 | C++ 依赖链较重（Boost/Folly/Velox） | 单一 Cargo Workspace，静态链接到单个动态库 | Cargo Workspace，单一动态库 |

如果用一句话概括 Comet 的设计哲学：**它没有试图把 Spark 强行塞进一个通用中间表示，也没有要求用户重写 SQL，而是在保留 Spark 调度器、AQE（自适应查询执行）和统一内存管理的前提下，用 Rust + DataFusion 打造了一条「Arrow-native end-to-end」的原生快车道，并在快车道与 JVM 之间修好了零拷贝匝道和自动兜底机制。**

接下来，我们从第 1 章开始，顺着一条 SQL 查询的真实生命周期，逐层拆解 Comet 的核心架构与源码。


---

<a id="part-1"></a>

## 第 1 章：架构总览与 Spark 到 Native 的桥接机制

## 1.1 背景：为什么原生 Spark 的 JVM + Tungsten 会撞上性能墙？

在大数据分析场景里，Apache Spark 早已不是早期「满屏 Java 对象、每秒触发数次 GC」的初代形态。从 Spark 1.5 引入 Tungsten 引擎以来，Spark 做了两件极其出色的优化：第一，用 `UnsafeRow` 将每条记录的字段紧凑地拍平到连续字节数组（支持堆外内存），大幅减少 Java 对象头和 GC 扫描压力；第二，用全阶段代码生成（Whole-Stage Codegen，WSCG）把一连串 `Filter -> Project -> HashAggregate` 算子编译成单个 `while` 循环的 Java 字节码，消除了传统火山模型（Volcano Model）中大量的虚函数调用。

但即便如此，在现代多核 CPU 与 TB 级列式存储（Parquet / Iceberg）面前，这套架构依然存在四道难以逾越的硬墙：

1. **行式模型与列式存储的天然错配**：Parquet 文件在磁盘上是按列压缩和编码的（字典编码、RLE、Bit-Packing）。原生 Spark 哪怕在最底层用了向量化 Parquet 读取器，一旦进入 `WholeStageCodegen`，仍必须逐行拼装成 `UnsafeRow` 才能继续往下算。这导致 CPU 缓存行里混杂了不需要的列，也无法利用现代 CPU 的 SIMD（单指令多数据）指令集同时处理 4 到 16 个元素。
2. **JVM JIT 编译器的优化天花板**：WSCG 生成的 Java 代码依赖 HotSpot C2 编译器在运行时做自动向量化（Auto-Vectorization）。然而，带有空值判断（Nullability）、边界检查、字符串解码或复杂 `CASE WHEN` 分支的循环往往会直接打断 JIT 的向量化分析，退化成标量逐行执行。
3. **跨算子与 Shuffle 的序列化开销**：原生 Spark 的 Hash Join 探查、外部排序和 Shuffle 写盘依然伴随大量 JVM 堆对象分配、Unsafe 字节拷贝与行式压缩，在宽表和高基数聚合下 GC 停顿与 CPU 开销会急剧放大。
4. **异步 I/O 与多级流水线的缺失**：Spark Task 线程模型本质上是同步阻塞的——一个 Task 占一个 JVM 线程，拉取一批数据、算完再拉下一批。面对云端对象存储（S3/GCS/ABFS）的高延迟，原生扫描很难在不增加额外线程池复杂度的情况下做深度的异步预取与解码重叠。

Comet 给出的解法是**彻底切换计算范式**：让 Spark 继续扮演它最擅长的「分布式调度器、Catalyst 逻辑优化器、AQE 动态调优器与集群资源管家」，而把真正吃 CPU 和内存带宽的数据平面（扫描、过滤、投影、连接、聚合、排序、窗口、Shuffle）整段交给 Rust 编写的 Apache DataFusion 向量化引擎执行。

---

## 1.2 全链路数据流：从 Catalyst 扩展到 DataFusion 执行循环

一条 Spark SQL 在启用 Comet 后，会经历五个清晰衔接的阶段：

```text
Spark SQL / DataFrame
        │
        ▼ (1) Catalyst 物理计划阶段：CometSparkSessionExtensions 注入规则
┌──────────────────────────────────────────────────────────────────────┐
│  CometRule = CometScanRule -> CometExecRule                          │
│  将支持的 SparkPlan 子树翻译为 Protobuf (OperatorOuterClass.Operator)  │
│  并包裹为 CometNativeExec（如 CometProjectExec / CometHashJoinExec）  │
└──────────────────────────────────────────────────────────────────────┘
        │
        ▼ (2) Task 调度到 Executor：CometExecIterator 启动
┌──────────────────────────────────────────────────────────────────────┐
│  Native.createPlan(...)  ──JNI──▶  Java_org_apache_comet_Native_createPlan
│  传递 Protobuf 计划字节、配置、输入流句柄、CometTaskMemoryManager       │
│  Rust 侧构建 ExecutionContext 并把裸指针 (jlong) 返回给 JVM            │
└──────────────────────────────────────────────────────────────────────┘
        │
        ▼ (3) 迭代拉取批次：CometExecIterator.hasNext / getNextBatch
┌──────────────────────────────────────────────────────────────────────┐
│  NativeUtil 预先分配空壳 FFI_ArrowArray / FFI_ArrowSchema 内存地址     │
│  Native.executePlan(stage, part, planPtr, arrayAddrs, schemaAddrs)   │
│  Rust 侧驱动 DataFusion SendableRecordBatchStream 产出 RecordBatch    │
│  通过 Arrow C Data Interface 零拷贝写入上述地址，返回行数（-1 表示 EOF）│
└──────────────────────────────────────────────────────────────────────┘
        │
        ▼ (4) 资源回收：CometExecIterator.close() + TaskCompletionListener
┌──────────────────────────────────────────────────────────────────────┐
│  Native.releasePlan(planPtr) ──▶ Box::from_raw 释放 ExecutionContext  │
│  同步刷出最终 Metrics、释放 JNI GlobalRef 与内存池注册项               │
└──────────────────────────────────────────────────────────────────────┘
```

下面我们顺着这条链路，逐一走进真实源码。

---

## 1.3 源码导读一：Catalyst 扩展点如何切入 Spark（含 AQE 路径）

Comet 并不需要修改 Spark 源码，它通过标准的 `SparkSessionExtensions` 机制把自己挂载到 Spark 的物理计划生成流水线中。核心入口位于 `CometSparkSessionExtensions.scala`。

从源码注释与实现可以看到，Comet 同时覆盖了 **非 AQE（静态物理计划）** 和 **AQE（自适应查询执行）** 两条路径：
- 通过 `injectColumnar` 注册 `CometColumnar`，在 Spark 插入列行转换（`ColumnarToRow` / `RowToColumnar`）**之前**执行 `CometRule`（先扫描替换、再算子替换），在插入转换**之后**执行 `postColumnarTransitions`（包括回退过度转换的 Stage、消除冗余转换等）。
- 通过 `injectQueryStagePrepRule` 注册 `CometRule(session, queryStagePrep = true)`，确保在 AQE 切分每个 QueryStage 之前就能先把算子转成 Comet 节点。
- 针对 AQE 动态分区裁剪（DPP）、子查询复用和 Shuffle 分区合并，额外注入了三个 QueryStage 优化规则。

来看真实源码（`spark/src/main/scala/org/apache/comet/CometSparkSessionExtensions.scala:90-119`）：

```scala
class CometSparkSessionExtensions
    extends (SparkSessionExtensions => Unit)
    with Logging
    with ShimCometSparkSessionExtensions {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    // 防止用户同时通过 spark.sql.extensions 和 withExtensions 重复注册导致规则跑两遍
    if (!CometSparkSessionExtensions.markConfigured(extensions)) {
      logDebug("Comet extension already applied to these session extensions; skipping")
      return
    }
    // 1. 注入列式转换前/后规则（非 AQE 主路径，以及 AQE 的 stage 后处理）
    extensions.injectColumnar { session => CometColumnar(session) }
    // 2. 注入 AQE 查询阶段准备规则，让 AQE 在切分 Stage 前就能看到 Comet 算子
    extensions.injectQueryStagePrepRule { session =>
      CometRule(session, queryStagePrep = true)
    }
    // 3. 注入 AQE 阶段优化规则（动态分区裁剪、子查询复用、Shuffle 分区合并）
    injectQueryStageOptimizerRuleShim(extensions, CometPlanAdaptiveDynamicPruningFilters)
    injectQueryStageOptimizerRuleShim(extensions, CometReuseSubquery)
    injectQueryStageOptimizerRuleShim(extensions, CometCoalesceShufflePartitions)
    // 4. 注入 Iceberg 原生写入规划策略
    extensions.injectPlannerStrategy { session => IcebergWriteStrategy(session) }
  }

  case class CometColumnar(session: SparkSession) extends ColumnarRule {
    // 列行转换前：先运行 CometScanRule，再运行 CometExecRule
    override def preColumnarTransitions: Rule[SparkPlan] = CometRule(session)

    // 列行转换后：依次运行过渡频繁回退、冗余转换消除、缓存构建等后处理规则
    override def postColumnarTransitions: Rule[SparkPlan] = {
      val rules = CometRule.postColumnarRules(session)
      plan => rules.foldLeft(plan) { case (p, rule) => rule(p) }
    }
  }
}
```

此外，在 `CometSparkSessionExtensions.isCometLoaded`（`CometSparkSessionExtensions.scala:138-169`）中还有一道关键的环境守卫：它会检查 `spark.comet.enabled`、是否开启了 Spark 堆外内存（`spark.memory.offHeap.enabled`）或显式开启了堆内模式、是否配置了 `CometShuffleManager`（或 Celeborn 变体），以及平台是否为小端序和本地动态库是否加载成功。只要任一前置条件不满足，Comet 就会安全退回原生 Spark，不会导致作业崩溃。

---

## 1.4 源码导读二：JVM 侧 JNI 接口与执行迭代器

当物理计划被序列化为 Protobuf 字节数组并随 Spark Task 分发到各个 Executor 后，每个分区都会实例化一个 `CometExecIterator`，并通过 `Native` 类声明的 `@native` 方法跨越 JNI 边界。

先看 `Native.scala` 中最核心的三个生命周期接口（`spark/src/main/scala/org/apache/comet/Native.scala:67-160`）：

```scala
class Native extends NativeBase {
  // 1. 创建原生执行上下文：传入 Protobuf 计划、Spark 配置、输入流数组、内存管理器与指标节点
  // 返回值 Long 实际上是 Rust 堆上 Box<ExecutionContext> 的裸指针地址
  @native def createPlan(
      id: Long,
      iterators: Array[Object],
      plan: Array[Byte],
      configMapProto: Array[Byte],
      partitionCount: Int,
      metrics: CometMetricNode,
      metricsUpdateInterval: Long,
      taskMemoryManager: CometTaskMemoryManager,
      localDirs: Array[String],
      batchSize: Int,
      offHeapMode: Boolean,
      memoryPoolType: String,
      memoryLimit: Long,
      offHeapSize: Long,
      taskAttemptId: Long,
      taskCPUs: Long,
      keyUnwrapper: CometFileKeyUnwrapper,
      taskContext: TaskContext,
      classLoader: ClassLoader): Long

  // 2. 拉取下一批结果：JVM 提前把每列 ArrowArray / ArrowSchema 结构体的内存地址传进去
  // 返回本批行数；返回 -1 代表数据流结束（EOF）
  @native def executePlan(
      stage: Int,
      partition: Int,
      plan: Long,
      arrayAddrs: Array[Long],
      schemaAddrs: Array[Long]): Long

  // 3. 释放原生执行上下文及其持有的所有 JNI 全局引用与内存池句柄
  @native def releasePlan(plan: Long): Unit
}
```

再看 `CometExecIterator` 如何把这套底层指针协议封装成标准的 Spark `Iterator[ColumnarBatch]`（`spark/src/main/scala/org/apache/comet/CometExecIterator.scala:255-344`）：

```scala
  private def getNextBatch: Option[ColumnarBatch] = {
    assert(partitionIndex >= 0 && partitionIndex < numParts)
    val ctx = TaskContext.get()

    try {
      val result = withTrace(
        s"getNextBatch[JVM] stage=${ctx.stageId()}",
        tracingEnabled, {
          // 委托 NativeUtil 分配 FFI 结构体，再调用 JNI executePlan 填充数据
          nativeUtil.getNextBatch(
            numOutputCols,
            (arrayAddrs, schemaAddrs) => {
              nativeLib.executePlan(ctx.stageId(), partitionIndex, plan, arrayAddrs, schemaAddrs)
            })
        })
      result
    } catch {
      // 如果失败源头是 JVM 输入迭代器，还原原始 Java 异常而非只抛 Rust 文本
      case InputFailure(failure) => throw failure
      // 把 Rust 侧带 JSON 载荷的 Spark 兼容错误（如 ANSI 溢出）转回精确的 Spark 异常类
      case e: CometQueryExecutionException =>
        logError(s"Native execution for task $taskAttemptId failed", e)
        throw SparkErrorConverter.convertToSparkException(e, taskFilePaths)
      case e: CometNativeException =>
        logError(s"Native execution for task $taskAttemptId failed", e)
        throw e
    }
  }

  override def hasNext: Boolean = {
    if (closed) return false
    if (nextBatch.isDefined) return true

    // 拉取新批次前必须先关闭上一批，防止覆写底层复用的 native buffer
    if (prevBatch != null) {
      prevBatch.close()
      prevBatch = null
    }

    nextBatch = getNextBatch
    if (nextBatch.isEmpty) {
      // 若本计划是本地 Shuffle Write，必须在 close 释放上下文前读出各分区偏移量
      readPartitionOffsetsBeforeClose()
      close()
      false
    } else {
      true
    }
  }
```

注意 `CometExecIterator` 构造函数中还注册了 `TaskContext.get().addTaskCompletionListener`（`CometExecIterator.scala:238-240`），即便下游算子提前中断（例如 `LIMIT 10` 提前停止迭代）或抛出异常，Task 结束时也一定会自动触发 `close()` -> `nativeLib.releasePlan(plan)`，从机制上杜绝原生内存泄漏。

---

## 1.5 源码导读三：Rust 侧 `ExecutionContext` 与双模式执行循环

跨过 JNI 之后，所有入口函数都汇聚在 `native/core/src/execution/jni_api.rs`。文件顶部的架构注释阐明了 Comet 的 JNI 分层原则：**JNI 入口函数只做最薄的参数拆箱，立即转交不含 JNI 类型的纯 Rust 核心函数执行；所有错误与 Panic 均由 `try_unwrap_or_throw` 统一捕获并转换为 JVM 异常，绝不允许 Rust Panic 穿透 FFI 边界导致整个 Executor JVM 崩溃。**

`ExecutionContext` 是单个分区在 Rust 侧的“总控结构体”，它在 `createPlan` 时分配在堆上并以裸指针形式跨 JNI 保活，直到 `releasePlan` 被释放（`native/core/src/execution/jni_api.rs:539-575`）：

```rust
/// Comet 原生执行上下文，在多次 JNI executePlan 调用之间保持存活
pub(crate) struct ExecutionContext {
    /// 执行上下文 ID
    pub id: i64,
    /// 反序列化后的 Protobuf Spark 物理计划
    pub spark_plan: Operator,
    /// 分区总数
    pub partition_count: usize,
    /// 由 PhysicalPlanner 转换得到的 DataFusion 根算子（延迟到首次 executePlan 构建）
    pub root_op: Option<Arc<SparkPlan>>,
    /// JVM 侧喂入数据的普通扫描源（如 SparkToColumnar / Broadcast）
    pub scans: Vec<ScanExec>,
    /// JVM 侧喂入数据的 Shuffle 块扫描源
    pub shuffle_scans: Vec<ShuffleScanExec>,
    /// 输入源对象的 JNI 全局引用，防止被 JVM GC 回收
    pub input_sources: Vec<Arc<Global<JObject<'static>>>>,
    /// DataFusion 异步 RecordBatch 流（有 JVM 输入时使用）
    pub stream: Option<SendableRecordBatchStream>,
    /// 后台 Tokio 生产者任务（纯原生无 JVM 输入时使用，支持异步 I/O 预取）
    batch_producer: Option<BatchProducer>,
    /// 当前计划所有内存预留统一经过的内存池
    plan_memory: Arc<PlanMemoryPool>,
    /// 指向 JVM CometMetricNode 的全局引用，用于定时回传执行指标
    pub metrics: Option<Arc<Global<JObject<'static>>>>,
    pub metrics_update_interval: Option<Duration>,
    pub metrics_last_update_time: Instant,
    /// DataFusion SessionContext（承载配置、对象存储、UDF 注册表等）
    pub session_ctx: Arc<SessionContext>,
    // ...（省略调试开关、Tracing、JVM UDF 所需的 TaskContext / ClassLoader 全局引用等）
}
```

最精妙的设计藏在 `execute_plan`（`native/core/src/execution/jni_api.rs:1598-1690`）之中。注意这里有两个非常反直觉但极其重要的工程决策：

1. **延迟构建 DataFusion 物理计划**：`createPlan` 时并没有立刻调用 `planner.create_plan`，而是推迟到**第一次 `executePlan`** 才构建 `root_op` 和 `stream`。原因在注释里写得清清楚楚：在有 JVM 输入的情况下，只有真正开始拉取数据时才能知道输入列是否带字典编码，因此延迟初始化能避免计划阶段 Schema 不匹配。
2. **动静分离的双模式执行循环**：
   - **纯原生路径（无 JVM 输入，如 Native Parquet Scan / Iceberg Scan）**：`scans` 和 `shuffle_scans` 均为空。此时 Comet 会用 `BatchProducer::spawn(&get_runtime(), stream)` 把 DataFusion 执行流派发到全局 Tokio 异步运行时中运行，而当前的 Spark Executor JVM 线程只需在 `blocking_recv` 上休眠等待下一批结果（并在超时窗口到达时顺便向 JVM 上报一次 Metrics）。这样不仅消除了忙轮询，还能让对象存储异步 I/O 与解码充分重叠。
   - **JVM 喂数路径（存在 `ScanExec` 或 `ShuffleScanExec`）**：由于 JNI 线程约束（JVM 输入源本身可能来自上游另一段原生流），不能直接在 Tokio 工作线程的 `poll_next` 里回调 JVM。因此 Comet 在当前线程用 `get_runtime().block_on(next_batch(...))` 驱动流：先轮询 DataFusion 流，**只有当流返回 `Poll::Pending` 时**才调用 `pull_input_batches` 向 JVM 拉取下一批输入。这种“按需拉取”还有一个隐藏红利：对于 `LIMIT` 或空构建侧的 Hash Join，流可能根本不需要拉取多余的 JVM 批次就提前结束了。

来看 `execute_plan` 的核心代码（`native/core/src/execution/jni_api.rs:1598-1689`）：

```rust
fn execute_plan(
    exec_context: &mut ExecutionContext,
    stage_id: i32,
    partition: i32,
    publish_metrics: &mut PublishMetrics,
) -> CometResult<Option<RecordBatch>> {
    // 首次调用时延迟构建 DataFusion 物理计划并启动分区 0 的执行流
    if exec_context.root_op.is_none() {
        let start = Instant::now();
        let planner = exec_context.planner(partition);
        let (scans, shuffle_scans, root_op) = planner.create_plan(
            &exec_context.spark_plan,
            &mut exec_context.input_sources.clone(),
            exec_context.partition_count,
        )?;
        exec_context.plan_creation_time += start.elapsed();
        exec_context.scans = scans;
        exec_context.shuffle_scans = shuffle_scans;

        let task_ctx = exec_context.session_ctx.task_ctx();
        // 每个 Comet 原生上下文只对应 Spark 的单个分区，因此 DataFusion 侧永远执行 partition 0
        let stream = root_op.native_plan.execute(0, task_ctx)?;

        if exec_context.scans.is_empty() && exec_context.shuffle_scans.is_empty() {
            // 路径 A：无 JVM 输入源，派发到 Tokio 异步任务执行，JVM 线程阻塞等通道
            exec_context.batch_producer = Some(BatchProducer::spawn(&get_runtime(), stream));
        } else {
            // 路径 B：有 JVM 输入源，留在当前线程驱动，便于安全回调 JNI
            exec_context.stream = Some(stream);
        }
        exec_context.root_op = Some(root_op);
    }

    // 路径 A 的消费循环：带 Metrics 上报超时的阻塞等待
    let interval = exec_context.metrics_update_interval;
    let mut wait_until = interval.map(|interval| exec_context.metrics_last_update_time + interval);
    while let Some(producer) = exec_context.batch_producer.as_mut() {
        let next = match wait_until {
            Some(deadline) => producer.next_batch_until(deadline)?,
            None => Poll::Ready(producer.next_batch()?),
        };
        match next {
            Poll::Ready(Some(batch)) => {
                update_metrics_on_interval(exec_context, publish_metrics)?;
                return Ok(Some(batch));
            }
            Poll::Ready(None) => {
                log_plan_metrics(exec_context, stage_id, partition);
                return Ok(None);
            }
            Poll::Pending => {
                // 长耗时算子（如原生 Shuffle 写盘）尚未产出批次时，仍定时刷新 Metrics 和内存采样
                publish_and_sample_memory(exec_context, publish_metrics)?;
                wait_until = interval.map(|interval| Instant::now() + interval);
            }
        }
    }

    // 路径 B 的消费循环：仅当 DataFusion 流 Pending 时才回调 JVM 拉取输入批次
    let mut stream = exec_context.stream.take().unwrap();
    let next = get_runtime().block_on(next_batch(&mut stream, || {
        pull_input_batches(exec_context)?;
        update_metrics_on_interval(exec_context, publish_metrics)
    }));
    exec_context.stream = Some(stream);
    let next = next?;
    update_metrics_on_interval(exec_context, publish_metrics)?;
    if next.is_none() {
        log_plan_metrics(exec_context, stage_id, partition);
    }
    Ok(next)
}
```

---

## 1.6 本章小结

这一章我们打通了 Comet 从 Spark SQL 到 Rust DataFusion 的大动脉：
- **规划期**：`CometSparkSessionExtensions` 在非 AQE 和 AQE 两条路径中统一挂载 `CometRule`，把支持的物理子树序列化为 Protobuf。
- **执行期**：每个 Spark 分区创建一个 `CometExecIterator`，通过 `Native.createPlan` / `executePlan` / `releasePlan` 三个 JNI 接口驱动 Rust 侧的 `ExecutionContext`。
- **调度模型**：`execute_plan` 根据是否存在 JVM 输入源，自动选择「Tokio 异步生产者 + 阻塞接收」或「当前线程按需拉取 JVM 输入」两种驱动模式，兼顾异步 I/O 吞吐与 JNI 线程安全。

那么，在规划期，Comet 究竟是如何遍历整棵 Spark 物理计划树、如何判断一个算子或表达式能不能进原生路径、又如何处理数以百计的 Spark 语义差异和回退场景的？这就是第 2 章要解开的问题。


---

<a id="part-2"></a>

## 第 2 章：Catalyst 物理计划翻译、兼容性分级与智能回退

把一个分布式 SQL 引擎的算子“搬到原生层”，最难的部分往往不是写出最快的 Filter 或 HashJoin，而是**决定什么时候该走原生、什么时候必须回退到 Spark，以及如何在回退发生时不把性能拖得比原生 Spark 更慢**。

现实生产中的 Spark 查询千奇百怪：一条 SQL 里可能同时包含标准聚合、带 ANSI 溢出语义的 `Cast`、冷门的 XML XPath 函数、Java 正则表达式以及用户自定义的 Scala UDF。如果引擎采取「一刀切」策略——要么遇到不支持就整条 SQL 放弃加速，要么硬着头皮用不兼容的实现算错结果——都无法在生产环境落地。

Comet 围绕这一难题设计了一套非常成熟的四层决策体系：
1. **两阶段规则编排**：`CometScanRule` 先替换数据源扫描，`CometExecRule` 再自底向上将算子树翻译成 Protobuf。
2. **三级兼容性分类（`SupportLevel`）**：把所有算子和表达式的兼容状态显式建模为 `Compatible`、`Incompatible`、`Unsupported`。
3. **管线内代码生成兜底（`CodegenDispatchFallback`）**：当某个表达式不兼容或无原生实现时，不必把整个 `Project` 算子踢回 Spark，而是直接在 Comet 列式管线内部调用 Spark 自己的 `doGenCode` 跑完该表达式。
4. **阶段级防抖动回退（`RevertNativeForTransitionHeavyStages`）**：如果某个 Stage 里反复出现「列转行 -> 行转列」的来回倒腾，干脆在后处理阶段把整个 Stage 回退回 Spark 行式执行，避免负优化。

---

## 2.1 源码导读一：`CometRule` 的两阶段串联与 Plan-Only 预演模式

在 `CometRule.scala` 中，Comet 把扫描转换和算子转换严格绑定在同一个入口里：`execRule.apply(scanRule.apply(plan))`。之所以把顺序写死在代码里而非依赖注册顺序，是因为原生算子只认识 `CometScanRule` 产出的扫描标记节点（如 `CometScanExec`、`CometBatchScanExec`）。

更有意思的是，Comet 还内置了 **Plan-Only 覆盖率预演模式（`spark.comet.explain.planOnly.enabled`）**：开启后，Comet 会完整走一遍转换、列行过渡插入与后处理回退规则，并打印出详细的覆盖率报告和每个节点的回退原因，但最终返回未修改的原版 `SparkPlan` 给 Spark 执行。这让用户可以在上线前零风险地评估自家业务 SQL 的原生覆盖率。

来看真实代码（`spark/src/main/scala/org/apache/comet/rules/CometRule.scala:157-179`）：

```scala
case class CometRule(session: SparkSession, queryStagePrep: Boolean = false)
    extends Rule[SparkPlan] {

  private val scanRule = CometScanRule(session)
  private val execRule = CometExecRule(session, queryStagePrep)

  override def apply(plan: SparkPlan): SparkPlan = {
    if (CometRule.planOnlyApplies(conf, plan)) {
      // 仅预演并打印覆盖率与回退原因，原计划保持不动交由 Spark 执行
      reportPlanOnlyCoverage(plan)
      plan
    } else if (CometLocalRule.isLocal(plan)) {
      plan
    } else if (queryStagePrep) {
      convert(plan)
    } else {
      // 对无 Exchange 的纯本地计划尝试走本地执行路径，否则调用 convert
      CometLocalRule(session, plan, convert)
    }
  }

  // 严格保证先扫表转换、再算子转换的先后顺序
  private def convert(plan: SparkPlan): SparkPlan = execRule.apply(scanRule.apply(plan))
}
```

---

## 2.2 源码导读二：`SupportLevel` 三级兼容模型与策略门禁

Comet 的每一个算子序列化器（`CometOperatorSerde`）和表达式序列化器（`CometExpressionSerde`）都必须实现 `getSupportLevel` 方法，返回以下三种状态之一（`spark/src/main/scala/org/apache/comet/serde/SupportLevel.scala:27-55`）：

```scala
sealed trait SupportLevel

// 完全兼容 Spark，或仅在极罕见边界条件下存在文档已记录的微小差异
case class Compatible(notes: Option[String] = None, nativeOptIn: Option[NativeOptIn] = None)
    extends SupportLevel

// Comet 有原生实现，但部分场景计算结果可能与 Spark 不同（如 NaN/负零排序、正则方言差异）
// 默认不允许启用，必须由用户显式开启对应的 allowIncompatible 配置
case class Incompatible(notes: Option[String] = None) extends SupportLevel

// Comet 尚未实现该特性，或当前输入类型/模式组合不支持
case class Unsupported(notes: Option[String] = None) extends SupportLevel

// 标记某表达式当前走了 Spark 兼容路径，但存在更快的原生实现可供用户按配置手动开启
case class NativeOptIn(configKey: String)
```

同时，`SupportLevel` 伴生对象还提供了递归类型检查与严格浮点门禁（`SupportLevel.scala:72-104`）：如果用户开启了 `spark.comet.exec.strictFloatingPoint`（严格浮点模式），哪怕 `FloatType`/`DoubleType` 深埋在多层嵌套的 `Array<Struct<Map<...>>>` 内部，`containsType` 也会将其递归挖出并标记为 `Incompatible`，防止 NaN 或 `-0.0` 的比较语义与 Spark 产生分歧。

| 兼容级别 | 默认行为 | 用户覆盖方式 | 典型例子 |
| :--- | :--- | :--- | :--- |
| `Compatible` | 直接翻译为 Protobuf 走 Rust 原生执行 | 可通过 `spark.comet.expr.<name>.enabled=false` 单独关闭 | 常见算术、整数比较、`HashAggregate` |
| `Incompatible` | 默认不走原生（优先尝试 `CodegenDispatchFallback`，否则回退 Spark 并打标签说明原因） | 开启 `spark.comet.expr.<name>.allowIncompatible=true` 强制启用原生 | `RLike`（Rust regex vs Java Pattern）、特定浮点排序 |
| `Unsupported` | 默认回退（若混入 `CodegenDispatchFallback` 则在管线内跑 JVM codegen） | 无法通过 `allowIncompatible` 强开 | 不支持的数据类型组合（如 `CalendarIntervalType`） |

---

## 2.3 源码导读三：`QueryPlanSerde` 如何翻译表达式与记录回退原因

`QueryPlanSerde`（`spark/src/main/scala/org/apache/comet/serde/QueryPlanSerde.scala`）是整个 JVM 侧最大的翻译中枢，内部维护了按类别分组的表达式映射表（数组、条件、谓词、数学、字符串、时间、JSON、哈希、Decimal 等）。

每次翻译一个 Spark `Expression` 时，入口方法 `exprToProto` 会做三件非常细致的工作（`QueryPlanSerde.scala:937-961`）：
1. **开启独立的回退原因作用域**（`withExpressionFallbackReasonScope`）：避免子表达式失败时打的诊断标签串味到无关节点。
2. **Decimal 精度提升预处理**（`DecimalPrecision.promote(expr)`）：Spark 对 `Decimal` 运算有一套复杂的中间精度推导规则，Comet 在序列化前先规范化精度，并在转换失败时通过 `liftFallbackReasons` 把挂在拷贝节点上的失败原因“提回”原始树节点，确保 `EXPLAIN` 诊断信息绝不丢失。
3. **分派给 `exprToProtoInternal` 执行分级判定与序列化**。

我们来看 `exprToProtoInternal` 中最核心的分发逻辑（`spark/src/main/scala/org/apache/comet/serde/QueryPlanSerde.scala:1045-1104`）：

```scala
    def convert[T <: Expression](expr: T, handler: CometExpressionSerde[T]): Option[Expr] = {
      val exprConfName = handler.getExprConfigName(expr)
      // 1. 先检查该表达式是否被用户通过配置显式禁用
      if (!CometConf.isExprEnabled(exprConfName)) {
        withFallbackReason(
          expr,
          "Expression support is disabled. Set " +
            s"${CometConf.getExprEnabledConfigKey(exprConfName)}=true to enable it.")
        return None
      }
      // 2. 根据 SupportLevel 决定走原生、走管线内 Codegen 兜底，还是回退 Spark
      handler.getSupportLevel(expr) match {
        case Unsupported(notes) =>
          // 若 handler 混入了 CodegenDispatchFallback，则把该表达式路由到管线内的 JVM codegen
          dispatchIfFallback(handler, expr, inputs, binding)
            .map { case (_, proto) => proto }
            .orElse {
              withFallbackReason(expr, notes.getOrElse(""))
              None
            }
        case Incompatible(notes) =>
          val exprAllowIncompat = CometConf.isExprAllowIncompat(exprConfName)
          if (exprAllowIncompat) {
            // 用户显式允许不兼容：直接生成原生 Protobuf
            handler.convert(expr, inputs, binding)
          } else {
            // 未允许不兼容：先尝试管线内 JVM codegen 兜底，同时附带 [COMET-INFO] 提示可手动开启原生
            val dispatched = dispatchIfFallback(handler, expr, inputs, binding).map {
              case (h, proto) =>
                val key = h.nativeOptInConfigKeyOverride
                  .getOrElse(CometConf.getExprAllowIncompatConfigKey(exprConfName))
                withInfo(expr, NativeOptIn.message(exprConfName, key))
                proto
            }
            dispatched.orElse {
              val optionalNotes = notes.map(str => s" ($str)").getOrElse("")
              withFallbackReason(
                expr,
                s"$expr is not fully compatible with Spark$optionalNotes. To enable it anyway, " +
                  s"set ${CometConf.getExprAllowIncompatConfigKey(exprConfName)}=true. " +
                  s"${CometConf.COMPAT_GUIDE}.")
              None
            }
          }
        case Compatible(notes, nativeOptIn) =>
          // ... 正常调用 handler.convert(expr, inputs, binding)
```

这段逻辑揭示了 Comet 相比传统加速器的一个杀手级进化：**`CodegenDispatchFallback`**（定义见 `CometExpressionSerde.scala:110-120`）。在没有它之前，只要一个包含 20 列投影的 `Project` 里有 1 个表达式被判为 `Incompatible` 或 `Unsupported`，整个 `Project` 算子就必须回退到 Spark JVM，迫使前后都插入昂贵的列转行（C2R）与行转列（R2C）。而有了 `CodegenDispatchFallback`，那 19 个兼容列依然留在 Rust 原生层，唯独这 1 个表达式在 Arrow 批次上通过 Spark 自己的 `doGenCode` 算完再无缝汇回原生管线，既保住了 100% Spark 语义一致，又避免了整段算子雪崩式回退。

---

## 2.4 源码导读四：算子翻译与「过渡频繁 Stage」的整段回退

表达式搞定后，算子层面由 `CometOperatorSerde`（`spark/src/main/scala/org/apache/comet/serde/CometOperatorSerde.scala:31-77`）定义统一契约：
- `enabledConfig`：控制该算子原生开关的配置项。
- `requiresNativeChildren`：声明该算子是否强制要求所有子节点都是 `CometNativeExec`（例如原生写盘算子需要直接消费 Arrow 输入）。
- `convert(op, builder, childOp*)`：把 Spark 算子填充到 Protobuf `Operator.Builder` 中，失败返回 `None` 并记录回退原因。
- `createExec(nativeOp, op)`：将生成的 Protobuf 包装成对应的 `CometNativeExec` 物理节点。

而在 `CometExecRule.transform`（`spark/src/main/scala/org/apache/comet/rules/CometExecRule.scala:450-560`）中，Comet 自底向上遍历整棵物理计划树，逐个匹配 `CometScanExec`、`CometBatchScanExec`、`InMemoryTableScanExec`、`FilterExec`、`ProjectExec`、`HashAggregateExec`、`ShuffledHashJoinExec` 等节点，尝试调用 `convertToComet`。若某个节点转换失败，则保留原 Spark 算子，由后续 Spark 的 `ApplyColumnarRulesAndInsertTransitions` 在 Comet 节点与 Spark 节点交界处自动插入 `CometColumnarToRowExec`（C2R）或 `CometSparkToColumnarExec`（R2C）。

但是，如果一个 Stage 里算子支持情况“斑驳陆离”——例如 `NativeScan -> C2R -> SparkOp1 -> R2C -> CometOp2 -> C2R -> SparkOp3`——那么反复在 Arrow 列式与 Spark `UnsafeRow` 行式之间转换的 CPU 开销，可能会彻底吃掉原生执行带来的收益。

为此，Comet 在 `postColumnarTransitions` 中安排了守门员 **`RevertNativeForTransitionHeavyStages`**（`spark/src/main/scala/org/apache/comet/rules/RevertNativeForTransitionHeavyStages.scala:45-141`）：

```scala
case class RevertNativeForTransitionHeavyStages(session: SparkSession, wholePlan: Boolean = false)
    extends Rule[SparkPlan]
    with Logging {

  private def enabled = CometConf.COMET_EXEC_TRANSITION_REVERT_ENABLED.get()
  private def maxTransitions = CometConf.COMET_EXEC_TRANSITION_REVERT_MAX_TRANSITIONS.get()

  override def apply(plan: SparkPlan): SparkPlan = {
    if (!enabled) return plan

    if (session.sessionState.conf.adaptiveExecutionEnabled && !wholePlan) {
      applyForAQE(plan)
    } else {
      applyForNonAQE(plan)
    }
  }

  private def applyForAQE(plan: SparkPlan): SparkPlan = {
    plan match {
      case _: BroadcastExchangeLike => plan
      case exchange: ShuffleExchangeLike =>
        // 按 Shuffle Stage 粒度统计 C2R 次数，超阈值则将该 Stage 整体回退回 Spark 行式执行
        revertShuffleStageIfNeeded(exchange).getOrElse(plan)
      case _ =>
        // 结果 Stage 同理，且会保留下游消费者期望的输出格式（行式或列式缓存）
        revertResultStageIfNeeded(plan).getOrElse(plan)
    }
  }
```

紧随其后的 `EliminateRedundantTransitions` 则会清理连续多余的 `R2C -> C2R` 或 `C2R -> R2C` 桥接节点。这一退一清，保证了 Comet 在最坏情况下也不会因为“半原生半回退”而出现严重的性能倒挂。

---

## 2.5 本章小结

Comet 的计划翻译与回退并不是简单的“白名单匹配”，而是一套兼顾**正确性、可观测性与端到端收益**的工程系统：
- **正确性优先**：通过 `SupportLevel` 三级模型、`DecimalPrecision.promote` 与 `strictFloatingPointReason`，宁可回退也不静默算错。
- **精细化留存**：利用 `CodegenDispatchFallback` 把不兼容表达式控制在最小粒度，保住整条列式管线不断裂。
- **全局收益止损**：借助 `RevertNativeForTransitionHeavyStages` 以 Stage 为单位监控列行转换次数，超标则果断回退。
- **极佳可观测性**：所有失败原因都会精准回挂到原始 Catalyst 节点，配合 `planOnly` 模式可在上线前一目了然。

当物理计划成功进入原生管线后，JVM 与 Rust 之间如何以接近零拷贝的代价传递海量列式数据？两个世界又如何共享有限的堆外内存而不触发 OOM Killer？下一章我们将深入 Arrow FFI 与统一内存池的底层实现。


---

<a id="part-3"></a>

## 第 3 章：Arrow FFI 零拷贝交换与统一堆外内存管理

在 JVM 与 Rust 混合架构的数据库引擎中，有两座绕不开的大山：
1. **数据怎么过边界？** 如果每产出 8192 行数据，都要在 Rust 侧序列化成字节数组、通过 JNI `GetByteArrayElements` 拷贝进 JVM 堆、再反序列化成 Java 对象，那原生向量化省下来的 CPU 很快就会被序列化和 GC 吃光。
2. **内存怎么统一记账？** Spark Executor 运行在容器（YARN / Kubernetes）里，总内存有严格上限。如果 Spark 的 `TaskMemoryManager` 以为堆外内存还很宽裕，而 Rust DataFusion 的 Hash Join 和 Sort 已经在堆外悄悄占满了几十 GB，容器瞬间就会被操作系统 OOM Killer 强杀。

Comet 用两项核心机制彻底解决了这两个问题：**基于 Apache Arrow C Data Interface 的零拷贝跨 JNI 数据交换**，以及**将 DataFusion `MemoryPool` 深度挂载到 Spark `TaskMemoryManager` 的统一堆外内存池（含 `Overcommit` 债务偿还与公平配额算法）**。

---

## 3.1 跨 JNI 零拷贝：Arrow C Data Interface 协议

Apache Arrow 规定了一套完全语言无关的列式内存布局（定长数值数组、偏移数组 + 字节数组、空值位图）。只要生产方（Rust `arrow-rs`）和消费方（Java `arrow-java`）处于同一个进程的地址空间内，它们根本不需要拷贝数据缓冲区，只需要交换两个极小的 C 结构体指针：
- **`FFI_ArrowSchema`**（C 端对应 `struct ArrowSchema`）：描述列的数据类型、格式字符串、可空标志、子字段与扩展元数据。
- **`FFI_ArrowArray`**（C 端对应 `struct ArrowArray`）：描述行数、空值数、偏移量、指向底层连续内存缓冲区的指针数组 `buffers`，以及一个至关重要的函数指针 **`release` 回调**。

当 Rust 把一个 `RecordBatch` 交给 JVM 时，整个过程只有**指针交接，没有数据拷贝**：
1. JVM 侧的 `NativeUtil` 在堆外预先分配好 N 对空壳 `ArrowArray` / `ArrowSchema` 结构体，把它们的内存地址（两个 `Long[]` 数组）通过 JNI 传给 `Native.executePlan`。
2. Rust 侧算出一个 `RecordBatch` 后，直接把每列底层 `Buffer` 的指针和生命周期释放函数填入这些地址对应的 `FFI_ArrowArray` / `FFI_ArrowSchema` 中。
3. JVM 拿到返回的行数后，用 `ArrowImporter.importVector` 把这些堆外指针直接包装成 `CometVector` 和 Spark `ColumnarBatch`。
4. 当 JVM 消费完这一批并调用 `batch.close()` 时，`arrow-java` 会自动触发 C 结构体里的 `release` 函数指针，安全地减掉 Rust `Arc<Buffer>` 的引用计数并归还内存。

---

## 3.2 源码导读一：从 Rust `export_batch` 到 JVM `NativeUtil`

先看 JVM 侧 `NativeUtil.getNextBatch` 如何分配结构体、发起 JNI 调用并在异常或 EOF 时严防内存泄漏（`spark/src/main/scala/org/apache/comet/vector/NativeUtil.scala:190-217`）：

```scala
  def getNextBatch(
      numOutputCols: Int,
      func: (Array[Long], Array[Long]) => Long): Option[ColumnarBatch] = {
    // 1. 为每个输出列在堆外分配一对空壳 ArrowArray / ArrowSchema 结构体
    val (arrays, schemas) = allocateArrowStructs(numOutputCols)

    val result =
      try {
        val arrayAddrs = arrays.map(_.memoryAddress())
        val schemaAddrs = schemas.map(_.memoryAddress())
        // 2. 把结构体内存地址传给 JNI executePlan，由 Rust 原地填入缓冲区指针
        func(arrayAddrs, schemaAddrs)
      } catch {
        case failure: Throwable =>
          // 关键：Rust 可能已填充了前几列才报错，必须调用 release() 触发 C 回调释放 native buffer
          releaseArrowStructs(arrays, schemas, failure)
          throw failure
      }

    result match {
      case -1 =>
        // EOF：没有数据导入，释放刚分配的空壳结构体
        releaseArrowStructs(arrays, schemas)
        None
      case numRows =>
        // 3. 零拷贝导入为 CometVector 并组装成 Spark ColumnarBatch
        val cometVectors = importVector(arrays, schemas)
        Some(new ColumnarBatch(cometVectors.toArray, numRows.toInt))
    }
  }
```

再看 Rust 侧的对应实现。`export_batch`（`native/core/src/execution/jni_api.rs:1240-1285`）遍历 `RecordBatch` 的每一列，调用 `move_to_spark` 将其写入目标地址；而 `move_to_spark`（`native/core/src/execution/utils.rs:32-74`）里藏着两个极其容易踩坑的跨语言实战细节：

```rust
impl SparkArrowConvert for ArrayData {
    /// 将 Rust ArrayData 零拷贝移交至 Arrow C Data Interface 指针
    fn move_to_spark(&self, field: &Field, array: i64, schema: i64) -> Result<(), ExecutionError> {
        let array_ptr = array as *mut FFI_ArrowArray;
        let schema_ptr = schema as *mut FFI_ArrowSchema;

        let array_align = std::mem::align_of::<FFI_ArrowArray>();
        let schema_align = std::mem::align_of::<FFI_ArrowSchema>();
        // 细节 1：Arrow Java 在导入时会忽略 ArrowArray.offset，
        // 因此对于切片过的数组（尤其是嵌套 Struct 里的 Boolean 子列），必须先把各级 offset 归零！
        let data = zero_offsets(self)?;
        let ffi_array = FFI_ArrowArray::new(&data);
        // 细节 2：保留匿名 schema 形态（顶层列名与可空性由 Spark 持有），但透传字段扩展元数据
        let ffi_schema =
            FFI_ArrowSchema::try_from(self.data_type())?.with_metadata(field.metadata())?;

        // 根据指针是否自然对齐，选择 write 或 write_unaligned 安全写入
        if array_ptr.align_offset(array_align) != 0 || schema_ptr.align_offset(schema_align) != 0 {
            unsafe {
                std::ptr::write_unaligned(array_ptr, ffi_array);
                std::ptr::write_unaligned(schema_ptr, ffi_schema);
            }
        } else {
            unsafe {
                std::ptr::write(array_ptr, ffi_array);
                std::ptr::write(schema_ptr, ffi_schema);
            }
        }

        Ok(())
    }
}
```

反方向（JVM -> Rust）同样基于 Arrow C Data Interface：在 `NativeUtil.exportBatch`（`NativeUtil.scala:122-178`）中，Comet 通过 `Data.exportVector` 把 JVM 的 `CometVector`（或把 Spark 的 `ConstantColumnVector` 物化为 Arrow 向量后）导出到 Rust 传入的地址；此外对于流式输入，Comet 还直接利用 `org.apache.arrow.c.ArrowArrayStream` 让 Rust 通过 `from_raw` 按需拉取批次，连数组地址的往返拷贝都省掉了。

---

## 3.3 统一堆外内存管理：Spark 与 DataFusion 的双向耦合

数据零拷贝解决了 CPU 与拷贝开销，但内存治理才是生产稳定性的生命线。

Spark 使用 `TaskMemoryManager` 在 Executor 的所有并发 Task 之间动态切分统一执行内存（`spark.memory.offHeap.size`）。而 DataFusion 也有自己的内存抽象 `trait MemoryPool`（包含 `grow`、`try_grow`、`shrink`、`reserved` 四个核心方法）：当某个原生算子（如 `HashAggregate`、`ExternalSorter`、`ShuffleWriterExec`）要申请大块内存时，会先调用 `try_grow`；如果返回 `Err(ResourcesExhausted)`，可溢写算子就会主动把当前内存中的数据 Spill 到本地磁盘，释放空间后再继续运行。

Comet 的桥梁非常清晰：**在 Rust 侧实现 DataFusion 的 `MemoryPool`，每次 `try_grow` / `grow` / `shrink` 都通过 JNI 委托给 JVM 侧的 `CometTaskMemoryManager`，由它向 Spark 真正的 `TaskMemoryManager` 申请或归还堆外执行内存**。

整个内存池的装配栈位于 `native/core/src/execution/memory_pools/mod.rs:75-118`：

```rust
    match pool_type {
        MemoryPoolType::GreedyUnified => {
            // 同一 Task 内的多个原生计划共享同一个内存池实例
            acquire_task_shared_pool(task_attempt_id, running_tasks, || {
                Arc::new(SpillReplayPool::new(
                    task_attempt_id,
                    tracked(CometUnifiedMemoryPool::with_spark(spark())),
                ))
            })
        }
        MemoryPoolType::FairUnified => {
            acquire_task_shared_pool(task_attempt_id, running_tasks, || {
                Arc::new(SpillReplayPool::new(
                    task_attempt_id,
                    tracked(CometFairMemoryPool::with_spark(
                        spark(),
                        pool_size,
                        off_heap_size,
                        running_tasks.clone(),
                    )),
                ))
            })
        }
        MemoryPoolType::Unbounded => Arc::new(UnboundedMemoryPool::default()),
    }
```

可以看到，一个生产级池子外面套了三层装饰器：`TrackConsumersPool`（记录占用 Top 10 消费者，报错时能精准打印“谁吃光了内存”）、`SpillReplayPool`、以及 `task_shared`（保证同一 Task 下的多个子计划共享配额且通过 RAII 自动注销）。

---

## 3.4 源码导读二：JVM 侧 `CometTaskMemoryManager` 与单向 Spill 限制

来看 JVM 侧的适配器 `CometTaskMemoryManager.java`（`spark/src/main/java/org/apache/spark/CometTaskMemoryManager.java:75-160`）：

```java
  // 由 Rust 通过 JNI 回调：向 Spark 申请 size 字节堆外执行内存，返回实际批准的字节数
  public long acquireMemory(long size) {
    long acquired = acquireFromSpark(size);
    long newUsed = used.addAndGet(acquired);
    // 注意：部分批准（acquired < size）是常态而非异常。
    // Rust 侧的内存池拿到部分批准后，要么归还并拒绝 try_grow（触发原生算子溢写），
    // 要么把差额记为 overcommit 债务。
    return acquired;
  }

  public void releaseMemory(long size) {
    // 先归还 Spark 再扣减本地计数器，防止归还抛异常导致账目偏小
    internal.releaseExecutionMemory(size, nativeMemoryConsumer);
    used.addAndGet(-size);
  }

  // 一个空壳 MemoryConsumer：由于 Rust 侧与 Spark 回调 API 不同，
  // Spark 无法在别的 JVM 算子缺内存时反向触发 Rust 算子溢写，因此 spill() 返回 0。
  private class NativeMemoryConsumer extends MemoryConsumer {
    protected NativeMemoryConsumer() {
      super(CometTaskMemoryManager.this.internal, 0, MemoryMode.OFF_HEAP);
    }

    @Override
    public long spill(long size, MemoryConsumer trigger) throws IOException {
      return 0; // 当前不支持由 Spark JVM 侧反向驱动原生算子溢写
    }

    @Override
    public long getUsed() {
      return CometTaskMemoryManager.this.used.get();
    }
  }
```

请注意上面注释揭示的一个极其关键的架构事实：**内存溢写的触发目前是单向的**。当 Rust 算子申请内存失败时，DataFusion 算子会自己 Spill；但当 JVM 侧算子向 Spark 申请内存时，Spark 回调 `NativeMemoryConsumer.spill()` 只会得到 `0`。这也直接催生了下面我们要看的两个核心设计：`SparkMemory` 的 `Overcommit` 账本和 `CometFairMemoryPool` 的公平配额算法。

---

## 3.5 源码导读三：`SparkMemory` 的 Overcommit 债务与两种内存池对比

在 DataFusion 的契约里，`MemoryPool::grow` **永远不允许失败**（因为它是为已经分配好的内存补记账，比如把刚从磁盘读回来的 Spill 批次记入账本）。但如果此时 Spark 的 `acquireMemory(size)` 只批了一半怎么办？

Comet 在 `native/core/src/execution/memory_pools/spark_memory.rs:77-134` 设计了非常严谨的 **Overcommit（超额记账）不变量**：
- 每次 `grow` 遇到 Spark 少批了 `shortfall` 字节，就原样记入原子变量 `overcommit`，不抛错。
- 后续每次 `shrink`（释放内存）时，**优先偿还 `overcommit` 债务**，只有债务清零后多余的部分才归还给 Spark，从而绝不会出现“还给 Spark 的比借出来的还多”的账目错乱。
- 后续任何算子调用 `try_grow(size)` 时，`try_acquire` 会向 Spark 请求 `size + debt`。只有 Spark 连本带债全部批准，请求才成功；否则把 Spark 部分批准的字节立即退回，返回 `Refusal`，迫使可溢写算子主动 Spill 腾出空间！

```rust
    /// 申请 size 字节外加所有未还清的 overcommit 债务；要么全批，要么全退并拒绝
    pub(super) fn try_acquire(&self, size: usize) -> CometResult<Result<(), Refusal>> {
        let debt = self.overcommit.load(Relaxed);
        let request = size.saturating_add(debt);
        let granted = granted(request, self.ask_spark(request)?);
        if granted < request {
            // 部分批准无法覆盖需求与欠账：把刚拿到的退回给 Spark，返回 Refusal 触发算子溢写
            if granted > 0 {
                self.manager.release(granted)?;
            }
            return Ok(Err(Refusal {
                overcommit: debt,
                granted,
            }));
        }
        if debt > 0 {
            // 并发 release 可能已替我们还了一部分债，若多借了就把差额退还 Spark
            let owed = self.repay(debt);
            if owed < debt {
                self.manager.release(debt - owed)?;
            }
        }
        Ok(Ok(()))
    }
```

在 `SparkMemory` 之上，Comet 提供了两种生产级内存池，区别如下：

| 内存池类型 | 核心实现文件 | 分配策略 | 适用场景与特点 |
| :--- | :--- | :--- | :--- |
| `GreedyUnified` | `unified_pool.rs` | 先到先得，直接向 Spark 请求，批满就给、不够就拒 | 实现简单、无锁（仅原子计数），但在一个 Task 内同时有不可溢写算子（如 HashJoin 构建侧）与可溢写算子（如 Sort）竞争时，前者可能被后者抢光配额而 OOM |
| `FairUnified` | `fair_pool.rs` | 为每个活跃可溢写消费者动态计算公平上限：`task_share = min(off_heap_size / running_tasks, pool_size)`，单消费者上限 `limit = (task_share - unspillable) / num_spill` | 避免可溢写算子饿死不可溢写算子；通过 `ConsumerUsage::active()` 的低水位机制，排除“已注册但尚未真正开始干活”的上游阻塞算子，大幅提高内存利用率 |

---

## 3.6 本章小结

本章揭示了 Comet 跨语言运行时的两根定海神针：
- **Arrow C Data Interface**：通过原地写入 `FFI_ArrowArray` / `FFI_ArrowSchema` 指针和 `release` 回调实现零拷贝，同时靠 `zero_offsets` 抹平了 `arrow-rs` 与 `arrow-java` 在切片偏移语义上的隐蔽差异。
- **统一堆外内存治理**：以 `CometTaskMemoryManager` 接入 Spark 堆外池，以 `SparkMemory` 的 `overcommit` 机制弥合 DataFusion `grow` 不可失败与 Spark 部分批准的语义鸿沟，再以 `CometFairMemoryPool` 弥补 Spark 无法反向触发原生 Spill 的短板。

数据能零拷贝流转、内存也能管住后，真正决定查询快不快、算得对不对的，就是最底层的扫描器与数百个 Spark 表达式。下一章我们深入原生 Parquet 扫描与 `native/spark-expr/`。


---

<a id="part-4"></a>

## 第 4 章：原生 Parquet 扫描与 Spark SQL 语义对齐

在典型的数仓分析查询（如 TPC-DS / TPC-H）中，扫描 Parquet 文件往往占去 30% 到 50% 的端到端耗时，而紧随其后的过滤、投影和聚合表达式则是决定“结果是不是和 Spark 一模一样”的试金石。

如果只是简单把 DataFusion 自带的 `ParquetSource` 和内置标量函数拿来直接跑 Spark SQL，很快就会撞上一连串看似微小、实则致命的坑：比如 Spark 的分桶和动态分区裁剪怎么对接？Spark 历史遗留的 Julian/Gregorian 日历日期基准（Datetime Rebase）怎么处理？为什么 DataFusion 默认的 `Cast`、整数溢出、Decimal 精度、正则表达式 `RLike` 和浮点 `NaN`/`-0.0` 处理都和 Spark 不一致？

这一章我们拆解 Comet 在 **原生 Parquet 扫描（`CometNativeScanExec` + `parquet_exec.rs`）** 与 **Spark 兼容表达式库（`native/spark-expr/`）** 上做的大量精细工程工作。

---

## 4.1 原生 Parquet 扫描：Split-Mode 序列化与行组/页索引优化

早期的 Comet 扫描方案是在 JVM 侧通过 Spark 的 `FileFormat` 读出数据再转交给原生层，但这样做不仅绕了一圈 JVM，还无法发挥 DataFusion 异步对象存储 I/O 的全部威力。如今 Comet 的 V1 Parquet 主路径是 **`CometNativeScanExec`**（`spark/src/main/scala/org/apache/spark/sql/comet/CometNativeScanExec.scala`），它的职责划分非常讲究：
- **Driver 侧文件规划仍交给 Spark**：分区裁剪（Partition Pruning）、分桶（Bucketing）、动态分区裁剪（DPP）依然复用 Spark 成熟的逻辑，产出每个分区的 `FilePartition`。
- **Split-Mode（拆分模式）序列化**：面对拥有数万个分区文件的大表，如果把所有文件列表都塞进一份全局 Protobuf 计划再广播给所有 Executor，Driver 内存瞬间就会爆掉。因此 Comet 在规划期只把**公共元数据**（Schema、投影列、下推过滤谓词）序列化一次；而**每个分区独有的文件列表**则延迟到 Task 执行期才按需序列化并注入（`CometNativeScanExec.scala:53-56`）。
- **Executor 侧纯 Rust 异步扫描**：落到 Rust 侧后，由 `native/core/src/parquet/parquet_exec.rs` 中的 `init_datasource_exec` 构造 DataFusion 的 `DataSourceExec` + `ParquetSource`，直接通过 `object_store`（支持本地文件系统、S3、GCS、Azure、HDFS）读取 Parquet 文件。

在 `parquet_exec.rs` 中，有三个极具含金量的生产级优化细节值得细看（`native/core/src/parquet/parquet_exec.rs:125-260`）：

```rust
    // 细节 1：带过滤条件的扫描关闭 checked_timestamp_overflow
    // Spark 可能通过统计信息、字典或行级过滤提前丢弃某些行，不会触发时间戳溢出报错；
    // Comet 无法 100% 镜像所有裁剪路径，因此在存在 data_filters 时保留安全转换，
    // 仅在无过滤条件（必然读取全部值）时开启严格溢出检查。
    spark_parquet_options.checked_timestamp_overflow = data_filters.is_none();
    spark_parquet_options.rebase_from_file_metadata = rebase_from_file_metadata;
    spark_parquet_options.datetime_rebase_mode_in_read = datetime_rebase_mode_in_read.to_string();
    spark_parquet_options.int96_rebase_mode_in_read = int96_rebase_mode_in_read.to_string();

    // ... 构建 TableSchema 与 ParquetSource（默认预取 512 KiB Footer/PageIndex 元数据）
    let mut parquet_source = ParquetSource::new(table_schema)
        .with_table_parquet_options(table_parquet_options)
        .with_metadata_size_hint(METADATA_SIZE_HINT);

    // 细节 2：通过 EagerPageIndexReaderFactory 提前加载并缓存 Page Index
    // DataFusion 默认在首次读 Footer 时跳过 Page Index，等行组裁剪完再补读，
    // 但补读会绕过 FileMetadataCache，导致诸如 `IS NOT NULL` 这类无法仅靠行组统计信息
    // 完全判定的谓词在每次打开文件时重复拉取未缓存的 Page Index（comet#3978）。
    // Comet 强制在首次取 Footer 时一并拉取并缓存 Page Index。

    // 细节 3：跨文件元数据预取（prefetch_next_file_metadata）
    // 在读取当前文件的同时，异步预取下一个文件的 Footer 与 Page Index，隐藏对象存储 RTT 延迟
    let prefetch_files = match file_groups.as_slice() {
        [files]
            if !encryption_enabled
                && session_config
                    .get_extension::<CometParquetScanOptions>()
                    .is_some_and(|options| options.prefetch_next_file_metadata) =>
        {
            Some(files.as_slice())
        }
        _ => None,
    };
```

此外，Comet 还通过 `SparkPhysicalExprAdapterFactory`（`native/core/src/parquet/schema_adapter.rs`）接管了 Parquet 文件 Schema 到 Spark 目标 Schema 的适配——包括大小写不敏感列名折叠（`fold_schema_names`）、按 Parquet Field ID 映射（支持 Iceberg 列重命名）、缺失列补默认值、以及类型提升（Type Promotion）和历史日期 Rebase。

---

## 4.2 为什么必须单建 `native/spark-expr/`？

Apache DataFusion 本身已经内置了非常丰富的 SQL 表达式与函数（且 DataFusion 上游也逐步新增了 `datafusion-spark` crate，Comet 已经直接复用了其中的 `SparkDateAdd`、`SparkSha2`、`SparkSubstring` 等数十个函数）。但即便如此，`native/spark-expr/` 依然是一个体量庞大的独立 crate，涵盖类型转换、溢出算术、Decimal、日期时间、集合、哈希、聚合与正则等十余个模块。

原因很简单：**SQL 方言之间的魔鬼全在边界条件里**。下表总结了 Spark SQL 与标准 DataFusion / Arrow 之间最典型的五类语义差异：

| 语义领域 | 原生 DataFusion / Arrow 默认行为 | Spark SQL 要求的行为 | Comet 在 `native/spark-expr/` 的应对方案 |
| :--- | :--- | :--- | :--- |
| 类型转换（`Cast`） | 失败时统一报错或按 Arrow 规则转 NULL，字符串解析严格 | 区分 `LEGACY`、`ANSI`、`TRY` 三种 `EvalMode`；允许首尾空白、特定布尔字面量、非规范小数格式与 UTF-8 有损解码 | 自研 `Cast` 算子与分类型子模块（`conversion_funcs/{cast,numeric,string,temporal,boolean}.rs`） |
| 整数/浮点溢出算术 | Arrow 算术核溢出时要么静默回绕，要么只报通用溢出错误（不含具体出错行的值） | ANSI 模式下必须抛出带具体出错操作数（如 `120 + 10`）和建议函数（如 `try_add`）的精准 `SparkArithmeticException` | 先跑 Arrow 快速向量化核；仅在出错时慢路径扫描定位首个溢出非空行（`checked_arithmetic.rs`） |
| Decimal 运算与聚合 | 固定 128-bit 运算容易在中间乘法/除法阶段溢出 | 需支持宽精度中间计算、`DECIMAL_OPERATIONS_ALLOW_PREC_LOSS` 截断/四舍五入与精确的 `SumDecimal`/`AvgDecimal` 溢出检测 | `wide_decimal_binary_expr.rs`、`sum_decimal.rs`、`avg_decimal.rs` |
| 浮点 `NaN` 与 `-0.0` | IEEE 754 中 `NaN != NaN` 且 `-0.0 == 0.0`（但哈希位模式不同） | 在 Join Key、Group By 和排序中，Spark 将所有 `NaN` 视为相等且大于正无穷，并将 `-0.0` 归一化为 `+0.0` | `float_semantics/{normalize,compare,kernels}.rs` 中的 `NormalizeNaNAndZero` |
| 正则表达式（`RLike`） | 底层使用 Rust `regex` crate（线性时间 NFA/DFA，不支持回溯） | 使用 Java `java.util.regex.Pattern`（支持反向引用、环视、特定空白字符类） | `predicate_funcs/rlike.rs` 预编译 `Regex`，并在 Scala 侧按模式复杂度标记 `Incompatible` 或路由回退 |

---

## 4.3 源码导读一：`Cast` 的三种求值模式与无错快路径

在 `native/spark-expr/src/conversion_funcs/cast.rs` 中，Comet 没有盲目重写所有转换，而是先按源类型和目标类型判断能否直接复用 `arrow::compute::cast_with_options`（例如 `is_df_cast_from_int_spark_compatible`），只要存在任何边界差异就切换到 Spark 专用实现。同时，`Cast` 还提供了 `is_infallible` 与 `cannot_fail` 静态分析方法（`native/spark-expr/src/conversion_funcs/cast.rs:128-160`），让上层短路求值或过滤下推能安全决定是否提前执行转换：

```rust
    /// 判断该 Cast 在任意 EvalMode 下是否绝对不会失败且开销极低：
    /// 包括转自身类型、从 NULL 转换、或向更宽的数值类型无损拓宽（如 Int32 -> Int64/Float64）。
    pub(crate) fn is_infallible(&self, input_schema: &Schema) -> bool {
        use DataType::*;
        let Ok(from) = self.child.data_type(input_schema) else {
            return false;
        };
        !matches!(self.data_type, Dictionary(_, _))
            && (from == self.data_type
                || from == Null
                || matches!(
                    (&from, &self.data_type),
                    (Int8, Int16 | Int32 | Int64 | Float32 | Float64)
                        | (Int16, Int32 | Int64 | Float32 | Float64)
                        | (Int32, Int64 | Float32 | Float64)
                        | (Int64, Float32 | Float64)
                        | (Float32, Float64)
                ))
    }

    /// 除 is_infallible 外，LEGACY 或 TRY 模式下字符串转整数解析失败只会返回 NULL，也不会抛错
    pub(crate) fn cannot_fail(&self, input_schema: &Schema) -> bool {
        use DataType::*;
        self.is_infallible(input_schema)
            || (self
                .child
                .data_type(input_schema)
                .is_ok_and(|from| matches!(from, Utf8 | LargeUtf8))
                && matches!(self.data_type, Int8 | Int16 | Int32 | Int64)
                && self.cast_options.eval_mode != EvalMode::Ansi)
    }
```

---

## 4.4 源码导读二：溢出算术的「快路径 + 慢路径精准报错」

在 ANSI 模式下，Spark 要求溢出报错信息里必须包含具体是哪两个数算溢出了，以便用户排障。但如果在正常无溢出的热循环里逐行保存上下文、拼装字符串，性能会大打折扣。

Comet 在 `native/spark-expr/src/math_funcs/checked_arithmetic.rs:55-95` 采用了经典的**快慢路径分离**技巧：热路径直接调用 Arrow 的向量化 checked 算术核，零额外开销；只有当 Arrow 报告本批发生溢出时，才进入 `binary_overflow_error` 逐行定位第一个非空溢出对，构造与 Spark 错误码、字段完全一致的 `SparkError::BinaryArithmeticOverflow`（最终由 JVM 侧 `SparkErrorConverter` 还原成 Spark 原生异常）：

```rust
/// Arrow 的溢出错误不携带具体出错行号。
/// 仅在快速向量化核报告溢出后，才回扫定位第一个非空溢出对，以还原 Spark 精准错误信息。
/// 保留标量广播与数组偏移，绝不检查 NULL 掩码底下的脏数据。
fn binary_overflow_error<T: ArrowPrimitiveType>(
    left: &dyn Datum,
    right: &dyn Datum,
    op: MathOp,
) -> Option<SparkError>
where
    T::Native: std::fmt::Display,
{
    let (left, left_scalar) = left.get();
    let (right, right_scalar) = right.get();
    let left = left.as_primitive::<T>();
    let right = right.as_primitive::<T>();
    let len = if left_scalar { right.len() } else { left.len() };
    for row in 0..len {
        let l = if left_scalar { 0 } else { row };
        let r = if right_scalar { 0 } else { row };
        if left.is_null(l) || right.is_null(r) {
            continue;
        }
        let l = left.value(l);
        let r = right.value(r);
        let (result, symbol) = match op {
            MathOp::Add => (l.add_checked(r), "+"),
            MathOp::Sub => (l.sub_checked(r), "-"),
            MathOp::Mul => (l.mul_checked(r), "*"),
            MathOp::Div => return None,
        };
        if result.is_err() {
            return Some(SparkError::BinaryArithmeticOverflow {
                value1: l.to_string(),
                symbol: symbol.to_string(),
                value2: r.to_string(),
                function_name: op.function_name().to_string(),
            });
        }
    }
    None
}
```

---

## 4.5 源码导读三：`RLike` 预编译与方言边界的诚实取舍

正则表达式最能体现跨语言语义对齐的现实成本。在 `native/spark-expr/src/predicate_funcs/rlike.rs:39-85` 中，`RLike` 在物理计划构建期就用 Rust `regex::Regex::new` 将常量模式预编译好，避免了直接调用 Arrow `regexp_is_match_scalar` 导致**每个批次重复编译正则**的严重性能退化：

```rust
#[derive(Debug)]
pub struct RLike {
    child: Arc<dyn PhysicalExpr>,
    // 仅支持常量模式
    pattern_str: String,
    // 在计划期预编译一次，跨所有 RecordBatch 复用
    pattern: Regex,
}

impl RLike {
    fn is_match<'a, S>(&self, inputs: &'a S) -> BooleanArray
    where
        &'a S: StringArrayType<'a>,
    {
        inputs
            .iter()
            .map(|v| v.map(|s| self.pattern.is_match(s)))
            .collect()
    }
}
```

但作者在结构体注释里也极其诚实地写明：Rust 的 `regex` crate 并不完全等价于 Java 的 `java.util.regex.Pattern`（例如空白字符处理、回溯特性）。因此结合第 2 章的 `SupportLevel` 机制，Comet 不会在默认配置下冒然把不兼容的正则推到 Rust 执行，而是把选择权交给安全兜底或用户显式 `allowIncompatible`。

---

## 4.6 本章小结

这一章展示了 Comet 如何在底层最耗时的两个环节兼得「极致速度」与「Spark 语义保真」：
- **原生 Parquet 扫描**：结合 Spark 侧成熟的分区/分桶规划与 Split-Mode 延迟序列化，再在 Rust 侧叠加 Page Index 积极缓存、跨文件元数据预取与 Schema/Rebase 适配器。
- **Spark 表达式库**：围绕 `Cast`、`EvalMode`、溢出快慢路径、宽精度 Decimal、浮点归一化与预编译 `RLike` 等细节逐项对齐 Spark 语义，并在无损复用 DataFusion/Arrow 向量化内核的同时绝不牺牲正确性。

扫描和单阶段计算都跑进 Rust 之后，分布式查询里最后一个、也是最重的大头就是跨节点数据重分布——**Shuffle**。下一章我们将深入 `CometShuffleManager` 与 `native/shuffle/` 的列式 Shuffle 引擎。


---

<a id="part-5"></a>

## 第 5 章：原生列式 Shuffle 与 Arrow IPC 数据交换

在分布式 SQL 引擎里，Shuffle 是最容易“一招破功”的环节。想象这样一个场景：上游 Map Stage 用 Rust 向量化以飞快的速度扫完 Parquet 并做完预聚合，结果到了 Shuffle 边界，如果退回 Spark 默认的 `SortShuffleManager`，所有 Arrow 列式数据就必须先转回 `UnsafeRow`（C2R），再经过 JVM `UnsafeRowSerializer` / Kryo 逐行序列化、在 JVM 堆或堆外排序缓存、按行压缩写盘；到了下游 Reduce Stage，拉取字节流后再逐行反序列化回 `UnsafeRow`，再打包成 Arrow 列（R2C）送回 Rust！

这一来一回的行式序列化与列行互转，足以吃掉原生计算省下的大半收益。因此 Comet 明确在启动检查里提示（`CometSparkSessionExtensions.scala:160`）：**没有配置 `CometShuffleManager`，Comet 的收益非常有限**。

Comet 围绕 Shuffle 打造了一套完整的**端到端列式 Shuffle 引擎**（涵盖 JVM 侧 `CometShuffleManager` / `CometNativeShuffleWriter` 与 Rust 侧 `native/shuffle/` crate），让数据从 Map 侧产出、按 Hash/Range 分区、压缩写盘（或直推 Celeborn 远程 Shuffle 服务）、一直到 Reduce 侧解压解码，全程保持 Apache Arrow 列式形态，彻底绕开 JVM 逐行序列化开销。

---

## 5.1 两种 Shuffle 模式与 `CometShuffleManager` 调度分发

在 `spark/src/main/scala/org/apache/spark/sql/comet/execution/shuffle/CometShuffleManager.scala:116-140` 中，Comet 实现了 Spark 标准的 `ShuffleManager` 接口，并根据 `CometShuffleDependency` 的类型精准分流：

```scala
  def registerShuffle[K, V, C](
      shuffleId: Int,
      dependency: ShuffleDependency[K, V, C]): ShuffleHandle = {
    dependency match {
      case cometShuffleDependency: CometShuffleDependency[_, _, _] =>
        cometShuffleDependency.shuffleType match {
          case CometColumnarShuffle =>
            // 模式 1：JVM 列式 Shuffle（输入来自回退的 Spark 行式算子，或在分区键类型暂不支持原生时使用）
            // 写盘时调用 Native.writeSortedFileNative 在 Rust 侧将排序后的 UnsafeRow 批量转为压缩 Arrow IPC
            if (shouldBypassMergeSort(conf, dependency) ||
              !SortShuffleManager.canUseSerializedShuffle(dependency)) {
              new CometBypassMergeSortShuffleHandle(
                shuffleId,
                dependency.asInstanceOf[ShuffleDependency[K, V, V]])
            } else {
              new CometSerializedShuffleHandle(
                shuffleId,
                dependency.asInstanceOf[ShuffleDependency[K, V, V]])
            }
          case CometNativeShuffle =>
            // 模式 2：纯原生 Shuffle（最快的端到端 Rust 路径，上游原生子树直接挂在 ShuffleWriterExec 下）
            new CometNativeShuffleHandle(
              shuffleId,
              dependency.asInstanceOf[ShuffleDependency[K, V, V]])
          // ... 非 Comet 依赖则无缝委托给内部持有的 Spark 原生 sortShuffleManager
        }
```

| Shuffle 模式 | 触发条件 | Map 侧执行位置 | 落盘/传输格式 | 优势与定位 |
| :--- | :--- | :--- | :--- | :--- |
| `CometNativeShuffle` | 上游为 `CometNativeExec` 且分区键类型支持原生 | 纯 Rust（`ShuffleWriterExec` 直接作为当前 Stage 原生计划的根节点） | 压缩的 Arrow IPC 块（本地文件或 Celeborn RSS） | **零 JVM 行序列化、零跨 JNI 导出中间批次**，上游算完直接原地分区写盘 |
| `CometColumnarShuffle` | 上游为 Spark 行式算子或原生分区不支持该键类型 | JVM 排序/分桶 + JNI `writeSortedFileNative` 批量转 Arrow 写盘 | 压缩的 Arrow IPC 块 | 兼容复杂/回退上游，同时让下游原生 Reduce Stage 直接读列式块 |
| 原生 `SortShuffleManager` | 非 Comet Shuffle 依赖 | 纯 Spark JVM | Spark 行式序列化 | 完全向后兼容 RDD / 非 SQL 算子 |

注意 `CometNativeShuffleWriter`（`spark/src/main/scala/org/apache/spark/sql/comet/execution/shuffle/CometNativeShuffleWriter.scala:47-125`）的一个绝妙设计：**整个 Map Stage 的原生计算子树与 `ShuffleWriter` 被融合在同一个 `CometExecIterator` 里一次性跑完**。数据根本不需要先通过 Arrow FFI 导出给 JVM 再送回 Rust 写盘；写完后，Rust 通过 `PartitionOffsets(OnceLock<Vec<i64>>)` 把每个分区的字节偏移量直接留在内存里，由 JVM 在 `close()` 前通过 `Native.getShufflePartitionOffsets(plan)` 一次读出并生成 Spark 标准的 `.index` 索引文件和 `MapStatus`，甚至省掉了写临时索引文件的磁盘 I/O。

---

## 5.2 源码导读一：Rust 侧 `ShuffleWriterExec` 与向量化计数排序分区

进入 `native/shuffle/` crate 后，核心入口是 `ShuffleWriterExec`（`native/shuffle/src/shuffle_writer.rs:72-133`）。它同时抽象了本地盘（`ShuffleWriterDestination::Local`）与远程 Shuffle 服务（`ShuffleWriterDestination::Rss`，如 Apache Celeborn）：

```rust
/// 原生 Shuffle Writer 的输出目的地抽象
#[derive(Clone)]
pub enum ShuffleWriterDestination {
    /// 写入本地 Shuffle 数据文件，并在内存中通过 OnceLock 一次性发布各分区偏移量
    Local {
        output_data_file: String,
        partition_offsets: Arc<PartitionOffsets>,
    },
    /// 将完整的压缩编码 Shuffle 块通过回调推送给远程 Shuffle 服务（RSS / Celeborn）
    Rss {
        pusher: Arc<dyn ShufflePartitionPusher>,
        max_frame_size: usize,
    },
}

/// 将输入分区按分区策略（Hash / Range / RoundRobin / Single）重分布到 M 个输出分区
#[derive(Debug)]
pub struct ShuffleWriterExec {
    input: Arc<dyn ExecutionPlan>,
    partitioning: CometPartitioning,
    destination: ShuffleWriterDestination,
    metrics: ExecutionPlanMetricsSet,
    cache: Arc<PlanProperties>,
    /// Shuffle 块压缩算法：None / Lz4Frame / Zstd(level) / Snappy
    codec: CompressionCodec,
    tracing_enabled: bool,
    write_buffer_size: usize,
    /// 内存中允许缓冲的最大字节数，超出即触发溢写
    max_buffer_bytes: Option<usize>,
    /// 本地块是否将 Arrow 变长偏移数组编码为长度数组以提升压缩率
    offsets_as_lengths: bool,
}
```

对于多分区 Hash Shuffle，最核心的热点在 `MultiPartitionShuffleRepartitioner`（`native/shuffle/src/partitioners/multi_partition.rs:40-102`）。它没有像传统做法那样把每行逐个拷贝进 M 个小 builder（那样会导致严重的缓存抖动和内存碎片），而是采用经典的**两遍线性计数排序（Counting Sort）+ 复用 Scratch 缓冲区**：
1. 先用与 Spark 比特级一致的 `create_murmur3_hashes` 向量化算出整批每一行的哈希值，再取模得到 `partition_ids`。
2. 第一遍统计每个分区的行数并做前缀和，算出 `partition_starts`。
3. 第二遍倒序填表，把所有行号紧凑排列到 `partition_row_indices` 中——这样分区 `K` 的所有行号就是连续切片 `partition_row_indices[partition_starts[K]..partition_starts[K + 1]]`。
4. 随后只需按切片批量 `take` 或切片编码，即可把各分区数据整理成列式批次写入缓冲区。

来看 `ScratchSpace::map_partition_ids_to_starts_and_indices` 的真实源码（`native/shuffle/src/partitioners/multi_partition.rs:57-101`）：

```rust
    fn map_partition_ids_to_starts_and_indices(
        &mut self,
        num_output_partitions: usize,
        num_rows: usize,
    ) {
        let partition_ids = &mut self.partition_ids[..num_rows];

        // 1. 统计每个目标分区的行数（多留 1 个哨兵槽位）
        let partition_counters = &mut self.partition_starts;
        partition_counters.resize(num_output_partitions + 1, 0);
        partition_counters.fill(0);
        partition_ids
            .iter()
            .for_each(|partition_id| partition_counters[*partition_id as usize] += 1);

        // 2. 计算前缀和，得到每个分区在结果数组中的结束边界
        // 例如计数 [1, 3, 2, 1, 0] -> 前缀和 [1, 4, 6, 7, 7]
        let partition_ends = partition_counters;
        let mut accum = 0;
        partition_ends.iter_mut().for_each(|v| {
            *v += accum;
            accum = *v;
        });

        // 3. 倒序填充行号，保证同一分区内原始行序稳定，同时把 partition_ends 自然归位成 partition_starts
        let partition_row_indices = &mut self.partition_row_indices;
        partition_row_indices.resize(num_rows, 0);
        for (index, partition_id) in partition_ids.iter().enumerate().rev() {
            partition_ends[*partition_id as usize] -= 1;
            let end = partition_ends[*partition_id as usize];
            partition_row_indices[end as usize] = index as u32;
        }
    }
```

---

## 5.3 源码导读二：Arrow IPC 块编码、压缩上下文复用与 Schema 缓存

确定了每个分区的批次后，Comet 如何把 `RecordBatch` 编码成紧凑的磁盘/网络字节流？答案在 `ShuffleBlockWriter`（`native/shuffle/src/writers/shuffle_block_writer.rs`）、`ShuffleCodecContext`（`native/shuffle/src/codec_context.rs`）和 `ipc.rs`（`native/shuffle/src/ipc.rs`）三处协同优化里，每一处都是真刀真枪的性能打磨：

1. **支持四种压缩格式**：`CompressionCodec::{None, Lz4Frame, Zstd(i32), Snappy}`（`shuffle_block_writer.rs:44-49`）。其中 `Lz4Frame` 兼顾极高吞吐与低 CPU，而 `Zstd` 在网络/磁盘瓶颈场景下压缩率更优。
2. **Task 级复用 Zstd `CCtx` 与容量封顶**（`native/shuffle/src/codec_context.rs:43-93`）：创建一个 Zstd 压缩上下文（`CCtx`）需要分配 1.3 MiB 到数 MiB 的工作区内存和可观的初始化时间。如果每写一个 Shuffle 块就新建一个 `CCtx`，或者给几千个输出分区各配一个 `CCtx`，CPU 或内存都会瞬间炸掉。Comet 将 `ShuffleCodecContext` 设为 **Task 级共享**，并在代码里通过实测划定了 `MAX_RETAINED_ZSTD_CONTEXT_BYTES = 8 * 1024 * 1024`（8 MiB，刚好覆盖 Zstd 级别 1 到 8）：低于 8 MiB 就跨块 `SessionOnly` 重置复用；高于 8 MiB（级别 9 及以上）则在块结束后释放，避免长驻几十 MiB 内存。
3. **预编码 Schema 消息与 `offsets_as_lengths` 压缩增强**（`shuffle_block_writer.rs:60-71`）：对于不含字典的常见 Schema，Comet 只在启动时把 Arrow IPC Schema 消息 FlatBuffer 序列化**一次**并包在 `Arc<[u8]>` 里（这样即便克隆到上百万个输出分区，克隆成本也是 O(1)），每个块直接把这段预编码字节原样写出。同时，开启 `offsets_as_lengths` 后，字符串/列表列的单调递增偏移数组（如 `0, 5, 10, 15, 20`）会被差分成长度数组（`5, 5, 5, 5`），让 LZ4/Zstd 的压缩率大幅跃升。
4. **Reduce 侧线程局部 Schema 缓存与免校验快路径**（`native/shuffle/src/ipc.rs:35-89`）：因为写端每次输出的 Schema 消息字节完全一致，读端在 `thread_local!` 里维护了一个容量为 4 槽、总上限 16 MiB 的 `DecoderState`：收到新块时只需一次 `memcmp` 命中缓存，直接跳过昂贵的 FlatBuffer Schema 解析！同时，对可信的本地 Shuffle 输出走 `read_ipc_compressed`（跳过逐元素/偏移校验），对远程拉取的数据则走 `read_ipc_compressed_validated` 做完整校验，安全与速度两不误。

---

## 5.4 源码导读三：单文件多分区溢写（`PartitionedSpill`）

当 Map Task 处理的数据量超过内存预算（`MemoryPool::try_grow` 拒绝或触及 `max_buffer_bytes`）时，必须把已缓冲的分区数据溢写（Spill）到本地磁盘。

如果每次 Spill 都给几百上千个分区各建一个临时文件，很快就会把操作系统的文件句柄（FD）打满，并且产生大量随机小文件 I/O。Comet 在 `native/shuffle/src/writers/local/spill.rs:40-90` 采用**单文件多分区追加写 + 内存范围索引**的设计：

```rust
/// 单个 Task 的所有输出分区共享同一个溢写临时文件，仅在内存中记录各分区块占据的字节区间
pub(crate) struct PartitionedSpill {
    shuffle_block_writer: ShuffleBlockWriter,
    write_buffer_size: usize,
    /// 延迟创建：只有真正发生 Spill 时才向 DataFusion DiskManager 申请临时文件
    spill_file: Option<ActiveSpillFile>,
    /// 当前溢写文件已追加写入的总字节数
    len: u64,
    /// 每个分区在该溢写文件中占据的字节区间列表（按写入顺序记录）
    ranges: Vec<Vec<Range<u64>>>,
    failed: bool,
}
```

当内存不足触发 Spill 时，各个分区把编码压缩后的 Arrow IPC 块顺序追加写入同一个 `ActiveSpillFile`，并在 `ranges[pid]` 里记下 `start..end` 字节区间；等所有输入批次处理完毕、进入最终合并阶段时，只需按分区号 `0..M` 依次从溢写文件把对应 `ranges[pid]` 的**已压缩字节流直接原样拷贝**到最终的 Spark Shuffle `.data` 文件中（无需先解压再重新压缩！），再把内存里尚未溢写的剩余数据编码追加到同一分区末尾，最后上报 `PartitionOffsets`。

---

## 5.5 本章小结

Comet 的原生 Shuffle 引擎把 Spark 分布式执行中最昂贵的 I/O 与序列化环节彻底列式化：
- **架构融合**：`CometNativeShuffleWriter` 将上游原生算子树与 `ShuffleWriterExec` 合并为单次原生执行，免去中间 FFI 往返。
- **算法与内存打磨**：用两遍线性计数排序替代逐行分桶，用 Task 级 `ShuffleCodecContext` 复用 Zstd 上下文，用 `Arc<[u8]>` 预编码 Schema + `offsets_as_lengths` + 读端 `thread_local!` Schema 缓存将编解码 CPU 压到极致。
- **低开销溢写**：单文件多分区 `PartitionedSpill` 避免 FD 爆炸，且最终合并时直接拷贝已压缩块，省去二次压缩。

到这里，我们已经走完了 Comet 从计划翻译、JNI 桥接、零拷贝、内存池、原生扫描、表达式对齐到列式 Shuffle 的全栈源码。在最后一章，我们跳出代码细节，站在架构师视角复盘混合 JVM+Rust 引擎的四大核心权衡，并与同阵营的 Apache Auron 做一次深度对照。


---

<a id="part-6"></a>

## 第 6 章：混合引擎的架构权衡、Comet vs. Auron 对照与工程启示

读完前五章的源码后，你会发现 Apache DataFusion Comet 并不是把 DataFusion 简单“包一层 JNI 壳”套在 Spark 上，而是用上十万行极其克制的工程代码，在 **JVM 生态兼容性** 与 **Rust 原生极限性能** 之间走钢丝。

这一章我们跳出单个文件，从系统架构师的视角提炼四个最核心的工程权衡，并将 Comet 与同样基于 Rust + DataFusion 的兄弟项目 **Apache Auron（原 Blaze）** 以及 C++ 路线的 **Apache Gluten（Velox）** 做一次务实对照，总结构建「JVM 调度 + Rust 计算」混合引擎的通用经验。

---

## 6.1 混合 JVM + Rust 引擎的四大核心权衡

### 权衡一：JNI 边界开销 vs. 批处理粒度与线程模型

单次 JNI 调用虽然只有几十纳秒，但如果按行跨边界、或者在 Tokio 异步线程里频繁附着/回调 JVM，开销和死锁风险会立刻失控。Comet 在源码中展示了三条铁律：
- **严格按 Batch（默认 8192 行）跨边界，绝不按行跨边界**：一次 `executePlan` 返回一整批列式数据，通过 Arrow C Data Interface 仅传递每列两个 `i64` 地址，把 JNI 固定开销摊薄到几乎不可见。
- **单向驱动、按需拉取**：在 `jni_api.rs:1632-1689` 中，Comet 明确区分「纯原生无 JVM 输入」与「有 JVM 输入」两条执行循环。前者直接上 Tokio 后台异步拉取以最大化云存储吞吐；后者留在 Spark Task 线程通过 `Poll::Pending` 驱动 `pull_input_batches`，彻底规避了跨 Tokio 线程回调 JNI 的死锁与异常问题。
- **缓存类与方法 ID**：通过独立的 `native/jni-bridge` crate 在启动时一次性解析 `JVMClasses`，杜绝热路径上的 `FindClass` / `GetMethodID`。

### 权衡二：局部加速 vs. 列行转换（C2R / R2C）负优化

混合引擎最隐蔽的性能陷阱不是「原生算子不够快」，而是**「半原生半回退」导致的频繁列行互转**。每次从 Arrow 列式转回 Spark `UnsafeRow`（`CometColumnarToRowExec`）或反向打包（`CometSparkToColumnarExec`），都要逐行扫描内存并做一次完整拷贝。

Comet 针对这个问题演化出了两层防线：
1. **微观缝合（`CodegenDispatchFallback`）**：一个 `Project` 里哪怕有 1 个表达式不兼容，也不再一刀切把整个 `Project` 踢回 Spark，而是在列式管线内部用 Spark 自己的 `doGenCode` 跑完该单表达式，保住前后算子的连续原生执行。
2. **宏观止损（`RevertNativeForTransitionHeavyStages`）**：如果一个 Stage 里 C2R 次数超过阈值，直接把整个 Stage 退回 Spark 行式执行，宁可放弃局部加速，也绝不让用户承受转换抖动带来的性能倒挂。

### 权衡三：极致性能 vs. 100% Spark 语义一致性

在生产数仓里，「算得快但和原来结果差 0.01%」往往比「慢一点但绝对准确」更不可接受。源码里处处可见 Comet 为了语义一致性付出的巨大工程代价：
- `native/spark-expr/` 维护了上百个贴合 Spark 语义的表达式，甚至为了对齐 ANSI 溢出报错里的操作数值专门设计了快慢路径（`checked_arithmetic.rs`）。
- Parquet 读取器为了对齐 Spark 在带过滤条件下可能裁剪掉非法时间戳的行为，不得不在有 `data_filters` 时关闭严格溢出检查（`parquet_exec.rs:131`），并专门处理历史日历 Rebase。
- 通过 `SupportLevel`（`Compatible` / `Incompatible` / `Unsupported`）把兼容边界透明地暴露给用户和自动化文档生成器（`GenerateDocs.scala`），默认安全优先，把冒险提速的开关留给用户显式 `allowIncompatible`。

### 权衡四：原生独立自治 vs. Spark 统一内存管理耦合

如果 Rust 引擎完全自己管内存（例如简单配一个固定大小的 DataFusion 池），部署会非常简单，但在多租户、多 Task 并发的 Spark Executor 里，JVM 堆外内存与 Rust 内存各管各的，极易造成资源浪费或容器 OOM。

Comet 选择了更难但也更正确的深度耦合路线：把 DataFusion `MemoryPool` 接到 Spark `TaskMemoryManager`。同时它也诚实地面对了两个世界 API 不对称的现实——Spark 无法反向调用 Rust 算子的 `spill()`——并用 **`SparkMemory` 的 `Overcommit` 债务账本** + **`CometFairMemoryPool` 的动态公平份额公式**巧妙地补齐了这块拼图。

---

## 6.2 Comet vs. Apache Auron vs. Apache Gluten 架构对照

同样是给 Apache Spark 装上原生向量化心脏，Apache DataFusion Comet、Apache Auron（原 Blaze）和 Apache Gluten（Velox 后端）在工程选型上既有高度共识，也有鲜明分叉：

| 维度 | Apache DataFusion Comet | Apache Auron（原 Blaze） | Apache Gluten（Velox） |
| :--- | :--- | :--- | :--- |
| 社区血统与原生内核 | Apache DataFusion 官方子项目；与上游 `arrow-rs` / `datafusion-spark` 深度共建，大量通用 Spark 函数直接回馈上游 | 同样基于 Rust + Apache DataFusion，起源于大规模生产实战（eBay / 字节等社区演进为 ASF 孵化项目） | 源自 Intel + Kyligence，对接 Meta 开源的 C++ Velox 引擎 |
| 计划表示协议 | 紧贴 Spark 算子/表达式的自定义 Protobuf（零中间语义损耗，支持 Split-Mode 延迟序列化分区文件） | 自定义 Protobuf（同样紧贴 Spark 物理计划） | Substrait（通用 IR，跨引擎复用度高，但 Spark 特有语义需要大量扩展字段） |
| 表达式不兼容兜底策略 | 支持 `SupportLevel` 三级门禁 + **`CodegenDispatchFallback` 管线内执行单表达** + Stage 级防抖动回退 | 以算子级回退为主，强调生产大集群长链路稳定性与 Shuffle 加速 | 以算子级回退为主，依赖 Velox 自身庞大的 C++ 算子库 |
| 内存治理与 Spill | `CometUnifiedMemoryPool` / `CometFairMemoryPool` + `Overcommit` 偿债机制 + 单文件多分区 `PartitionedSpill` | 深度集成 Spark `TaskMemoryManager` 与外部排序/聚合 Spill，针对大作业防 OOM 优化极深 | 通过 C++ MemoryManager 回调 Spark `TaskMemoryManager`，支持双向 Spill 协调 |
| 远程 Shuffle 与湖仓生态 | 原生支持本地列式 Shuffle、Apache Celeborn RSS、以及 `iceberg-rust` 原生 Iceberg 扫描 | 较早大规模落地 RSS（Celeborn / Uniffle）与生产级 Hive/Parquet 兼容 | 广泛支持 Celeborn / Uniffle 与 Iceberg / Delta 生态 |
| 维护与构建体验 | 纯 Rust Workspace，依赖统一由 Cargo 管理，内存安全无 C++ UB，编译链相对轻量 | 纯 Rust Workspace，构建与排障体验同属 Rust 阵营优势 | C++ 工具链与第三方库（Arrow/Velox/Folly/Boost）构建和 ABI 维护门槛显著更高 |

可以看到，**Comet 与 Auron 代表了同一条被验证成功的技术方向（Spark + Rust + DataFusion + Arrow FFI + 自定义 Protobuf）**：它们都不约而同地放弃了沉重的通用 IR 翻译层，选择与 Spark 物理计划紧耦合，并依托 Rust 的内存安全与 Cargo 生态极大降低了原生扩展的维护成本。而 Comet 的独特优势在于**与 Apache Arrow / DataFusion 上游版本的紧贴演进**（当前已用上 Arrow 59.2 + DataFusion 55.2 + `datafusion-spark`），以及在规划期精细化兜底（`CodegenDispatchFallback`、`planOnly` 覆盖率预演、Stage 级防抖动回退）上的系统化打磨。

---

## 6.3 给混合系统架构师的五条实战启示

如果你未来需要设计类似的「上层托管语言（Java/Go/Python）+ 底层 Rust 原生内核」混合系统，Comet 的源码留下了五条可以直接复用的宝贵经验：

1. **先定边界协议，再写算子代码**：把跨语言控制面（Protobuf）和数据面（Arrow C Data Interface）彻底解耦。控制面追求表达力与向后兼容，数据面追求零拷贝与明确的所有权释放回调（`release`）。
2. **永远把 Panic 拦在 FFI 边界内**：像 `jni_api.rs` 那样建立统一的 `try_unwrap_or_throw` 护栏，并且把核心业务逻辑写成不依赖 JNI 类型的纯 Rust 函数——这样不仅防止进程崩溃，还能让绝大多数单元测试脱离 JVM 在几秒内跑完（例如 `FakeSpark` 内存池单测）。
3. **把“回退”和“可观测性”当成一等公民设计**：不要假设原生引擎能覆盖 100% 场景。从第一天起就设计好 `SupportLevel`、回退原因追踪、Plan-Only 预演模式和过渡频繁自动止损，这决定了项目能否真正走进生产集群。
4. **注意跨语言实现细节的隐蔽不对称**：比如 `arrow-java` 忽略 `ArrowArray.offset` 需要 `zero_offsets` 归零；DataFusion `grow` 不可失败而 Spark 内存申请可能部分批准需要 `overcommit` 账本；JNI 线程上下文与 Tokio 异步工作线程的隔离。这些细节才是决定线上稳定性的关键。
5. **警惕微小热路径的累计放大**：从 `RLike` 预编译正则、Zstd `CCtx` 按 Task 复用并设 8 MiB 上限，到 `ShuffleBlockWriter` 预编码 Schema 消息与读端 `thread_local!` 4 槽缓存，真正拉开 2 倍端到端差距的，往往就是这些对内存分配和重复解析的极致克制。


---

<a id="part-7"></a>

## 术语表（Glossary）

本术语表用通俗直观的中文解释阅读本系列指南与 Comet 源码时最常遇到的 Spark、Apache Arrow、DataFusion 与 Rust/JNI 核心概念。

---

## 一、Apache Spark 核心术语

| 术语 | 中文解释与在 Comet 中的角色 |
| :--- | :--- |
| **Catalyst** | Spark SQL 的查询优化器框架，负责把 SQL / DataFrame 解析为逻辑计划、做规则优化，再生成物理计划树（`SparkPlan`）。Comet 通过 `CometSparkSessionExtensions` 向 Catalyst 物理计划阶段注入转换规则。 |
| **Tungsten** | Spark 从 1.5 引入的底层执行引擎优化项目，核心包含紧凑行式二进制格式 `UnsafeRow`、堆外内存管理与全阶段代码生成（WSCG）。Comet 的目标是在列式向量化维度上进一步突破 Tungsten 的行式性能天花板。 |
| **UnsafeRow** | Tungsten 使用的行式内存格式，把一条记录的空值位图、定长字段和变长字节紧凑存放在连续内存块中，避免 Java 对象头与 GC 压力。当 Comet 算子回退到 Spark 算子时，必须把 Arrow 列式数据转回 `UnsafeRow`。 |
| **Whole-Stage Codegen（WSCG）** | 全阶段代码生成。Spark 将连续的几个行式算子编译成单个包含紧凑 `while` 循环的 Java 类以减少虚函数调用。Comet 的 `CodegenDispatchFallback` 巧妙借用了 Spark 的表达式级 `doGenCode`，在不中断列式管线的前提下兜底单个不兼容表达式。 |
| **AQE（Adaptive Query Execution）** | 自适应查询执行。Spark 在每个 Shuffle Stage 跑完后，根据真实的运行时统计信息动态重新优化剩余计划（如合并小分区、把 SortMergeJoin 改成 BroadcastJoin）。Comet 专门注入了 `injectQueryStagePrepRule` 和多个 Stage 优化规则以完整兼容 AQE。 |
| **DPP（Dynamic Partition Pruning）** | 动态分区裁剪。在星型模型 Join 中，先算出维表过滤后的键值并广播，用来动态跳过事实表不需要扫描的分区。Comet 通过 `CometSubqueryBroadcastExec` 与 `CometPlanAdaptiveDynamicPruningFilters` 保留这一优化。 |
| **Shuffle** | 分布式计算中跨节点重分布数据的阶段（如 `GROUP BY`、`JOIN`、`ORDER BY` 触发）。Map 侧按分区规则写出数据文件和索引文件，Reduce 侧通过网络拉取属于自己的分区块。Comet 用 `CometShuffleManager` 将其替换为端到端 Arrow 列式 Shuffle。 |
| **TaskMemoryManager** | Spark 的单 Task 级内存管家，向 Executor 级的统一内存池申请/归还执行内存，并在内存吃紧时通知各 `MemoryConsumer` 溢写（Spill）到磁盘。Comet 通过 `CometTaskMemoryManager` 让 Rust 侧内存池直接向它记账。 |
| **C2R / R2C** | Columnar-to-Row（列转行，如 `CometColumnarToRowExec`）与 Row-to-Columnar（行转列，如 `CometSparkToColumnarExec`）。用于衔接列式 Comet 算子与行式 Spark 算子；转换开销较大，过多时会被 `RevertNativeForTransitionHeavyStages` 整段回退。 |
| **ANSI 模式（`EvalMode`）** | Spark SQL 的严格求值模式。在 `LEGACY` 模式下，整数溢出可能静默回绕、非法字符串转数字返回 `NULL`；在 `ANSI` 模式下必须立即抛出带精确错误码与上下文的异常；`TRY` 模式则显式捕获错误返回 `NULL`。 |

---

## 二、Apache Arrow 与 DataFusion 术语

| 术语 | 中文解释与在 Comet 中的角色 |
| :--- | :--- |
| **Apache Arrow** | 跨语言的内存列式数据格式标准。同一列的数值连续存放在一起，对 CPU 缓存友好且天然适合 SIMD 向量化指令。Comet 追求“Arrow-native end-to-end”，全程保持 Arrow 内存布局。 |
| **RecordBatch** | Arrow / DataFusion 中一次传递的一批列式数据，由一份 `Schema` 和一组等长的列数组（`ArrayRef`）组成，对应 Spark 侧的 `ColumnarBatch`。Comet 默认批大小（`batchSize`）为 8192 行。 |
| **Arrow C Data Interface（Arrow FFI）** | Arrow 定义的跨语言零拷贝 ABI 协议，核心仅包含两个 C 结构体：`ArrowSchema`（`FFI_ArrowSchema`）与 `ArrowArray`（`FFI_ArrowArray`）。生产方只需把数据缓冲区指针和 `release` 释放回调写入结构体，消费方即可直接读取而无需拷贝任何数据字节。 |
| **Arrow IPC** | Arrow 的跨进程/落盘流式序列化格式（使用 FlatBuffers 编码 Schema 与消息头，后跟原始列缓冲区）。Comet 原生 Shuffle 将每个分区的批次编码为带 LZ4/Zstd/Snappy 压缩的 Arrow IPC 块。 |
| **DataFusion** | 基于 Rust 和 Apache Arrow 构建的可扩展查询执行引擎。Comet 直接复用其物理算子（`ParquetSource`、`HashJoinExec`、`AggregateExec`、`SortExec` 等）、`MemoryPool` 与 `SessionContext`，并叠加 Spark 语义适配层。 |
| **MemoryPool / MemoryReservation** | DataFusion 的内存配额抽象。算子通过 `MemoryReservation` 向 `MemoryPool` 调用 `try_grow`（可失败，失败则触发算子 Spill）、`grow`（不可失败，用于已存在内存补记账）和 `shrink`（释放）。Comet 实现了 `CometUnifiedMemoryPool` 与 `CometFairMemoryPool`。 |
| **Overcommit（超额记账）** | Comet `SparkMemory` 引入的债务账本机制。当 DataFusion 调用不可失败的 `grow` 而 Spark 堆外池只部分批准时，差额记入 `overcommit`；后续释放内存时优先还债，且在债未还清前拒绝新的 `try_grow` 以迫使算子溢写。 |
| **Row Group / Page Index** | Parquet 文件内部的两级组织结构：文件切分为多个行组（Row Group），行组内每列再切分为多个数据页（Page）。借助统计信息（Min/Max/NullCount）和 Page Index，扫描器可以跳过完全不满足过滤条件的行组与数据页。 |

---

## 三、Rust 与 JNI 跨语言术语

| 术语 | 中文解释与在 Comet 中的角色 |
| :--- | :--- |
| **JNI（Java Native Interface）** | Java 调用本地 C/C++/Rust 动态库的标准接口。Comet 在 `Native.scala` 声明 `@native` 方法，在 `native/core/src/execution/jni_api.rs` 用 `#[no_mangle] pub unsafe extern "system" fn` 导出对应符号。 |
| **JNI Global Reference（`Global<JObject>`）** | JNI 全局引用。普通局部引用在单次 JNI 调用返回后就会失效；Comet 的 `ExecutionContext` 需要跨多次 `executePlan` 保活 JVM 的输入流、`CometTaskMemoryManager`、`CometMetricNode` 等对象，必须用全局引用持有并在 `releasePlan` 时显式释放。 |
| **Tokio Runtime** | Rust 生态最主流的异步多线程运行时。Comet 维护了一个进程级全局 `TOKIO_RUNTIME`：对于纯原生无 JVM 输入的计划，直接用 `BatchProducer::spawn` 跑在 Tokio 上实现异步对象存储 I/O；对于有 JVM 输入的计划，则在当前线程用 `block_on` 驱动以避免跨线程 JNI 回调冲突。 |
| **Protobuf（Protocol Buffers）** | Google 开源的紧凑二进制序列化协议。Comet 在 `native/proto/` 中定义了算子、表达式、类型、分区与配置的 `.proto` 文件，用于在 Catalyst 规划期把 Spark 物理计划子树无损传给 Rust 侧的 `PhysicalPlanner`。 |
| **Split-Mode Serialization** | 拆分模式序列化。在 `CometNativeScanExec` 中，公共元数据（Schema、投影、下推过滤）在规划期序列化一次，而每个分区的具体文件列表延迟到 Task 执行期按分区单独序列化，大幅降低超大分区表在 Driver 端的内存占用。 |
| **RSS（Remote Shuffle Service）** | 远程 Shuffle 服务（如 Apache Celeborn）。Map Task 不再把 Shuffle 数据写到本地盘，而是直接推给独立的远程服务集群以实现存算分离与弹性扩缩容。Comet 在 `ShuffleWriterDestination::Rss` 中原生支持将压缩后的 Arrow IPC 块直推 Celeborn。 |

