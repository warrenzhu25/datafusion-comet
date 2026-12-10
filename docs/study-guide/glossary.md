# 术语表（Glossary）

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
