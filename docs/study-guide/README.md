> **零门槛先修**：如果直接读源码较吃力，建议先读 [原理与架构设计博客系列（通俗入门版）](../blog-zh-CN/README.md) · [原理博客单页版](../blog-zh-CN/datafusion-comet-blog-full.md) · [原理博客 EPUB](../blog-zh-CN/datafusion-comet-blog-zh-CN.epub)

> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](datafusion-comet-study-guide-full.md) · [Kindle EPUB 下载（2:1 等宽字体）](datafusion-comet-study-guide-zh-CN.epub)

# Apache DataFusion Comet 源码精读与原理指南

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
