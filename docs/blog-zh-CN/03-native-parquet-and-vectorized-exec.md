# 03 原生 Parquet 扫描与向量化执行：如何绕开 JVM GC 跑满 CPU SIMD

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
