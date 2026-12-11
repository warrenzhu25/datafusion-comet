# 04 原生 Shuffle 与统一内存管控：如何和 Spark TaskMemoryManager 协同防 OOM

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
