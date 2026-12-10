# 第 5 章：原生列式 Shuffle 与 Arrow IPC 数据交换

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
