# 第 3 章：Arrow FFI 零拷贝交换与统一堆外内存管理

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
