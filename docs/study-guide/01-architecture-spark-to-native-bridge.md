# 第 1 章：架构总览与 Spark 到 Native 的桥接机制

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
