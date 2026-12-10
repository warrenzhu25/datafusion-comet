# 第 6 章：混合引擎的架构权衡、Comet vs. Auron 对照与工程启示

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
