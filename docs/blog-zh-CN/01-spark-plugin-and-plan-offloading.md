# 01 无侵入接管 Spark 执行计划：Catalyst 规则拦截、算子下推与回退机制

很多工程师听说 DataFusion Comet 只需要在 `spark-submit` 里加几个配置参数和 jar 包、业务 SQL 一行不改就能提速，第一反应往往是觉得不可思议：Spark 自己有一套完整的 SQL 编译与执行体系，Comet 是怎么在不修改 Spark 源码的前提下，把计算悄悄偷梁换柱成 Rust 的？

答案就在 Spark 预留的扩展后门——**Catalyst 物理计划规则**，以及 Comet 精心设计的 **算子支持度判定与回退机制**。

---

## 一、前置背景知识（零门槛）

要看懂 Comet 如何接管执行计划，只需要先理解 Spark 里的三个概念。

### 1. Catalyst 优化器与物理计划树

当你提交一条 SQL 给 Spark Driver 时，它并不会立刻去读数据，而是经历三步变身：

1. **逻辑计划**（LogicalPlan）：只表达你要算什么，比如读订单表、过滤状态、按地区分组求和。
2. **逻辑优化**：Spark 帮你想办法省力气，比如把过滤条件尽量推到最底层、提前裁掉用不到的列。
3. **物理计划**（PhysicalPlan）：决定具体怎么算，比如是用 HashAggregate 还是 SortAggregate，是用 BroadcastHashJoin 还是 SortMergeJoin。物理计划是一棵由算子（SparkPlan）组成的树，数据从叶子节点（扫描表）一路往上流向根节点（输出结果）。

### 2. SparkSessionExtensions：官方预留的插件口

Spark 允许外部插件通过 `SparkSessionExtensions` 往 Catalyst 的不同阶段注入自定义规则。其中最关键的一个钩子叫 **ColumnarRule**（列式转换规则）。Spark 在真正把物理计划打包发给 Executor 之前，会把整棵物理计划树交给注册好的 ColumnarRule 过一遍，允许插件把树上的原生 Spark 算子替换成自定义的列式算子。

### 3. 列式（Columnar）与行式（Row）的转换代价

Spark 默认的算子习惯一行一行地收发数据（UnsafeRow），而 Comet 的算子习惯一批一批按列收发数据（ColumnarBatch）。如果树上相邻的两个算子，一个是 Spark 行式算子，一个是 Comet 列式算子，中间就必须插入一个翻译官——**行转列**（RowToColumnar） 或 **列转行**（ColumnarToRow）。这种格式翻译需要遍历每一个字段并拷贝内存，非常昂贵。

---

## 二、现有方案的痛点与竞品对比

把 Spark 物理计划翻译给原生引擎，听起来像是简单的树遍历替换，但在真实生产环境中，所有原生加速器都会踩进同一个大坑：**算子碎片化与频繁回退**。

想象一棵 10 层的物理计划树，如果第 1、3、5、7、9 层被替换成了原生算子，而第 2、4、6、8 层因为包含某个不支持的表达式留在了 Spark JVM 里，会发生什么？数据每走一层就要做一次 **列转行 → JVM 算一行 → 行转列 → 原生算一批**。这种乒乓球式的格式转换，会让查询比原生 Spark 还慢好几倍！

不同引擎应对这个痛点的策略各有侧重：

| 应对维度 | 原生 Spark（仅部分列式扫描） | Apache Gluten（Velox） | Apache Auron（原 Blaze） | Apache DataFusion Comet |
| :--- | :--- | :--- | :--- | :--- |
| 介入时机 | 仅 Parquet 扫描输出列式，随后迅速转行式 | 通过 ColumnarRule 全局改写 | 通过 ColumnarRule 改写算子 | 精细拆分 ScanRule 与 ExecRule 两阶段改写 |
| 表达式不兼容处理 | 全部在 JVM 执行 | 往往导致整个父算子回退到 Spark | 通常算子级整体回退 | 分级判定，部分场景支持管线内回退单个表达式 |
| 回退原因可观测性 | 无 | 提供回退摘要日志 | 提供基础回退日志 | 详细的 Explain 标注，精确指出哪个表达式触发回退 |
| 与 AQE 协同 | 原生支持 | 需在每次 AQE 重规划后重新改写 | 支持 AQE 重规划拦截 | 深度适配 AQE，支持运行时动态阶段重新下推 |

---

## 三、核心设计原理与架构权衡

Comet 的计划接管并不是一刀切地把整棵树全换掉，而是像外科手术一样，分阶段扫描、标记、成片合并并自动清理无意义的转换。

### 1. 两段式拦截与树自底向上改写

当 Spark 物理计划树进入 Comet 的规则管线时，大致经历以下流程：

```text
  Spark 原始物理计划树
  (例如: HashAgg -> Filter -> Project -> FileSourceScan)
          │
          ▼  阶段 1：ScanRule（识别可原生扫描的数据源）
  将兼容的 Parquet/Iceberg 扫描替换为 CometScanExec
          │
          ▼  阶段 2：ExecRule（自底向上逐个检查算子与表达式）
  检查每个节点的 SupportLevel：
    ├─ Compatible（完全兼容）     ──► 转换为 Comet 原生算子
    ├─ Incompatible（不兼容）     ──► 保留原 Spark 算子，记录原因
    └─ Unsupported（明确不支持）  ──► 保留原 Spark 算子，向上阻断
          │
          ▼  阶段 3：连续原生算子融合（CometNativeExec）
  把紧挨着的一整串 Comet 算子打包成单个 Protobuf 执行子图
          │
          ▼  阶段 4：插入边界转换与消除冗余
  在 Spark 与 Comet 交界处自动补上 ColumnarToRow / RowToColumnar
  如果某段原生子图太碎、转换得不偿失，直接整体回退给 Spark
```

### 2. 为什么必须把连续的原生算子打包成一个子图？

这是一个非常核心的设计。假设 `Scan -> Filter -> Project -> HashAgg` 四个算子 Comet 都支持。如果每个算子都单独调用一次 Rust，中间每次都要跨 JNI 返回 Java 再传回 Rust，开销会大到无法接受。

Comet 的做法是：**把整串连续兼容的原生算子折叠进一个原生执行包（NativeExec）里**，序列化成一份完整的 Protobuf 执行计划。到了 Executor 端，Rust DataFusion 直接在内部把 Scan、Filter、Project、HashAgg 拼成一条全原生的内存流水线，数据全程不离开 Rust，直到整段子图算完才通过边界交出结果。

### 3. 三级支持度判定与表达式级兜底

Comet 在评估一个算子或表达式能不能下推时，不是简单的布尔值是或否，而是做了细致的分级：

- **完全兼容**（Compatible）：语义与 Spark 100% 一致，直接下推。
- **不兼容但语义接近**（Incompatible）：比如某些极端边界行为（如特定时区、特殊浮点处理或非 ANSI 模式下的细节）尚未完全对齐。默认情况下 Comet 为了保证结果绝对正确会选择回退，但允许高阶用户通过开关手动放行以换取性能。
- **明确不支持**（Unsupported）：比如任意用户自定义 Java UDF 或暂未实现的复杂类型操作，果断回退。

更巧妙的是，Comet 还探索了 **单表达式回退兜底机制**：当一个包含几十个字段计算的 Project 算子里，只有其中 1 个表达式是 Comet 不支持的，传统做法会把整个 Project 甚至上下游都踢回 JVM；而通过细粒度兜底，可以只把那 1 个表达式留给 Spark 处理，其余 99% 的工作依然留在原生流水线中。

### 4. 与 Spark AQE（自适应查询执行）的默契配合

现代 Spark 默认开启 AQE，它会在上一个 Shuffle 阶段跑完后，根据真实数据量动态修改后续的物理计划（比如把 SortMergeJoin 临时改成 BroadcastHashJoin，或者合并倾斜的小分区）。Comet 的规则会自然地挂载在 AQE 每次重新规划的钩子上——只要 AQE 改了计划，Comet 就会立刻对新计划重新做一轮下推评估，保证动态优化和原生加速两不误。

---

## 四、性能收益与适用边界

这套计划拦截与回退机制，带来了两个极高的工程价值：

1. **零迁移风险的灰度上线**：线上几千条历史 SQL，开启 Comet 后，支持 90% 的直接大幅提速，剩下 10% 含复杂 UDF 的自动回退到 Spark 照常跑通，不会导致业务报错。
2. **清晰的调优抓手**：通过 Spark 的 `EXPLAIN` 输出，工程师可以直接看到每一层算子为什么没下推（例如某个冷门日期函数触发了回退），从而有针对性地微调 SQL 或升级 Comet 版本，把碎片化的计划连成一整块原生子图。

需要注意的边界情况：
- **警惕半截回退**：如果一个查询的底层 Scan 走了 Comet，但紧接着第一层 Filter 就因为一个正则或 UDF 回退了，结果多了一次全量数据的列转行，反而可能比关闭 Comet 慢 10% 到 20%。上线前务必通过回退日志检查 **全链路原生覆盖率**。
- **Driver 端规划耗时微增**：对超宽表（上千列）或极复杂的嵌套 SQL，Comet 规则遍历和 Protobuf 序列化会给 Driver 带来几十到几百毫秒的额外规划开销，对超短点查需要留意。

---

## 五、下一步看源码

搞清了 Catalyst 规则如何像手术刀一样切分和接管执行计划后，你可以前往配套源码指南的 [第 2 章：Catalyst 计划翻译与回退机制](../study-guide/02-catalyst-plan-translation-and-fallback.md)，查看规则编排、支持度枚举与序列化器的真实代码实现。
