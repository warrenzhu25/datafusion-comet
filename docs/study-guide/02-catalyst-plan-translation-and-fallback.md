# 第 2 章：Catalyst 物理计划翻译、兼容性分级与智能回退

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
