# 05 100% Spark 语义兼容的血泪细节与选型对比：Comet vs Gluten/Velox vs Auron

把一个查询引擎跑快，其实只完成了一半工作；把一个 Spark 原生加速器真正推上核心生产集群，最折磨人、也最见功底的另一半工作只有六个字：**结果一模一样**。

在离线数仓和财务报表场景里，哪怕快了 5 倍，只要算出来的金额差了一分钱、某个字符串转日期的结果多了一个 `NULL`、或者本来该报错的整数溢出被静默绕过了，业务方就会立刻要求下线。这一章，我们揭开 Spark 语义兼容背后的血泪细节，并给出一份务实的选型决策指南。

---

## 一、前置背景知识（零门槛）

你可能觉得奇怪：大家跑的不都是标准 SQL 吗，加减乘除、大小比较、字符串转数字还能算得不一样？

其实，几乎每个成熟数据库都有一套历史包袱和 **方言怪癖**（SQL Dialect Quirks），Spark SQL 更是其中的集大成者。下面这五个高频边界，足以让任何照搬标准 SQL 引擎的加速器栽大跟头：

1. **浮点数的 `-0.0` 与 `NaN`**
   在 IEEE 754 浮点标准里，`NaN` 不等于任何数，甚至 `NaN != NaN`；而且 `+0.0` 和 `-0.0` 二进制位不同。但 Spark SQL 在做 `GROUP BY` 分组或 `JOIN` 关联时，规定 **所有 `NaN` 彼此相等且排在最大值之后**，并且把 `-0.0` 归一化为 `+0.0`。如果直接套用 Rust 或标准 SQL 的浮点哈希，同一组数据会被拆成两组！
2. **ANSI 模式 vs 传统宽容模式**（Legacy Mode）
   在 Spark 默认的传统模式下，除以零返回 `NULL`、`CAST('abc' AS INT)` 返回 `NULL`、整数加法溢出直接静默回绕（变成负数）；而开启 `spark.sql.ansi.enabled=true` 后，这些操作全部必须立刻抛出异常终止查询。加速器必须同时完美复刻这两种截然相反的行为。
3. **Decimal 精度与舍入规则**
   金融和电商报表最爱用 `Decimal(38, 10)`。两个高精度 Decimal 相乘相除后，结果应该保留几位整数、几位小数、超出 38 位时是截断还是四舍五入（HALF_UP vs HALF_EVEN），Spark 有一套极其严苛的内部公式，稍有偏差就会导致对账失败。
4. **时区与夏令时**（Timezone & DST）
   Spark 的时间戳转换深度依赖 Java 的 `java.time` 与 `ZoneId` 规则，不同历史年份的夏令时跳变、甚至遗留的儒略历与格里高利历切换（1582 年以前），Rust 生态的日期库默认行为与 JVM 存在细微差别。
5. **NULL 排序与三值逻辑**
   `ORDER BY` 默认 `NULLS FIRST` 还是 `NULLS LAST`、`IN` 列表里混入 `NULL` 时的逻辑判定、以及空字符串与 `NULL` 在 `CAST` 中的细微区别，都需要逐项对齐。

---

## 二、现有方案的痛点与竞品对比

面对这成百上千条 Spark 语义细节，行业里主流的三个开源原生加速器——**Apache DataFusion Comet**、**Apache Gluten**（Velox） 和 **Apache Auron**（原 Blaze）——走出了各具特色的工程路线。

把它们放在同一张选型决策表里，优劣一目了然：

| 对比维度 | Apache DataFusion Comet | Apache Gluten（Velox） | Apache Auron（原 Blaze） |
| :--- | :--- | :--- | :--- |
| 底层内核与语言 | Rust + Apache DataFusion | C++ + Meta Velox | Rust + Apache DataFusion |
| 算子覆盖率与成熟度 | 快速追赶，TPC-H/TPC-DS 核心链路已非常成熟 | 生态最久、算子与复杂类型覆盖最广 | 经过字节/阿里等超大规模生产验证，核心批处理极稳 |
| 语义对齐策略 | 极度严格：默认保守回退，独立维护 `spark-expr` 逐项复刻 Spark 语义 | 依赖 Velox 的 Spark 函数库，部分冷门行为需开关控制 | 针对生产高频算子深度定制 DataFusion，务实对齐 |
| 编译打包与运维成本 | 低：单一 Rust Cargo 工程，编译产物为一个静态链接动态库 | 高：C++ 工具链与第三方依赖庞大，排障与交叉编译较重 | 低：单一 Rust Cargo 工程，打包部署轻量 |
| 内存安全与稳定性 | 高：Rust 编译期防内存越界 + JNI 层 Panic 捕获转 Java 异常 | 中：C++ 存在段错误崩溃风险，需配合核心转储排查 | 高：Rust 内存安全 + Panic 隔离 |
| 社区与长期演进 | 直属 Apache DataFusion 旗下，Arrow/Parquet/DataFusion 红利同步最快 | Apache 顶级生态，Intel、Meta、IBM 等大厂重度投入 | Apache 孵化项目，国内大数据社区活跃度高 |

---

## 三、核心设计原理与架构权衡

为了在 **极致性能** 与 **100% 正确性** 之间找到平衡，Comet 在架构上做了三项非常硬核的设计决策：

```text
  Spark SQL 表达式 / 算子
          │
          ▼  第 1 道防线：Driver 端静态兼容校验
  CometRule + SupportLevel 检查
    ├─ 确认 100% 语义等价 (Compatible) ──► 下推至 Rust `spark-expr`
    ├─ 存在细微语义差异 (Incompatible) ──► 默认安全回退 JVM（允许显式配置放行）
    └─ 暂未实现 (Unsupported)          ──► 回退 JVM
          │
          ▼  第 2 道防线：Rust 侧独立 Spark 语义层
  native/spark-expr（不强改上游 DataFusion 通用逻辑）
    ├─ 浮点归一化（-0.0 -> +0.0，统一 NaN 排序与哈希）
    ├─ 双模式计算（严格读取 EvalMode：LEGACY / ANSI / TRY）
    └─ 对齐 JVM 的 Decimal 精度推导、Cast 与正则匹配
          │
          ▼  第 3 道防线：自动化回归测试矩阵
  直接拉起 Spark 官方 SQL 测试套件（Spark SQL Test Suite）
  逐条比对「原生 Spark 结果」vs「Comet 加速结果」（逐行逐列校验）
```

### 1. 宁可慢一点回退，绝不静默算错

这是 Comet 团队最核心的工程信条。很多时候，一个函数（比如某个特殊的字符串转时间戳格式）在 99.9% 的数据上和 Spark 一致，但在 0.1% 的非法输入上行为不同。Comet 选择把这类表达式标记为 **Incompatible**（不兼容），默认直接回退给 Spark 执行，同时给用户留出配置开关（例如允许对特定表达开启非严格兼容模式）。把 **正确性设为默认选项，把激进提速交给知情的工程师手动开启**，极大降低了生产落地的心智负担。

### 2. EvalMode 显式透传：一份内核支持三种模式

Spark 表达式其实有三种求值模式：**LEGACY**（宽容返回 NULL）、**ANSI**（严格抛出异常） 和 **TRY**（如 `try_cast`，强制吞掉错误返回 NULL）。Comet 在序列化 Protobuf 计划时，会把每个表达式对应的 `EvalMode` 一起传给 Rust。底层 Rust 内核根据这个枚举精准决定遇到溢出或非法格式时是填 NULL 还是立刻抛 `CometNativeException`，彻底避免了模式错乱。

### 3. 站在 Spark 官方测试套件的肩膀上

手写几百个单元测试远远不够覆盖 Spark 十年积累的边角料。Comet 直接在持续集成流水线里挂载了 **Spark 官方自带的数千个 SQL 集成测试**，把每条测试分别在原生 Spark 和开启 Comet 的 Spark 上跑一遍，对输出结果、数据类型甚至异常类型做逐一比对。只要有一丝偏差，立刻修补或标记回退。

---

## 四、性能收益与适用边界：团队应该怎么选型？

落到实际技术选型上，没有绝对完美的引擎，只有最契合你团队现状的方案：

- **优先选择 Apache DataFusion Comet 的场景**：
  - 你的团队正在拥抱 **Rust / Arrow / Iceberg / Parquet** 现代湖仓技术栈，希望用最低的编译和维护成本给 Spark 提速。
  - 你极度看重 **语义严格一致** 与 **进程稳定性**（不想半夜起来查 C++ Executor Segfault）。
  - 你的核心负载是标准 Parquet/Iceberg 上的离线数仓 ETL、BI 聚合查询与宽表 Join，且希望跟随 DataFusion 社区持续享受底层 SIMD 和对象存储优化红利。
- **优先考虑 Apache Gluten（Velox）的场景**：
  - 你们集群重度依赖非常复杂的 Hive/Spark 老旧函数或冷门特性，需要当前全行业最广的算子覆盖面。
  - 团队具备深厚的 C++ 基础设施维护能力，或者同时也在使用 Presto/Velox 希望统一底层计算引擎。
- **优先考虑 Apache Auron（原 Blaze）的场景**：
  - 团队希望在 Rust + DataFusion 路线上参考国内超大规模离线批处理（特别是特定 Spark 版本与远程 Shuffle 深度定制）的成熟生产经验。
- **暂不建议盲目上原生加速器的场景**：
  - 作业逻辑 80% 都在跑重度 Java/Scala 自定义 UDF 或 PySpark Pandas UDF（算子下推率极低，反而增加列行转换负担）。
  - 集群规模很小、单次作业只跑几秒钟，此时优化数据分区与小文件合并的投入产出比远高于引入原生加速器。

### 生产灰度落地的三步最佳实践

如果你决定在团队里试点 Comet，建议按这三步稳扎稳打：
1. **先做影子比对与覆盖率审计**：挑 10 条最耗资源的离线核心 SQL，开启 Comet 的回退解释日志，确认主要 Scan、Join、Agg 和 Shuffle 都能顺利下推，再对产出表做全量数据 Diff 校验。
2. **调优堆外内存配比**：把一部分原本分给 JVM 堆内的内存划拨给堆外内存，避免原生池空间捉襟见肘导致无谓的磁盘 Spill。
3. **按队列逐步放量**：先在只读 BI 查询和非核心数仓队列开启，监控 Executor 内存水位与任务耗时曲线稳定后，再推广至核心链路。

---

## 五、下一步看源码

至此，你已经完整掌握了 DataFusion Comet 从计划拦截、跨语言零拷贝、原生扫描执行、列式 Shuffle 内存协同到语义兼容的全部核心设计。你可以前往配套源码指南的 [第 4 章：Spark 语义表达式实现](../study-guide/04-native-parquet-scan-and-spark-expressions.md) 和 [第 6 章：Comet 与 Auron 的权衡与架构启示](../study-guide/06-comet-vs-auron-tradeoffs-and-lessons.md)，对照真实代码进一步验证这些工程取舍。
