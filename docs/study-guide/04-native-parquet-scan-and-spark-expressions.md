# 第 4 章：原生 Parquet 扫描与 Spark SQL 语义对齐

在典型的数仓分析查询（如 TPC-DS / TPC-H）中，扫描 Parquet 文件往往占去 30% 到 50% 的端到端耗时，而紧随其后的过滤、投影和聚合表达式则是决定“结果是不是和 Spark 一模一样”的试金石。

如果只是简单把 DataFusion 自带的 `ParquetSource` 和内置标量函数拿来直接跑 Spark SQL，很快就会撞上一连串看似微小、实则致命的坑：比如 Spark 的分桶和动态分区裁剪怎么对接？Spark 历史遗留的 Julian/Gregorian 日历日期基准（Datetime Rebase）怎么处理？为什么 DataFusion 默认的 `Cast`、整数溢出、Decimal 精度、正则表达式 `RLike` 和浮点 `NaN`/`-0.0` 处理都和 Spark 不一致？

这一章我们拆解 Comet 在 **原生 Parquet 扫描（`CometNativeScanExec` + `parquet_exec.rs`）** 与 **Spark 兼容表达式库（`native/spark-expr/`）** 上做的大量精细工程工作。

---

## 4.1 原生 Parquet 扫描：Split-Mode 序列化与行组/页索引优化

早期的 Comet 扫描方案是在 JVM 侧通过 Spark 的 `FileFormat` 读出数据再转交给原生层，但这样做不仅绕了一圈 JVM，还无法发挥 DataFusion 异步对象存储 I/O 的全部威力。如今 Comet 的 V1 Parquet 主路径是 **`CometNativeScanExec`**（`spark/src/main/scala/org/apache/spark/sql/comet/CometNativeScanExec.scala`），它的职责划分非常讲究：
- **Driver 侧文件规划仍交给 Spark**：分区裁剪（Partition Pruning）、分桶（Bucketing）、动态分区裁剪（DPP）依然复用 Spark 成熟的逻辑，产出每个分区的 `FilePartition`。
- **Split-Mode（拆分模式）序列化**：面对拥有数万个分区文件的大表，如果把所有文件列表都塞进一份全局 Protobuf 计划再广播给所有 Executor，Driver 内存瞬间就会爆掉。因此 Comet 在规划期只把**公共元数据**（Schema、投影列、下推过滤谓词）序列化一次；而**每个分区独有的文件列表**则延迟到 Task 执行期才按需序列化并注入（`CometNativeScanExec.scala:53-56`）。
- **Executor 侧纯 Rust 异步扫描**：落到 Rust 侧后，由 `native/core/src/parquet/parquet_exec.rs` 中的 `init_datasource_exec` 构造 DataFusion 的 `DataSourceExec` + `ParquetSource`，直接通过 `object_store`（支持本地文件系统、S3、GCS、Azure、HDFS）读取 Parquet 文件。

在 `parquet_exec.rs` 中，有三个极具含金量的生产级优化细节值得细看（`native/core/src/parquet/parquet_exec.rs:125-260`）：

```rust
    // 细节 1：带过滤条件的扫描关闭 checked_timestamp_overflow
    // Spark 可能通过统计信息、字典或行级过滤提前丢弃某些行，不会触发时间戳溢出报错；
    // Comet 无法 100% 镜像所有裁剪路径，因此在存在 data_filters 时保留安全转换，
    // 仅在无过滤条件（必然读取全部值）时开启严格溢出检查。
    spark_parquet_options.checked_timestamp_overflow = data_filters.is_none();
    spark_parquet_options.rebase_from_file_metadata = rebase_from_file_metadata;
    spark_parquet_options.datetime_rebase_mode_in_read = datetime_rebase_mode_in_read.to_string();
    spark_parquet_options.int96_rebase_mode_in_read = int96_rebase_mode_in_read.to_string();

    // ... 构建 TableSchema 与 ParquetSource（默认预取 512 KiB Footer/PageIndex 元数据）
    let mut parquet_source = ParquetSource::new(table_schema)
        .with_table_parquet_options(table_parquet_options)
        .with_metadata_size_hint(METADATA_SIZE_HINT);

    // 细节 2：通过 EagerPageIndexReaderFactory 提前加载并缓存 Page Index
    // DataFusion 默认在首次读 Footer 时跳过 Page Index，等行组裁剪完再补读，
    // 但补读会绕过 FileMetadataCache，导致诸如 `IS NOT NULL` 这类无法仅靠行组统计信息
    // 完全判定的谓词在每次打开文件时重复拉取未缓存的 Page Index（comet#3978）。
    // Comet 强制在首次取 Footer 时一并拉取并缓存 Page Index。

    // 细节 3：跨文件元数据预取（prefetch_next_file_metadata）
    // 在读取当前文件的同时，异步预取下一个文件的 Footer 与 Page Index，隐藏对象存储 RTT 延迟
    let prefetch_files = match file_groups.as_slice() {
        [files]
            if !encryption_enabled
                && session_config
                    .get_extension::<CometParquetScanOptions>()
                    .is_some_and(|options| options.prefetch_next_file_metadata) =>
        {
            Some(files.as_slice())
        }
        _ => None,
    };
```

此外，Comet 还通过 `SparkPhysicalExprAdapterFactory`（`native/core/src/parquet/schema_adapter.rs`）接管了 Parquet 文件 Schema 到 Spark 目标 Schema 的适配——包括大小写不敏感列名折叠（`fold_schema_names`）、按 Parquet Field ID 映射（支持 Iceberg 列重命名）、缺失列补默认值、以及类型提升（Type Promotion）和历史日期 Rebase。

---

## 4.2 为什么必须单建 `native/spark-expr/`？

Apache DataFusion 本身已经内置了非常丰富的 SQL 表达式与函数（且 DataFusion 上游也逐步新增了 `datafusion-spark` crate，Comet 已经直接复用了其中的 `SparkDateAdd`、`SparkSha2`、`SparkSubstring` 等数十个函数）。但即便如此，`native/spark-expr/` 依然是一个体量庞大的独立 crate，涵盖类型转换、溢出算术、Decimal、日期时间、集合、哈希、聚合与正则等十余个模块。

原因很简单：**SQL 方言之间的魔鬼全在边界条件里**。下表总结了 Spark SQL 与标准 DataFusion / Arrow 之间最典型的五类语义差异：

| 语义领域 | 原生 DataFusion / Arrow 默认行为 | Spark SQL 要求的行为 | Comet 在 `native/spark-expr/` 的应对方案 |
| :--- | :--- | :--- | :--- |
| 类型转换（`Cast`） | 失败时统一报错或按 Arrow 规则转 NULL，字符串解析严格 | 区分 `LEGACY`、`ANSI`、`TRY` 三种 `EvalMode`；允许首尾空白、特定布尔字面量、非规范小数格式与 UTF-8 有损解码 | 自研 `Cast` 算子与分类型子模块（`conversion_funcs/{cast,numeric,string,temporal,boolean}.rs`） |
| 整数/浮点溢出算术 | Arrow 算术核溢出时要么静默回绕，要么只报通用溢出错误（不含具体出错行的值） | ANSI 模式下必须抛出带具体出错操作数（如 `120 + 10`）和建议函数（如 `try_add`）的精准 `SparkArithmeticException` | 先跑 Arrow 快速向量化核；仅在出错时慢路径扫描定位首个溢出非空行（`checked_arithmetic.rs`） |
| Decimal 运算与聚合 | 固定 128-bit 运算容易在中间乘法/除法阶段溢出 | 需支持宽精度中间计算、`DECIMAL_OPERATIONS_ALLOW_PREC_LOSS` 截断/四舍五入与精确的 `SumDecimal`/`AvgDecimal` 溢出检测 | `wide_decimal_binary_expr.rs`、`sum_decimal.rs`、`avg_decimal.rs` |
| 浮点 `NaN` 与 `-0.0` | IEEE 754 中 `NaN != NaN` 且 `-0.0 == 0.0`（但哈希位模式不同） | 在 Join Key、Group By 和排序中，Spark 将所有 `NaN` 视为相等且大于正无穷，并将 `-0.0` 归一化为 `+0.0` | `float_semantics/{normalize,compare,kernels}.rs` 中的 `NormalizeNaNAndZero` |
| 正则表达式（`RLike`） | 底层使用 Rust `regex` crate（线性时间 NFA/DFA，不支持回溯） | 使用 Java `java.util.regex.Pattern`（支持反向引用、环视、特定空白字符类） | `predicate_funcs/rlike.rs` 预编译 `Regex`，并在 Scala 侧按模式复杂度标记 `Incompatible` 或路由回退 |

---

## 4.3 源码导读一：`Cast` 的三种求值模式与无错快路径

在 `native/spark-expr/src/conversion_funcs/cast.rs` 中，Comet 没有盲目重写所有转换，而是先按源类型和目标类型判断能否直接复用 `arrow::compute::cast_with_options`（例如 `is_df_cast_from_int_spark_compatible`），只要存在任何边界差异就切换到 Spark 专用实现。同时，`Cast` 还提供了 `is_infallible` 与 `cannot_fail` 静态分析方法（`native/spark-expr/src/conversion_funcs/cast.rs:128-160`），让上层短路求值或过滤下推能安全决定是否提前执行转换：

```rust
    /// 判断该 Cast 在任意 EvalMode 下是否绝对不会失败且开销极低：
    /// 包括转自身类型、从 NULL 转换、或向更宽的数值类型无损拓宽（如 Int32 -> Int64/Float64）。
    pub(crate) fn is_infallible(&self, input_schema: &Schema) -> bool {
        use DataType::*;
        let Ok(from) = self.child.data_type(input_schema) else {
            return false;
        };
        !matches!(self.data_type, Dictionary(_, _))
            && (from == self.data_type
                || from == Null
                || matches!(
                    (&from, &self.data_type),
                    (Int8, Int16 | Int32 | Int64 | Float32 | Float64)
                        | (Int16, Int32 | Int64 | Float32 | Float64)
                        | (Int32, Int64 | Float32 | Float64)
                        | (Int64, Float32 | Float64)
                        | (Float32, Float64)
                ))
    }

    /// 除 is_infallible 外，LEGACY 或 TRY 模式下字符串转整数解析失败只会返回 NULL，也不会抛错
    pub(crate) fn cannot_fail(&self, input_schema: &Schema) -> bool {
        use DataType::*;
        self.is_infallible(input_schema)
            || (self
                .child
                .data_type(input_schema)
                .is_ok_and(|from| matches!(from, Utf8 | LargeUtf8))
                && matches!(self.data_type, Int8 | Int16 | Int32 | Int64)
                && self.cast_options.eval_mode != EvalMode::Ansi)
    }
```

---

## 4.4 源码导读二：溢出算术的「快路径 + 慢路径精准报错」

在 ANSI 模式下，Spark 要求溢出报错信息里必须包含具体是哪两个数算溢出了，以便用户排障。但如果在正常无溢出的热循环里逐行保存上下文、拼装字符串，性能会大打折扣。

Comet 在 `native/spark-expr/src/math_funcs/checked_arithmetic.rs:55-95` 采用了经典的**快慢路径分离**技巧：热路径直接调用 Arrow 的向量化 checked 算术核，零额外开销；只有当 Arrow 报告本批发生溢出时，才进入 `binary_overflow_error` 逐行定位第一个非空溢出对，构造与 Spark 错误码、字段完全一致的 `SparkError::BinaryArithmeticOverflow`（最终由 JVM 侧 `SparkErrorConverter` 还原成 Spark 原生异常）：

```rust
/// Arrow 的溢出错误不携带具体出错行号。
/// 仅在快速向量化核报告溢出后，才回扫定位第一个非空溢出对，以还原 Spark 精准错误信息。
/// 保留标量广播与数组偏移，绝不检查 NULL 掩码底下的脏数据。
fn binary_overflow_error<T: ArrowPrimitiveType>(
    left: &dyn Datum,
    right: &dyn Datum,
    op: MathOp,
) -> Option<SparkError>
where
    T::Native: std::fmt::Display,
{
    let (left, left_scalar) = left.get();
    let (right, right_scalar) = right.get();
    let left = left.as_primitive::<T>();
    let right = right.as_primitive::<T>();
    let len = if left_scalar { right.len() } else { left.len() };
    for row in 0..len {
        let l = if left_scalar { 0 } else { row };
        let r = if right_scalar { 0 } else { row };
        if left.is_null(l) || right.is_null(r) {
            continue;
        }
        let l = left.value(l);
        let r = right.value(r);
        let (result, symbol) = match op {
            MathOp::Add => (l.add_checked(r), "+"),
            MathOp::Sub => (l.sub_checked(r), "-"),
            MathOp::Mul => (l.mul_checked(r), "*"),
            MathOp::Div => return None,
        };
        if result.is_err() {
            return Some(SparkError::BinaryArithmeticOverflow {
                value1: l.to_string(),
                symbol: symbol.to_string(),
                value2: r.to_string(),
                function_name: op.function_name().to_string(),
            });
        }
    }
    None
}
```

---

## 4.5 源码导读三：`RLike` 预编译与方言边界的诚实取舍

正则表达式最能体现跨语言语义对齐的现实成本。在 `native/spark-expr/src/predicate_funcs/rlike.rs:39-85` 中，`RLike` 在物理计划构建期就用 Rust `regex::Regex::new` 将常量模式预编译好，避免了直接调用 Arrow `regexp_is_match_scalar` 导致**每个批次重复编译正则**的严重性能退化：

```rust
#[derive(Debug)]
pub struct RLike {
    child: Arc<dyn PhysicalExpr>,
    // 仅支持常量模式
    pattern_str: String,
    // 在计划期预编译一次，跨所有 RecordBatch 复用
    pattern: Regex,
}

impl RLike {
    fn is_match<'a, S>(&self, inputs: &'a S) -> BooleanArray
    where
        &'a S: StringArrayType<'a>,
    {
        inputs
            .iter()
            .map(|v| v.map(|s| self.pattern.is_match(s)))
            .collect()
    }
}
```

但作者在结构体注释里也极其诚实地写明：Rust 的 `regex` crate 并不完全等价于 Java 的 `java.util.regex.Pattern`（例如空白字符处理、回溯特性）。因此结合第 2 章的 `SupportLevel` 机制，Comet 不会在默认配置下冒然把不兼容的正则推到 Rust 执行，而是把选择权交给安全兜底或用户显式 `allowIncompatible`。

---

## 4.6 本章小结

这一章展示了 Comet 如何在底层最耗时的两个环节兼得「极致速度」与「Spark 语义保真」：
- **原生 Parquet 扫描**：结合 Spark 侧成熟的分区/分桶规划与 Split-Mode 延迟序列化，再在 Rust 侧叠加 Page Index 积极缓存、跨文件元数据预取与 Schema/Rebase 适配器。
- **Spark 表达式库**：围绕 `Cast`、`EvalMode`、溢出快慢路径、宽精度 Decimal、浮点归一化与预编译 `RLike` 等细节逐项对齐 Spark 语义，并在无损复用 DataFusion/Arrow 向量化内核的同时绝不牺牲正确性。

扫描和单阶段计算都跑进 Rust 之后，分布式查询里最后一个、也是最重的大头就是跨节点数据重分布——**Shuffle**。下一章我们将深入 `CometShuffleManager` 与 `native/shuffle/` 的列式 Shuffle 引擎。
