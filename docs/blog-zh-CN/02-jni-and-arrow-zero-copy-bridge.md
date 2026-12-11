# 02 跨越 JVM 与 Rust 的鸿沟：JNI、Protobuf 计划传输与 Arrow C Data Interface 零拷贝

上一章我们看到，Spark Driver 已经把能加速的一整段算子打包成了一份 Protobuf 计划，并下发给了各个 Executor 节点。但真正的工程难题现在才刚刚开始：Executor 是一个运行着 Java 代码的 JVM 进程，而 DataFusion 是编译成原生机器码的 Rust 动态库（`.so` 或 `.dylib`）。

这两种语言住在完全隔离的两个内存世界里——Java 有自己的垃圾回收堆，Rust 直接操作操作系统原生内存。**JVM 怎么发号施令给 Rust？更要命的是，每秒钟几十 GB 的查询数据，怎么在两个世界之间来回传递，而不把 CPU 全浪费在内存拷贝上**？

---

## 一、前置背景知识（零门槛）

要理解跨语言桥接的精髓，先建立三个基础认知：**JNI 边界开销**、**Protobuf 序列化** 和 **Arrow C Data Interface**。

### 1. 什么是 JNI？为什么不能高频调用？

JNI（Java Native Interface）是 Java 官方提供的调用 C/C++/Rust 原生代码的桥梁。你可以把 JVM 和 Rust 想象成两座戒备森严的堡垒，JNI 就是连接两座堡垒的海关检查站。

每次 Java 通过 JNI 调一次 Rust 函数，JVM 都要做一系列安全检查：切换线程执行状态、固定内存防止 GC 移动对象、转换数据类型、捕获异常上下文。单次过海关只要几十到几百纳秒，看似极快；但如果你对 1 亿行数据 **每行调用一次 JNI**，光过海关就要消耗十几秒，算力瞬间化为乌有。

### 2. 控制流与数据流分离

正因为跨边界昂贵，高性能混合引擎都有一条铁律：**控制流和数据流彻底分开**。
- **控制流**（体积小、频率极低）：比如告诉 Rust 要执行什么查询计划、要拉取下一批数据了。这类信息用 **Protobuf** 序列化成几 KB 的字节数组，整个 Task 生命周期里只传一两次。
- **数据流**（体积巨大、频率高）：比如几千万行计算结果。绝对不能用 Protobuf 或 Java 对象逐个拷贝，必须用 **按批（Batch）零拷贝** 的方式直接共享内存指针。

### 3. 什么是 Arrow C Data Interface？

如果 Java 和 Rust 想共享同一块内存里的列式数据，它们需要一份双方都看得懂的 **内存地图**。Apache Arrow 定义了一套极其精简的 C 语言结构体标准，叫 **Arrow C Data Interface**，核心只有两个结构体：

- **ArrowSchema**：描述这张表有哪几列、每列是什么数据类型（比如 Int64、Utf8 字符串、是否可为空）。
- **ArrowArray**：不包含实际数据本身，只存放指向底层原始内存缓冲区的 **指针地址**（内存门牌号）、行数、空值数，以及一个 **释放回调函数指针**（Release Callback）。

注意这个释放回调函数：谁分配的内存，最终还是由谁的释放函数来回收。这样一来，Rust 把内存地址塞进这两个结构体里交给 Java，Java 直接拿着门牌号去读内存，读完后调用一下释放回调通知 Rust 回收——全程 **零字节数据拷贝**！

---

## 二、现有方案的痛点与竞品对比

在跨语言大数据引擎的发展史上，如何在 JVM 和原生引擎之间传数据，业界走过不少弯路：

1. **早期方案：进程间通信**（Socket / Pipe / Pickle）
   比如早期的 PySpark 或外部协进程，把数据序列化成字节流通过本地管道发给另一个进程。CPU 动辄有 50% 以上耗费在序列化、反序列化和内核态内存拷贝上。
2. **折中方案：JNI 字节数组拷贝**（`GetByteArrayElements`）
   把一批数据在 Rust 里编码成 Arrow IPC 字节流，拷贝到 JVM 的 `byte[]` 数组里，Java 再解码。虽然比跨进程快，但依然存在至少一到两次全量内存拷贝，且给 JVM GC 制造了大块临时数组。
3. **现代标准方案：同进程 JNI + Arrow C Data Interface**
   Gluten（Velox）、Auron 和 DataFusion Comet 不约而同选择了这条终极路线：把原生引擎以动态库形式直接加载进 Executor 进程内部，通过 JNI 只传递两个 64 位整数（即 `ArrowArray` 和 `ArrowSchema` 的内存地址），彻底消除数据拷贝。

对比一下几种主流实现在跨语言桥接上的细节取舍：

| 对比维度 | 原生 Spark（纯 JVM） | Apache Gluten（Velox） | Apache Auron（原 Blaze） | Apache DataFusion Comet |
| :--- | :--- | :--- | :--- | :--- |
| 计划传输协议 | 无（Java 序列化 Task） | Substrait Protobuf | 自定义 Protobuf | 自定义 Protobuf（直译 Spark 算子） |
| 数据跨界机制 | 无（全在 JVM 内） | Arrow C Data Interface（经 Velox 适配层） | Arrow C Data Interface | 原生 Arrow C Data Interface（零格式适配） |
| 执行驱动模式 | Iterator 拉取模型 | 批式 JNI 拉取 | 批式 JNI 拉取 | 同步拉取 + 异步 Tokio 驱动双模式 |
| 跨界频率控制 | 无 | 每批（如 4096 行）一次 JNI | 每批一次 JNI | 每批一次 JNI，且支持多算子融合减少边界 |

Comet 相比 Velox 有一个天然红利：DataFusion 内部本身就是 100% 标准的 Apache Arrow 内存布局，导出给 Arrow C Data Interface 几乎不需要任何格式转换；而 Velox 内部使用自研的 Velox Vector，部分复杂类型在导出到 Arrow 时偶尔需要做轻量级的结构适配。

---

## 三、核心设计原理与架构权衡

下面我们把 Comet Executor 端的一次完整跨语言执行过程画出来，看看控制流和数据流如何严丝合缝地咬合：

```text
  [ Spark Executor (JVM / Scala) ]              [ Rust Native Library (.so) ]
  
  1. Task 启动：创建 CometExecIterator
     把 Protobuf 计划字节数组通过 JNI 发给 Rust
     ─── JNI: createPlan(planBytes, inputs) ───►  2. 反序列化 Protobuf
                                                     构建 DataFusion PhysicalPlan
                                                     返回原生执行上下文句柄 (long planId)
     ◄─────────── 返回 planId (指针句柄) ──────────

  3. Spark 驱动拉取循环（每次拉一整批，例如 8192 行）：
     在堆外分配空的 ArrowArray / ArrowSchema 结构体
     只把它们的内存地址 (long arrayAddr, schemaAddr) 传下去
     ─── JNI: executePlan(planId, addrs...) ───►  4. Rust 运行 DataFusion 流水线
                                                     产出 1 个 Arrow RecordBatch (8192 行)
                                                     将底层 Buffer 指针写入 arrayAddr
     ◄─────────── 返回：成功 / 结束 / 异常 ──────────

  5. Java Arrow 零拷贝包装该内存地址为 ColumnarBatch
     交给下游 Spark 算子消费；消费完毕后触发 Release 回调
     ──────────── Release Callback ────────────►  6. Rust 安全释放该批内存引用计数
```

这套桥接设计里有四个非常讲究的工程权衡：

### 1. 批大小（Batch Size）的黄金平衡点

每次 JNI 调用只拉取 1 批（Batch）数据，那 1 批设多大合适？默认通常在 **8192 行** 左右。
- **设得太小**（比如 128 行）：JNI 过海关的次数暴增，而且每批太短，CPU 向量指令还没热身就结束了。
- **设得太大**（比如 100 万行）：单批数据撑爆 CPU 的 L2/L3 缓存，内存访问频繁掉进慢速主存，而且容易导致并发 Task 瞬间峰值内存飙高引发 OOM。

### 2. 双向通道：当原生算子的输入来自 Spark 时

如果一个原生聚合算子上面是 Comet，但它的输入偏偏来自一个没被下推的 Spark 算子（比如读了一张老旧格式的表），怎么办？Comet 在 Rust 里放了一个特殊的占位算子叫 **ScanExec**（JVM 回调输入源）。当 Rust 执行需要数据时，会反过来通过 JNI 回调 Java 端的迭代器，让 Java 把一批列式数据通过 Arrow C Data Interface 零拷贝 **推** 进 Rust。这让 Comet 可以在物理计划树的任意中间段落独立加速，而不必强求从叶子节点开始。

### 3. 异常传播与安全性防线

在 C++ 原生扩展里，一旦发生空指针解引用或数组越界，整个 JVM Executor 进程会直接 Segfault 崩溃退出，连报错堆栈都很难抓全。Comet 依托 Rust 的内存安全特性和 Panic 捕获机制：在每个 JNI 入口的最外层都包裹了 `catch_unwind`，哪怕 Rust 内部发生意外 Panic 或业务异常（如除以零、溢出报错），也会被安全拦截并转换成标准的 Java 异常（`CometNativeException`）抛回给 Spark，绝不轻易炸毁整个 Executor 进程。

### 4. JNI 类与方法 ID 缓存

JNI 每次按字符串名字查找 Java 类和方法（`FindClass` / `GetMethodID`）非常耗时。Comet 在动态库初始化加载阶段，就把所有高频回调的 Java 类和方法 ID 一次性查好并全局缓存下来，避免在热路径上做任何反射式查找。

---

## 四、性能收益与适用边界

通过 **Protobuf 一次下发 + Arrow C Data Interface 零拷贝按批拉取**，Comet 把跨语言桥接的开销压低到了几乎可以忽略的水平：在典型的 8192 行批大小下，跨 JNI 传递一批几 MB 的数据，耗时仅在微秒级别，占总查询时间往往不到 1%。

但也必须认清跨语言边界的硬约束：
- **指针零拷贝不等于列行零转换**：只有当上下游都是列式（例如 Comet 交给 Spark 的 Arrow 消费者，或 Comet 原生 Shuffle 接管）时，才真正是零拷贝。如果下游是传统 Spark 行式算子，Java 拿到零拷贝的 Arrow Batch 后，依然要在 JVM 里执行一次 **ColumnarToRow** 遍历转换，这部分成本是省不掉的。
- **字符串切片的偏移量陷阱**：Arrow 里的子切片（Slice）为了零拷贝往往只修改逻辑偏移量而不移动底层数组，但 Spark 某些旧版 Arrow 导入代码对非零偏移支持不佳，Comet 在导出边界有时需要做一次轻量级的偏移归零处理以防踩坑。

---

## 五、下一步看源码

理解了 JNI、Protobuf 与 Arrow C Data Interface 如何打通 JVM 与 Rust 后，你可以前往配套源码指南的 [第 1 章：JNI 桥接与双模式执行循环](../study-guide/01-architecture-spark-to-native-bridge.md) 和 [第 3 章：Arrow FFI 零拷贝实现](../study-guide/03-arrow-ffi-zero-copy-and-memory-management.md)，亲眼看看 `FFI_ArrowArray` 与 `NativeUtil` 是如何安全交换内存指针的。
