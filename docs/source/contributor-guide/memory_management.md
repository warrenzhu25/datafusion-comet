# Apache DataFusion Comet: Comprehensive Memory Management Guide

Apache DataFusion Comet accelerates Apache Spark SQL queries by delegating execution to a native Rust engine powered by Apache Arrow and DataFusion. Because Comet bridges the Java Virtual Machine (JVM) and a native OS execution environment, memory management must rigorously coordinate across Spark's internal memory manager, JVM heap, off-heap YARN/Kubernetes containers, and native Rust allocations.

This guide provides an exhaustive technical breakdown of how Comet manages on-heap, off-heap, and native memory across both query execution and shuffle operations.

---

## 1. Architectural Overview

Memory in Comet is categorized into two primary functional domains:
1. **Execution Memory**: Used by native DataFusion operators (e.g., Aggregations, Joins, Sorts, Window functions) during active query evaluation.
2. **Shuffle Memory**: Used for buffering, sorting, partitioning, and serializing shuffle data before spilling to disk or transmitting over the network.

How Comet acquires, tracks, and limits this memory depends entirely on whether Spark is configured for **Off-Heap** or **On-Heap** memory management (`spark.memory.offHeap.enabled`).

```
                   ┌────────────────────────────────────────────────┐
                   │             Spark TaskMemoryManager            │
                   └───────┬────────────────────────────────┬───────┘
                           │ (Off-Heap Enabled)             │ (On-Heap / Default)
                           ▼                                ▼
            ┌──────────────────────────────┐ ┌──────────────────────────────┐
            │   Unified Memory Management  │ │  Separate Overhead Container │
            └──────┬────────────────┬──────┘ └──────┬────────────────┬──────┘
                   │                │               │                │
                   ▼                ▼               ▼                ▼
              Execution:         Shuffle:      Execution:         Shuffle:
            JNI Bridge to     Unified Allocator DataFusion Pools Bounded Allocator
           TaskMemoryManager                    (Task-Shared)    (Unsafe Memory)
```

---

## 2. Memory Management Modes

### Mode A: Off-Heap Mode (Unified Management)
**Configuration**: `spark.memory.offHeap.enabled = true`

When Spark's off-heap memory mode is enabled, Comet integrates directly into Spark's unified memory management system.

* **Execution Memory**: Comet native execution delegates allocation requests to Spark's `TaskMemoryManager` via a JNI bridge (`CometTaskMemoryManager`). When native Rust operators (via DataFusion) require memory, they acquire it from Spark's off-heap pool.
  * The total available pool size is derived from `spark.memory.offHeap.size` scaled by `spark.comet.exec.memoryPool.fraction` (default: `1.0`).
  * Available pool strategies (`spark.comet.exec.memoryPool`) include `fair_unified` (default) and `greedy_unified`.
* **Shuffle Memory**: Comet uses the `CometUnifiedShuffleMemoryAllocator`. This allocator requests off-heap memory pages directly from Spark's `TaskMemoryManager`, ensuring unified accounting between Spark JVM operators and Comet columnar shuffle.

> [!NOTE]  
> **Spilling Limitations**: Currently, native memory consumers do not support cooperative spilling triggered by Spark. If a JVM operator requests memory and the system is full, Spark cannot ask Comet native operators to spill (the JNI consumer returns `0` on spill requests). However, native operators will independently spill to disk when they reach their own DataFusion memory limits.

---

### Mode B: On-Heap Mode (Separate Overhead)
**Configuration**: `spark.memory.offHeap.enabled = false` (Default)

When Spark runs in on-heap mode, Spark execution memory is restricted to the JVM heap. Because native Rust code cannot allocate execution buffers on the JVM heap, Comet must allocate native OS memory separately.

* **Execution Memory**: Comet allocates native memory outside of Spark's awareness, relying on the container's off-heap YARN/Kubernetes memory overhead.
  * Configured via `spark.comet.memoryOverhead` (default: `1024 MiB`).
  * Comet divides this overhead across tasks running on the executor:  
    $$\text{Memory Limit Per Task} = \text{Memory Overhead} \times \left(\frac{\text{Cores Per Task}}{\text{Total Executor Cores}}\right)$$
  * Managed internally by DataFusion memory pools configured via `spark.comet.exec.onHeap.memoryPool` (default: `greedy_task_shared`).
* **Shuffle Memory**: Comet uses the `CometBoundedShuffleMemoryAllocator`. This singleton allocator bypasses Spark's memory manager and allocates native off-heap memory directly via Unsafe memory APIs (`UnsafeMemoryAllocator`).
  * The shuffle allocator is bounded by `spark.comet.columnar.shuffle.memory.factor` (default: `1.0`) times the configured memory overhead.
  * It maintains an internal page table (up to 8,192 pages) to track and prevent out-of-memory conditions.

---

## 3. Native Memory Pools (Rust / DataFusion)

Within the native Rust engine, memory tracking is handled by Apache DataFusion `MemoryPool` implementations. Comet extends these with custom wrappers to manage concurrency and Spark integration:

1. **Unified Pools (`CometFairMemoryPool`, `CometUnifiedMemoryPool`)**: Used in Off-Heap mode. These pools track reservations in Rust and synchronize with Spark's JVM `CometTaskMemoryManager` over JNI.
2. **Task-Shared Pools (`PerTaskMemoryPool`)**: Used in On-Heap mode. When multiple query plans execute concurrently within the same Spark task (e.g., subqueries or broadcast joins), Comet shares the task's memory limit across all plans to prevent artificial starvation or over-allocation.
3. **Spill Management**: When a memory pool reaches capacity, DataFusion operators (e.g., Sort, HashAgg) trigger spills. Comet configures DataFusion's `DiskManager` with the exact local temporary directories assigned to the Spark executor (`SparkEnv.get.blockManager.getLocalDiskDirs`), ensuring spilled data is cleaned up alongside Spark tasks.

---

## 4. Comparative Shuffle Memory Utilization

Comet supports two distinct shuffle implementations: **JVM Columnar Shuffle** (`jvm`) and **Native Shuffle** (`native`). Both output standard Spark shuffle files but manage internal buffering differently.

```
┌───────────────────────────────────────────────────────────────────┐
│                JVM Columnar Shuffle (jvm Mode)                    │
├─────────────────────────────────┬─────────────────────────────────┤
│         Memory Buffers          │          Pointer Array          │
│ ┌─────────────────────────────┐ │ ┌─────────────────────────────┐ │
│ │ Page 0 (Unsafe Memory)      │ │ │ Encoded [Page, Offset, Part]│ │
│ ├─────────────────────────────┤ │ ├─────────────────────────────┤ │
│ │ Page 1 (Unsafe Memory)      │ │ │ Encoded [Page, Offset, Part]│ │
│ └─────────────────────────────┘ │ └─────────────────────────────┘ │
└─────────────────────────────────┴─────────────────────────────────┘
                                  │ Spills when full
                                  ▼
                    ┌──────────────────────────┐
                    │ Native Sorter (via JNI)  │
                    └─────────────┬────────────┘
                                  │ Merged by UnsafeShuffleWriter
                                  ▼
                    ┌──────────────────────────┐
                    │ Final Shuffle Data/Index │
                    └──────────────────────────┘
```

```
┌───────────────────────────────────────────────────────────────────┐
│                  Native Shuffle (native Mode)                     │
├─────────────────────────────────┬─────────────────────────────────┤
│        Buffered Batches         │       Partition Indices         │
│ ┌─────────────────────────────┐ │ ┌─────────────────────────────┐ │
│ │ RecordBatch 0 (Arrow IPC)   │ │ │ Part 0: [(BatchIdx, RowIdx)]│ │
│ ├─────────────────────────────┤ │ ├─────────────────────────────┤ │
│ │ RecordBatch 1 (Arrow IPC)   │ │ │ Part 1: [(BatchIdx, RowIdx)]│ │
│ └─────────────────────────────┘ │ └─────────────────────────────┘ │
└─────────────────────────────────┴─────────────────────────────────┘
                                  │ Spills when pool is full
                                  ▼
                    ┌──────────────────────────┐
                    │ Interleave & Compress    │
                    └─────────────┬────────────┘
                                  │ OS Zero-Copy (sendfile)
                                  ▼
                    ┌──────────────────────────┐
                    │ Final Shuffle Data/Index │
                    └──────────────────────────┘
```

### Summary Comparison

| Feature | JVM Columnar Shuffle (`jvm`) | Native Shuffle (`native`) |
| :--- | :--- | :--- |
| **Primary Memory Pool** | `CometShuffleMemoryAllocator` | DataFusion `MemoryPool` |
| **Data Storage Format** | Binary serialized rows in 1MB pages | Intact Arrow `RecordBatch`es |
| **Sorting Mechanism** | Pointers sorted via JNI C++ Sorter | No sort; routes via `(BatchIdx, RowIdx)` |
| **Spill Unit** | Single sorted spill file containing all partitions | Independent spill files per partition |
| **Final Merge Overhead** | Multi-way merge-sort across spill files | Sequential concatenation (OS Zero-Copy) |

---

## 5. Interaction with Total Memory Manager

How shuffle memory interacts with the overarching memory authority depends on the execution configuration:

```
=== OFF-HEAP MODE ===
Spark TaskMemoryManager (JVM)
  ├── JVM Columnar Shuffle ──► CometUnifiedShuffleMemoryAllocator (Direct Consumer)
  └── Native Shuffle       ──► CometUnifiedMemoryPool ──► JNI Bridge (acquireMemory)

=== ON-HEAP MODE ===
Container Memory Overhead Budget
  ├── JVM Columnar Shuffle ──► CometBoundedShuffleMemoryAllocator (Unsafe Memory Singleton)
  └── Native Shuffle       ──► DataFusion PerTaskMemoryPool (Sized by task overhead limit)
```

* **In Off-Heap Mode**: Spark's `TaskMemoryManager` accounts for every byte of shuffle memory in real-time, regardless of whether the shuffle executes in Java or native Rust.
* **In On-Heap Mode**: Shuffle memory is entirely decoupled from Spark's memory manager. JVM Columnar Shuffle relies on a singleton Unsafe memory pool bounded by `spark.comet.memoryOverhead`, while Native Shuffle relies on DataFusion task-shared memory pools.

---

## 6. Spilling Architecture & Limitations

### Why Native Execution Does Not Support Spark-Triggered Spilling
Currently, when Spark experiences JVM memory pressure, it calls `spill()` on registered memory consumers. For Comet's `NativeMemoryConsumer`, this returns `0`.

**Core Technical Reasons**:
1. **Synchronous vs. Asynchronous Model**: Spark calls `spill()` synchronously on a JVM thread. DataFusion operators execute asynchronously across Tokio worker threads. Forcing a Tokio future to pause and spill from an arbitrary JVM thread across FFI boundaries is architecturally complex.
2. **Passive Memory Pool Accounting**: DataFusion's `MemoryPool` is an accounting ledger. It tracks byte reservations but does not maintain references to the active execution operators. Operators only check for memory pressure when they actively request memory (`try_grow`).

### Architectural Blueprint for Cooperative Spilling
To achieve fully dynamic, bi-directional cooperative spilling, Comet can implement the following 4-phase architectural design:

```
┌────────────────────────────────────────────────────────────────────────┐
│                           Spark JVM Thread                             │
│           TaskMemoryManager.acquireExecutionMemory(size)               │
└──────────────────────────────────┬─────────────────────────────────────┘
                                   │ 1. JNI call: NativeMemoryConsumer.spill(size)
                                   ▼
┌────────────────────────────────────────────────────────────────────────┐
│                   Comet JNI Bridge / Spill Manager                     │
│  [Registry of Active Operators] ──► Identifies largest consumer        │
└──────────────────────────────────┬─────────────────────────────────────┘
                                   │ 2. Sets atomic flag & blocks on channel
                                   ▼ (Async Barrier)
┌────────────────────────────────────────────────────────────────────────┐
│                    Tokio Worker Thread (DataFusion)                    │
│  Operator Execution Loop (e.g., HashAgg, Sort)                         │
│    ├── 3. Checks atomic SPILL_REQUESTED flag during batch processing   │
│    ├── 4. Pauses processing, serializes buffers to disk                │
│    └── 5. Frees memory & notifies JNI channel                          │
└──────────────────────────────────┬─────────────────────────────────────┘
                                   │ 6. Channel unblocks JNI bridge
                                   ▼
┌────────────────────────────────────────────────────────────────────────┐
│                           Spark JVM Thread                             │
│           Returns freed bytes to Spark TaskMemoryManager               │
└────────────────────────────────────────────────────────────────────────┘
```

1. **`Spillable` Trait & Registry**: Define an active consumer trait in Rust and register all memory-heavy DataFusion operators with a central `CometSpillManager`.
2. **Blocking Async Barrier**: When Spark calls `spill()`, the JNI bridge invokes `CometSpillManager::request_spill()` and blocks on a Tokio `oneshot::channel` until the native spill completes.
3. **Cooperative Checkpoints**: DataFusion operators inspect an atomic `SPILL_REQUESTED` flag during their execution loops (e.g., between processing Arrow batches). If set, they voluntarily suspend ingestion, spill to disk, release memory, and notify the JNI channel.

---

## 7. Advanced Blueprint: Dynamic Off-Heap Sizing via JMX & RSS Monitoring (The Gluten Pattern)

An alternative, highly sophisticated architectural pathway to achieve dynamic memory management without user configuration is inspired by Apache Gluten's `DynamicOffHeapSizingMemoryTarget`. This approach treats JVM heap and native off-heap memory as a single unified pool governed entirely by `spark.executor.memory`.

```
┌────────────────────────────────────────────────────────────────────────┐
│                     Total Container Memory Budget                      │
│             (Governed by spark.executor.memory + Overhead)             │
└──────────────────────────────────┬─────────────────────────────────────┘
                                   │
       ┌───────────────────────────┴───────────────────────────┐
       ▼                                                       ▼
┌──────────────────────────────┐        ┌──────────────────────────────┐
│      JVM On-Heap Memory      │        │  Native Off-Heap Execution   │
│    (Active Java Execution)   │        │  (DataFusion / Arrow Buffers)│
└──────────────┬───────────────┘        └──────────────┬───────────────┘
               ▲                                       │ 1. borrow(size)
               │ 3. Forcible GC Shrink                 ▼
┌──────────────┴───────────────────────────────────────┴───────────────┐
│               Comet Dynamic Sizing Intercept (JNI)                   │
│   • Monitors /proc/self/status for Resident Set Size (VmRSS)         │
│   • Lowers HotSpot Diagnostic Min/MaxHeapFreeRatio via JMX           │
│   • Triggers synchronous System.gc() to uncommit OS pages            │
└──────────────────────────────────────────────────────────────────────┘
```

### A. Operating Principles
1. **Background RSS Monitoring**: A background daemon thread periodically inspects `/proc/self/status` to capture the exact Resident Set Size (`VmRSS`). It calculates untracked overhead (e.g., third-party JNI buffers, JVM metadata) in real time.
2. **Allocation Intercept (`borrow`)**: When a native DataFusion operator requests memory, the JNI bridge delegates to Spark's memory manager while monitoring total process memory.
3. **Forcible JVM Heap Shrinking via JMX**: Vanilla JVMs are notoriously reluctant to return uncommitted heap memory back to the OS resident set. When native allocations push total process memory near the container ceiling, the interceptor uses HotSpot JMX reflection (`HotSpotDiagnosticMXBean`) to dynamically tighten `-XX:MaxHeapFreeRatio` and `-XX:MinHeapFreeRatio` to ~10%.
4. **Synchronous Uncommitting**: It invokes a synchronous `System.gc()` retry loop. The tightened free-ratio flags force HotSpot to uncommit freed heap pages and return them to the OS resident set (RSS). Physical RAM is immediately freed for native Rust allocations.
5. **Flag Restoration**: Once the native memory is secured, HotSpot free-ratio flags are restored to their original values (e.g., 70%) so the JVM can expand normally during subsequent Java operations.

### B. Tradeoffs for Comet
* **Pros**: Completely eliminates the need for `spark.comet.memoryOverhead` or `spark.memory.offHeap.size`. Functions flawlessly on vanilla Spark without modifying Spark's internal memory manager.
* **Cons**: Requires JDK 9+ (JDK 8 lacks dynamic JMX flag manipulation). Relies heavily on synchronous Garbage Collection, which can introduce execution pauses during heavy memory rebalancing.

---

## 8. Complete Configuration Reference

| Configuration | Default | Description |
| :--- | :--- | :--- |
| `spark.comet.memoryOverhead` | `1024` (MiB) | Additional native memory allocated per executor for Comet when running in on-heap mode. |
| `spark.comet.exec.memoryPool` | `fair_unified` | Off-heap memory pool type (`fair_unified` or `greedy_unified`). Delegates to Spark's `TaskMemoryManager`. |
| `spark.comet.exec.memoryPool.fraction` | `1.0` | Fraction of Spark's off-heap memory available to Comet native execution. |
| `spark.comet.exec.onHeap.memoryPool` | `greedy_task_shared` | On-heap native memory pool type (`greedy`, `fair_spill`, `greedy_task_shared`, `fair_spill_task_shared`, `unbounded`, etc.). |
| `spark.comet.columnar.shuffle.memory.factor` | `1.0` | Fraction of Comet memory overhead allocated for columnar shuffle when running in on-heap mode. |
| `spark.comet.columnar.shuffle.spill.threshold`| `2147483647` | Number of rows buffered in memory before forcing a shuffle spill file to disk. |
| `spark.comet.debug.memory` | `false` | Enables detailed logging of all native memory pool allocations and releases for debugging. |
