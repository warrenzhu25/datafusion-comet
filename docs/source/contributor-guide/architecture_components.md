<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Comet Architecture & Component Guide

This guide provides an architectural overview of Apache DataFusion Comet, detailing each major component, its main functions and interfaces, how to modify them, and an end-to-end example of a cross-component change.

---

## 1. High-Level Architecture

Comet accelerates Apache Spark SQL by replacing Spark physical operators with native implementations powered by Apache DataFusion. 

The system operates across two main environments: the **JVM** (where Spark plans queries and manages distributed execution) and the **Native Runtime** (where Rust and DataFusion execute columnar data processing).

```
+-----------------------------------------------------------------------+
|                             JVM (Spark)                               |
|                                                                       |
|  +-----------------------+         +-------------------------------+  |
|  | Spark Physical Plan   | ------> | CometExecRule / ScanRule      |  |
|  +-----------------------+         +-------------------------------+  |
|                                                    |                  |
|                                                    v                  |
|                                    +-------------------------------+  |
|                                    | CometNativeExec (Protobuf)    |  |
|                                    +-------------------------------+  |
+----------------------------------------------------|------------------+
                                                     | JNI / FFI
+----------------------------------------------------v------------------+
|                        Native Runtime (Rust / DataFusion)             |
|                                                                       |
|  +-----------------------+         +-------------------------------+  |
|  | PhysicalPlanner (Rust)| ------> | DataFusion ExecutionPlan      |  |
|  +-----------------------+         +-------------------------------+  |
|                                                    |                  |
|                                                    v                  |
|                                    +-------------------------------+  |
|                                    | Tokio Worker Threads (Exec)   |  |
|                                    +-------------------------------+  |
+-----------------------------------------------------------------------+
```

---

## 2. Component Breakdown

Comet is organized into several key modules, each with specific responsibilities and interfaces.

### 2.1 Spark Extension & Planning Layer (`spark` module)

This layer integrates with Spark's lifecycle to intercept query plans and transform them into Comet plans.

- **Main Function**: Hook into Spark's optimization and planning phases to replace supported Spark operators with Comet equivalents.
- **Key Components**:
  - `CometPlugin`: Registered via `spark.plugins`. Initializes Comet and updates `SparkConf`.
  - `CometSparkSessionExtensions`: Registered with Spark's extension API to inject optimization rules.
  - `CometScanRule`: Replaces Parquet scans (`FileSourceScanExec` / `BatchScanExec`) with native columnar readers.
  - `CometExecRule`: Traverses physical plans bottom-up to replace operators (e.g., `ProjectExec` -> `CometProjectExec`).
- **Interfaces**:
  - Spark's `org.apache.spark.sql.catalyst.rules.Rule[SparkPlan]`.
  - `CometOperatorSerde`: Protocol for defining how a Spark operator converts to Protobuf.

### 2.2 JVM Execution Boundary (`spark` module)

When a query executes, this layer bridges the JVM task execution with the native Rust engine.

- **Main Function**: Manage the JNI lifecycle, serialize plans, and handle data transfer between JVM and Native.
- **Key Components**:
  - `CometNativeExec`: A Spark `SparkPlan` that encapsulates a contiguous block of native operators.
  - `CometExecIterator`: Iterates over input partitions, invoking native execution.
  - `Native`: The Java JNI wrapper class (`org.apache.comet.Native`) defining `createPlan`, `executePlan`, etc.
- **Interfaces**:
  - Spark's `SparkPlan` and `RDD`.
  - JNI static methods in Java matching C-ABI endpoints in Rust.

### 2.3 Serialization Layer (`native/proto`)

Defines the structural contract between JVM planning and Rust execution.

- **Main Function**: Provide a language-agnostic representation of physical operators and expressions.
- **Key Files**: `operator.proto`, `expr.proto`.
- **Interfaces**: Protocol Buffer message definitions.

### 2.4 Native Execution Engine (`native` module)

The core computational engine written in Rust.

- **Main Function**: Receive Protobuf plans, translate them to DataFusion physical plans, and execute them on Tokio worker threads.
- **Key Components**:
  - `jni_api.rs` / `lib.rs`: JNI entry points exported to the JVM.
  - `PhysicalPlanner` (`planner.rs`): Converts Protobuf `Operator` messages into DataFusion `ExecutionPlan`s.
  - Operators (`operators/`): Custom DataFusion operators tailored for Spark compatibility (e.g., `CometScanExec`, `ExpandExec`).
  - Expressions (`expressions/`): Custom scalar and aggregate expressions matching Spark semantics.
- **Interfaces**:
  - JNI C-ABI.
  - DataFusion's `ExecutionPlan`, `PhysicalExpr`, and `Accumulator` traits.

### 2.5 Shuffle Management (`spark` & `native` modules)

Optimizes data exchange across cluster nodes.

- **Main Function**: Replace Spark's shuffle writes and reads with Arrow IPC columnar formatting.
- **Key Components**:
  - `CometShuffleManager`: Integrates with Spark shuffle subsystem.
  - Shuffle Writers (`ShuffleWriter` in Rust/JVM): Writes Arrow IPC batches to disk.
  - Shuffle Readers (`CometBlockStoreShuffleReader`): Reads and decodes IPC batches.
- **Interfaces**:
  - Spark's `ShuffleManager`, `ShuffleWriter`, and `ShuffleReader`.

### 2.6 Common & Configuration (`common` & `conf` modules)

Shared utilities across driver and executors.

- **Main Function**: Define user-facing configurations and internal constants.
- **Key Components**: `CometConf`.
- **Interfaces**: Spark's `ConfigEntry`.

---

## 3. How to Change Each Component

When contributing to Comet, your workflow depends on which layer you are modifying.

### 3.1 Modifying Planning or Adding Operators (`spark`)
- **Action**: Implement a new `CometOperatorSerde` or modify existing rules in `CometExecRule.scala`.
- **Validation**: Run JVM unit tests to ensure plan transformation succeeds without unexpected fallbacks.
- **Reference**: See [Adding a New Operator](adding_a_new_operator.md).

### 3.2 Modifying Serialization (`native/proto`)
- **Action**: Edit `.proto` files to add new fields or messages.
- **Build Step**: Run `make` from the root to regenerate Java and Rust bindings via `prost` and `protoc`.
- **Caution**: Ensure backwards compatibility if modifying existing message fields.

### 3.3 Modifying Native Execution (`native`)
- **Action**: Edit Rust code in `native/core`.
- **Build Step**: Run `make core` or `cd native && cargo build` to recompile `libcomet.so` / `libcomet.dylib`.
- **Testing**: Run `cargo test` for pure Rust unit tests, or JVM integration tests after building the native library.

### 3.4 Modifying Configuration (`common`)
- **Action**: Add or modify `ConfigEntry` definitions in `CometConf.scala`.
- **Build Step**: Run `make` to automatically update configuration documentation in `docs/source/user-guide/latest/configs.md`.

---

## 4. End-to-End Example: Adding a Feature Flag to an Operator

To illustrate how components interact, here is a concrete example of adding a new configuration flag that controls a specific behavior in the native `Filter` operator.

### Step 1: Define Configuration (`common`)
In `common/src/main/scala/org/apache/comet/CometConf.scala`:
```scala
val COMET_EXEC_FILTER_DEBUG_MODE: ConfigEntry[Boolean] =
  conf("spark.comet.exec.filter.debugMode")
    .doc("Enable debug mode for native filter execution")
    .booleanConf
    .createWithDefault(false)
```

### Step 2: Update Protobuf Contract (`native/proto`)
In `native/proto/src/proto/operator.proto`, add the field to the `Filter` message:
```proto
message Filter {
  spark.spark_expression.Expr predicate = 1;
  bool debug_mode = 2; // New field
}
```
*Run `make` to regenerate bindings.*

### Step 3: Pass Config from JVM (`spark`)
In `spark/src/main/scala/org/apache/comet/serde/operator/CometFilterExec.scala`, read the config and populate the builder:
```scala
override def convert(
    op: FilterExec,
    builder: Operator.Builder,
    childOp: OperatorOuterClass.Operator*): Option[OperatorOuterClass.Operator] = {
  val cond = exprToProto(op.condition, op.child.output)
  
  if (cond.isDefined && childOp.nonEmpty) {
    // Read configuration from SQLConf
    val debugMode = CometConf.COMET_EXEC_FILTER_DEBUG_MODE.get()
    
    val filterBuilder = OperatorOuterClass.Filter
      .newBuilder()
      .setPredicate(cond.get)
      .setDebugMode(debugMode) // Set protobuf field
      
    Some(builder.setFilter(filterBuilder).build())
  } else {
    withInfo(op, op.condition, op.child)
    None
  }
}
```

### Step 4: Consume in Native Planner (`native`)
In `native/core/src/execution/planner.rs`, unpack the field during deserialization:
```rust
match op.op_struct.as_ref() {
    Some(OpStruct::Filter(filter)) => {
        let predicate = self.create_expr(filter.predicate.as_ref().unwrap(), &input_schema)?;
        let debug_mode = filter.debug_mode; // Read from proto
        
        // Pass to operator constructor
        Ok(Arc::new(CometFilterExec::try_new(
            predicate,
            children[0].clone(),
            debug_mode,
        )?))
    }
    // ...
}
```

### Step 5: Implement Behavior in Native Operator (`native`)
In the Rust operator implementation (e.g., `native/core/src/execution/operators/filter.rs`):
```rust
pub struct CometFilterExec {
    predicate: Arc<dyn PhysicalExpr>,
    input: Arc<dyn ExecutionPlan>,
    debug_mode: bool, // Store state
}

impl CometFilterExec {
    pub fn try_new(
        predicate: Arc<dyn PhysicalExpr>,
        input: Arc<dyn ExecutionPlan>,
        debug_mode: bool,
    ) -> Result<Self, DataFusionError> {
        Ok(Self { predicate, input, debug_mode })
    }
}

impl ExecutionPlan for CometFilterExec {
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        if self.debug_mode {
            log::info!("Executing filter in debug mode for partition {}", partition);
        }
        // ... regular execution logic ...
    }
}
```

### Step 6: Verify Change
Run `make test` to confirm compilation across all boundaries, and verify behavior using integration tests or manual execution with `spark.comet.exec.filter.debugMode=true`.
