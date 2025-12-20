---
name: DF-native plan execution
overview: Implement a DataFusion-backed async execution path that compiles `DeclarativePlanNode` into mostly-native DataFusion execution plans, using custom physical operators only where required (KDFs, file listing, schema query). Keep the existing synchronous executor/driver for sync engines.
todos:
  - id: df_feature_gate
    content: Add feature-gated DataFusion dependency and `plans/df_executor` module scaffold, ensuring sync builds are unaffected.
    status: completed
  - id: add_async_driver
    content: Implement `ResultsStreamDriver` (or `results_stream`) returning `Stream<Item=DeltaResult<FilteredEngineData>>`, mirroring Results/Drop sink semantics.
    status: completed
    dependencies:
      - df_feature_gate
  - id: df_executor_api
    content: Implement `DataFusionPlanExecutor::execute_to_stream(plan) -> SendableRecordBatchStream` including Session/TaskContext management.
    status: completed
    dependencies:
      - df_feature_gate
  - id: expr_lowering
    content: Implement kernel expression/predicate -> DataFusion `Expr` translation, including lowering `Opaque` ops as DF function calls by name.
    status: completed
    dependencies:
      - df_executor_api
  - id: native_scan_lowering
    content: Lower `ScanNode` to native DF Parquet/NDJSON scans with object_store path handling and schema alignment.
    status: completed
    dependencies:
      - df_executor_api
  - id: native_filter_project
    content: Lower `FilterByExpression` to `FilterExec` and `SelectNode` to `ProjectionExec` using the expr lowering.
    status: completed
    dependencies:
      - expr_lowering
      - native_scan_lowering
  - id: kdf_exec_nodes
    content: Implement `KdfFilterExec` and `ConsumeKdfExec` with per-KDF partitioning policy (mutating single-partition vs parallel-safe).
    status: in_progress
    dependencies:
      - df_executor_api
      - native_filter_project
  - id: file_listing_exec
    content: Implement DF-object_store-backed `FileListingExec` that outputs batches of (path,size,modificationTime) and guarantees deterministic ordering.
    status: pending
    dependencies:
      - df_executor_api
  - id: schema_query_exec
    content: Implement `SchemaQueryExec` that reads parquet footer/metadata and stores schema in node state; ensure idempotence under potential retries.
    status: pending
    dependencies:
      - df_executor_api
  - id: parse_json_first_non_null
    content: "Implement `ParseJsonNode` and `FirstNonNullNode` lowering: prefer DF-native functions/aggregates; add minimal custom exec only if required."
    status: pending
    dependencies:
      - expr_lowering
      - df_executor_api
  - id: equivalence_tests
    content: Add async tests comparing DF path vs sync path for representative state machine plans; include partitioning tests (CheckpointDedup parallel-safe, AddRemoveDedup single-partition).
    status: pending
    dependencies:
      - add_async_driver
      - kdf_exec_nodes
      - native_filter_project
      - file_listing_exec
      - schema_query_exec
      - parse_json_first_non_null
---

# DataFusion-native execution for `DeclarativePlanNode` (dual drivers)

## Goals

- **Primary**: Let DataFusion execute Kernel plans by compiling `DeclarativePlanNode` into DataFusion plans, using **native DataFusion operators whenever possible**.
- **Secondary**: Preserve the existing synchronous execution stack (`DeclarativePlanExecutor` + `ResultsDriver`) for `DefaultEngine`/sync usage.
- **Correctness**: Maintain semantics for state machines, sink handling (Results vs Drop), and KDF behavior (some stateful/single-threaded, some parallel-safe like `CheckpointDedup`).

## Non-goals (phase 1)

- Full SQL parsing / DF logical plan generation from user SQL.
- Perfect pushdown/optimization parity with future DF enhancements.
- Parallel execution for stateful KDFs (we’ll enforce single partition where required).

## High-level architecture

- Keep state machines + sink semantics as-is.
- Add a **DataFusion executor** that compiles `DeclarativePlanNode` to DataFusion `ExecutionPlan` and runs it.
- Provide two drivers:
  - **Sync**: existing `ResultsDriver` + `DeclarativePlanExecutor` (unchanged)
  - **Async**: new `ResultsStreamDriver` that returns `Stream<Item = DeltaResult<FilteredEngineData>>` and uses the DataFusion executor
```mermaid
flowchart TD
  SM[StateMachine] -->|get_plan| Plan[DeclarativePlanNode]
  Plan -->|compile| DFPlan[DataFusion_ExecutionPlan]
  DFPlan -->|execute| DFStream[RecordBatchStream]
  DFStream -->|Results_sink| Yield[Yield_FilteredEngineData]
  DFStream -->|Drop_sink| Drain[Drain_for_side_effects]
  Yield -->|advance(plan)| SM
  Drain -->|advance(plan)| SM
```


## Plan lowering map (maximize native DataFusion)

### Leaf

- **`ScanNode`**
  - Parquet -> native DataFusion parquet scan (datasource / `ParquetExec`)
  - JSON -> native DataFusion ndjson scan (datasource / `NdJsonExec`)
- **`FileListingNode`** -> custom physical node backed by **DataFusion `object_store`** listing (not kernel `StorageHandler`)
- **`SchemaQueryNode`** -> custom physical node that reads parquet footer/metadata and stores schema in node state (no output rows)

### Unary

- **`FilterByExpression`** -> native DataFusion `FilterExec` by translating kernel expressions to DataFusion `Expr`
- **`SelectNode`** -> native DataFusion `ProjectionExec` by translating kernel expressions to DataFusion `Expr`
- **`ParseJsonNode`**
  - Prefer native DF JSON functions in your DF version
  - Else: register a DF scalar UDF (still DF-native; no kernel `json_handler`)
- **`FirstNonNullNode`**
  - Prefer native DF aggregates (e.g. `first_value`-style) if supported
  - Else: minimal custom physical op that emits a single batch
- **`FilterByKDF` / `ConsumeByKDF`** -> custom physical operators (batch/stateful operators)

### Sink

- `SinkType::Results` -> DataFusion plan output streamed to caller
- `SinkType::Drop` -> DataFusion plan drained to completion to trigger side effects

## KDF execution + parallelism policy

### Classification

Add a lightweight policy helper:

- `MutatingSingleThreaded`: enforce `SinglePartition` input distribution
- `ParallelSafe`: allow multi-partition execution

Initial mapping:

- `FilterKdfState::AddRemoveDedup` -> `MutatingSingleThreaded`
- `FilterKdfState::CheckpointDedup` -> `ParallelSafe`
- `ConsumerKdfState::*` -> `MutatingSingleThreaded` (default)

### Implementation

- `KdfFilterExec`: clones KDF state per partition; applies mask; physically filters `RecordBatch`
- `ConsumeKdfExec`: applies consumer state; supports early break; typically single-partition

## Expression translation

Implement `kernel_expr_to_df_expr` for:

- literals, columns (including nested column paths)
- predicates: `and/or/not`, comparisons, `distinct`, `in`, `is_null`
- expressions: arithmetic `+ - * /`, `coalesce`, `to_json`
- opaque ops: **lower as DF-known function calls by `op.name()`**, relying on DF registry

## Output/selection vectors

DataFusion filtering is physical; DF path wraps emitted `RecordBatch` in `FilteredEngineData` with selection vector = all true.

## Incremental delivery (reduce risk)

### Phase 1 (MVP)

- Feature-gated DF executor module
- Native `ScanNode` lowering (Parquet + NDJSON)
- Native `FilterByExpression` + `SelectNode` lowering for the ops used by scans/state machines
- Custom KDF exec nodes with correct partitioning enforcement
- Async `ResultsStreamDriver`
- Basic equivalence tests vs sync path for representative plans

### Phase 2 (maximize native)

- `ParseJsonNode` via DF-native function/UDF
- `FirstNonNullNode` via DF aggregate or minimal custom op
- `FileListingNode` via DF object_store-backed leaf exec (sorted output)
- `SchemaQueryNode` side-effect exec with idempotence guard
- More expression coverage + fuzz/prop tests for expression equivalence

## Risk management

- Add "semantic parity" tests for expressions (esp. null semantics) and KDF partitioning.
- Explicitly sort file listing results to preserve kernel assumptions.
- Make schema-query side effects idempotent (cache/once-guard) to tolerate DF retries.

## Files/modules to implement (expected)

- Keep: [`oxidizedKernel/delta-kernel-rs/kernel/src/plans/executor.rs`](oxidizedKernel/delta-kernel-rs/kernel/src/plans/executor.rs) (sync path)
- Add: `kernel/src/plans/df_executor/`
  - `mod.rs` (feature gates, exports)
  - `executor.rs` (`DataFusionPlanExecutor::execute_to_stream`)
  - `compile.rs` (`DeclarativePlanNode` -> `ExecutionPlan`)
  - `expr.rs` (kernel -> DF `Expr` translation)
  - `exec/kdf_filter.rs`, `exec/kdf_consume.rs`
  - `exec/file_listing.rs`
  - `exec/schema_query.rs`
  - optional: `exec/first_non_null.rs`
- Add: async driver (either in `plans/executor.rs` or new `plans/driver_async.rs`)

## Implementation todos