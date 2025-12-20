---
name: DataFusion ScanPhase Testing
overview: Incrementally extend DataFusion executor to compile and execute all ScanPhase plans, starting from working primitives and building toward full state machine execution.
todos:
  - id: phase1-schema
    content: Fix schema brittleness - use kernel canonical schemas
    status: pending
  - id: phase2-parsejson
    content: Implement ParseJson compilation for data skipping
    status: pending
    dependencies:
      - phase1-schema
  - id: phase3-commit
    content: Test CommitPhasePlan end-to-end execution
    status: pending
    dependencies:
      - phase2-parsejson
  - id: phase4-handlers
    content: Integrate StorageHandler/ParquetHandler for FileListing and SchemaQuery
    status: pending
    dependencies:
      - phase1-schema
  - id: phase5-checkpoint-leaf
    content: Test CheckpointLeafPlan execution
    status: pending
    dependencies:
      - phase3-commit
  - id: phase6-v2-checkpoint
    content: Test CheckpointManifest and V2 checkpoint flow
    status: pending
    dependencies:
      - phase4-handlers
      - phase5-checkpoint-leaf
  - id: phase7-scan-sm
    content: Implement and test ScanStateMachine driver
    status: pending
    dependencies:
      - phase6-v2-checkpoint
  - id: phase8-snapshot-sm
    content: Implement and test SnapshotStateMachine driver
    status: pending
    dependencies:
      - phase4-handlers
      - phase7-scan-sm
---

# DataFusion ScanPhase Execution Testing Plan

## Current State Analysis

### What Works (Tested in `integration_test.rs`)

- `Scan` (Parquet/JSON) via `DataSourceExec`
- `FilterByExpression` via DataFusion's `FilterExec`
- `Select` via DataFusion's `ProjectionExec`
- `FilterByKDF` via custom `KdfFilterExec`
- `ConsumeByKDF` via custom `ConsumeKdfExec`
- `Sink` (transparent pass-through)

### Issues in Current Tests

1. **Brittle Schema Construction** (lines 777-804): Manually constructing checkpoint schemas that must exactly match parquet file structure. Any schema evolution breaks tests.

2. **Missing Node Compilation** in [`compile.rs`](oxidizedKernel/delta-kernel-df-executor/kernel-datafusion/src/compile.rs):

   - `FileListing` returns `Err(Unsupported)` - needs StorageHandler
   - `SchemaQuery` returns `Err(Unsupported)` - needs ParquetHandler
   - `ParseJson` returns `Err(Unsupported)` - needed for data skipping
   - `FirstNonNull` returns `Err(Unsupported)` - needed for snapshot metadata

3. **No State Machine Driver** - Tests execute single plans, not the full `get_plan()` -> execute -> `advance()` loop

4. **No Handler Integration** - No way to pass `StorageHandler`/`ParquetHandler` through compilation pipeline

### ScanPhase Requirements

```mermaid
flowchart TD
    subgraph ScanPhases [ScanPhase Variants]
        Commit[Commit]
        SchemaQuery[SchemaQuery]
        JsonCheckpoint[JsonCheckpoint]
        CheckpointManifest[CheckpointManifest]
        CheckpointLeaf[CheckpointLeaf]
    end
    
    subgraph NodeTypes [Required Node Types]
        Scan[Scan - Done]
        FilterKDF[FilterByKDF - Done]
        ConsumeKDF[ConsumeByKDF - Done]
        Select[Select - Done]
        FilterExpr[FilterByExpression - Done]
        ParseJson[ParseJson - via json_get functions]
        SchemaQueryNode[SchemaQuery - Stubbed]
        FileListing[FileListing - Needs Handler]
    end
    
    Commit --> Scan
    Commit --> FilterKDF
    Commit --> Select
    Commit --> ParseJson
    
    SchemaQuery --> SchemaQueryNode
    
    JsonCheckpoint --> Scan
    JsonCheckpoint --> ConsumeKDF
    JsonCheckpoint --> FilterKDF
    JsonCheckpoint --> Select
    
    CheckpointManifest --> Scan
    CheckpointManifest --> Select
    CheckpointManifest --> ConsumeKDF
    
    CheckpointLeaf --> Scan
    CheckpointLeaf --> FilterKDF
    CheckpointLeaf --> Select
```

---

## Incremental Testing Plan

### Phase 1: Leverage DataFusion's SchemaAdapter for Kernel Semantics

**Goal**: Use DataFusion's built-in `DefaultSchemaAdapterFactory` to enforce kernel nullability semantics

#### Discovery: DataFusion Already Implements Kernel Semantics

DataFusion's `DefaultSchemaAdapterFactory` (from `datafusion-datasource/schema_adapter.rs`) already handles exactly what the kernel needs:

```
/// Given an input file schema and a table schema, this factory returns
/// SchemaAdapter that returns SchemaMappers that:
///
/// 1. Reorder columns
/// 2. Cast columns to the correct type
/// 3. Fill missing columns with nulls
///
/// # Errors:
///
/// * If a column in the table schema is non-nullable but is not present in the
///   file schema (i.e. it is missing), the returned mapper tries to fill it with
///   nulls resulting in a schema error.
```

This **matches the kernel's `ParquetHandler::read_parquet_files` contract exactly**:

- **Nullable field** + missing column → return NULLs (OK)
- **Non-nullable field** + missing column → return ERROR (schema error)

#### Problem Analysis

The issue wasn't that DataFusion lacks the capability - it's that our tests **bypassed** this by manually constructing all-nullable schemas:

```rust
// WORKAROUND: Manually making all fields nullable to avoid errors
StructField::new("path", DataType::STRING, true),  // <-- forced nullable
```

The real fix is to use the kernel's canonical schemas and let DataFusion's `DefaultSchemaAdapterFactory` enforce the semantics automatically.

#### Solution: Use Canonical Schemas, Trust DataFusion

**Part A: Verify SchemaAdapter is already being used**

DataFusion's `ParquetSource` uses `DefaultSchemaAdapterFactory` by default. When we pass the kernel schema to `FileScanConfigBuilder`, the adapter automatically:

1. Maps file columns to table schema columns
2. Casts types as needed
3. Fills missing nullable columns with nulls
4. Errors on missing non-nullable columns
```rust
// Current scan.rs - already uses DefaultSchemaAdapterFactory!
fn compile_parquet_scan(node: &ScanNode, ...) -> DfResult<Arc<dyn ExecutionPlan>> {
    let arrow_schema = node.schema.as_ref().try_into_arrow()?;
    let file_schema = Arc::new(arrow_schema);  // This is the TABLE schema
    
    let parquet_source = Arc::new(ParquetSource::default());  // Uses DefaultSchemaAdapterFactory
    
    let file_scan_config = FileScanConfigBuilder::new(
        object_store_url,
        file_schema,  // SchemaAdapter maps FILE schema to this TABLE schema
        parquet_source,
    ).build();
    
    Ok(DataSourceExec::from_data_source(file_scan_config))
}
```


**Part B: Add canonical schema helpers for tests**

```rust
/// Get the canonical checkpoint read schema (add action only)
fn checkpoint_add_schema() -> Arc<StructType> {
    use delta_kernel::actions::{get_commit_schema, ADD_NAME};
    get_commit_schema().project(&[ADD_NAME]).unwrap()
}

/// Get the canonical commit read schema (add + remove)
fn commit_add_remove_schema() -> Arc<StructType> {
    use delta_kernel::actions::{get_commit_schema, ADD_NAME, REMOVE_NAME};
    get_commit_schema().project(&[ADD_NAME, REMOVE_NAME]).unwrap()
}
```

**Part C: Update tests to use canonical schemas**

Replace 30+ lines of manual schema construction in tests 7, 8, 9 with:

```rust
let checkpoint_read_schema = checkpoint_add_schema();
```

**Part D: Document ScanNode.schema semantics**

```rust
/// Scan files from storage.
///
/// # Schema Semantics
///
/// The `schema` field specifies the desired output schema. DataFusion's
/// `DefaultSchemaAdapterFactory` handles the mapping from file schema to this table schema:
///
/// - **Missing nullable columns**: Filled with NULL values
/// - **Missing non-nullable columns**: Returns an error
/// - **Type differences**: Cast to the specified type
/// - **Column reordering**: Columns are reordered to match the schema
///
/// This matches the kernel's `ParquetHandler::read_parquet_files` contract.
pub struct ScanNode { ... }
```

#### Files to Modify

| File | Changes |

|------|---------|

| [`nodes.rs`](oxidizedKernel/delta-kernel-df-executor/kernel/src/plans/nodes.rs) | Document `ScanNode.schema` semantics |

| `integration_test.rs` | Add `checkpoint_add_schema()` helper, update tests 7-9 |

**Note**: No changes needed to `scan.rs` - DataFusion already does the right thing!

#### Success Criteria

1. `ScanNode.schema` semantics are documented
2. Tests use canonical kernel schemas (no manual construction)
3. Tests 7, 8, 9 pass with canonical schemas
4. SchemaAdapter automatically enforces nullability

---

### Phase 2: Implement ParseJson Compilation

**Goal**: Enable data skipping in `CommitPhasePlan`

**Approach**: Use [`datafusion-functions-json`](https://spiceai.org/docs/reference/sql/json) library which provides native JSON extraction functions:

- `json_get_int(json_string, key)` - extract integer values (e.g., `numRecords`)
- `json_get_str(json_string, key)` - extract string values
- `json_get_json(json_string, key)` - extract nested objects (e.g., `minValues`, `maxValues`)
- `json_get(json_string, key1, key2, ...)` - path-based extraction for nested stats

**Changes**:

- Add `datafusion-functions-json` dependency to `kernel-datafusion/Cargo.toml`
- Implement `compile_parse_json()` in [`compile.rs`](oxidizedKernel/delta-kernel-df-executor/kernel-datafusion/src/compile.rs):
  - For each field in `target_schema`, generate a `json_get_*` expression
  - Create a `ProjectionExec` that extracts all stats fields from `add.stats` column
  - Example: `json_get_int(add.stats, 'numRecords') as numRecords`
- No custom `ParseJsonExec` needed - compose existing DataFusion operators

**Example Stats Extraction**:

```sql
-- For stats schema: {numRecords: long, minValues: {col1: long}, maxValues: {col1: long}}
SELECT 
  json_get_int(add.stats, 'numRecords') as numRecords,
  json_get_int(add.stats, 'minValues', 'col1') as minValues_col1,
  json_get_int(add.stats, 'maxValues', 'col1') as maxValues_col1
FROM ...
```

**Tests**:

- `test_parse_json_stats_column` - parse `add.stats` JSON into struct columns
- `test_data_skipping_filter` - end-to-end filter on parsed stats

---

### Phase 3: Commit Phase Full Execution

**Goal**: Execute `CommitPhasePlan` end-to-end

**Changes**:

- Create test helper that builds `CommitPhasePlan` for a real table
- Wire up data skipping (ParseJson + Filter) and dedup (FilterByKDF)

**Tests**:

- `test_commit_phase_no_checkpoint` - table with only commits, no checkpoint
- `test_commit_phase_with_predicate` - with data skipping enabled
- `test_commit_phase_dedup_state` - verify AddRemoveDedupState accumulates correctly

---

### Phase 4: Handler Integration for FileListing and SchemaQuery

**Goal**: Enable `FileListing` and `SchemaQuery` nodes to compile

**Changes**:

- Add `SessionState` extension to carry `StorageHandler` and `ParquetHandler`
- Update `compile_file_listing()` to extract handler from state
- Update `compile_schema_query()` to extract handler and implement footer read

**Tests**:

- `test_file_listing_exec` - list files from `_delta_log` directory
- `test_schema_query_classic_checkpoint` - verify schema detection
- `test_schema_query_v2_checkpoint` - detect sidecar column presence

---

### Phase 5: CheckpointLeaf Phase Execution

**Goal**: Execute `CheckpointLeafPlan` (most common checkpoint path)

**Changes**:

- Build `CheckpointLeafPlan` from test table with checkpoint
- Test both parquet and JSON checkpoint files

**Tests**:

- `test_checkpoint_leaf_parquet` - classic parquet checkpoint
- `test_checkpoint_leaf_with_preseeded_dedup` - verify CheckpointDedup filters correctly
- `test_checkpoint_leaf_multipart` - multi-part checkpoint files

---

### Phase 6: CheckpointManifest and V2 Checkpoint Flow

**Goal**: Execute `CheckpointManifestPlan` and sidecar collection

**Changes**:

- Build tests against DAT tables with V2 checkpoints (if available)
- Verify `SidecarCollectorState` extracts sidecar paths

**Tests**:

- `test_checkpoint_manifest_sidecar_collection` - verify sidecar paths collected
- `test_v2_checkpoint_full_flow` - SchemaQuery -> CheckpointManifest -> CheckpointLeaf

---

### Phase 7: State Machine Driver

**Goal**: Execute `ScanStateMachine` through all phases

**Changes**:

- Create `execute_state_machine()` helper that:

  1. Calls `sm.get_plan()`
  2. Compiles with `compile_plan()`
  3. Executes plan to completion
  4. Calls `sm.advance()` with executed plan
  5. Loops until `Complete`

**Tests**:

- `test_scan_state_machine_commits_only` - table with no checkpoint
- `test_scan_state_machine_with_classic_checkpoint` - Commit -> CheckpointLeaf -> Complete
- `test_scan_state_machine_with_v2_checkpoint` - full V2 flow with sidecars
- `test_scan_state_machine_json_checkpoint` - Commit -> JsonCheckpoint -> CheckpointLeaf

---

### Phase 8: SnapshotStateMachine Integration

**Goal**: Execute `SnapshotStateMachine` (builds Snapshot from scratch)

**Changes**:

- Requires Phase 4 handlers (FileListing works)
- Build `SnapshotStateMachine` for test tables
- Verify LogSegment and TableConfiguration construction

**Tests**:

- `test_snapshot_build_no_checkpoint` - commits only
- `test_snapshot_build_with_checkpoint` - uses checkpoint hint
- `test_snapshot_build_at_version` - specific version snapshot

---

## Key Files to Modify

| File | Changes |

|------|---------|

| `kernel-datafusion/Cargo.toml` | Add `datafusion-functions-json` dependency |

| [`compile.rs`](oxidizedKernel/delta-kernel-df-executor/kernel-datafusion/src/compile.rs) | Implement ParseJson (using json functions), FirstNonNull; integrate handlers |

| [`integration_test.rs`](oxidizedKernel/delta-kernel-df-executor/kernel-datafusion/tests/integration_test.rs) | Add all new tests, fix schema brittleness |

| [`schema_query.rs`](oxidizedKernel/delta-kernel-df-executor/kernel-datafusion/src/exec/schema_query.rs) | Full implementation with ParquetHandler |

| [`file_listing.rs`](oxidizedKernel/delta-kernel-df-executor/kernel-datafusion/src/exec/file_listing.rs) | Integration point for StorageHandler |

| New: `lib.rs` driver | `execute_state_machine()` helper |

---

## Success Criteria

Each phase should pass its tests before moving to the next. Final success is:

1. All `ScanPhase` variants can be compiled to DataFusion plans
2. `ScanStateMachine` executes through all phases for real tables
3. Resulting `ScanMetadataResult` matches kernel's own scan output
4. Tests use canonical kernel schemas, not manual construction