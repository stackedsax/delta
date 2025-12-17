# V2 Checkpoint Implementation Plan

## Overview

Implement complete v2 checkpoint support with sidecar files in the Rust Delta Kernel using state machine + logical plan architecture.

## Key Components

### 1. New Logical Plan Nodes

**SourceNode** - Produces Arrow data from kernel-materialized sources
```rust
pub struct SourceNode {
    pub schema: SchemaRef,
    pub source: Arc<dyn DataSource>,
}
```

**NotInNode** - Anti-join operator for tombstone filtering
```rust
pub struct NotInNode {
    pub left_child: Box<LogicalPlanNode>,
    pub left_columns: Vec<ColumnName>,
    pub right_child: Box<LogicalPlanNode>,
    pub right_columns: Vec<ColumnName>,
}
```

**ScanParquetFromPathsNode** - Loads parquet files from paths in a column
```rust
pub struct ScanParquetFromPathsNode {
    pub input: Box<LogicalPlanNode>,
    pub path_column: ColumnName,
    pub schema: SchemaRef,
}
```

### 2. State Machine Phases

**CommitExecutionPhase** (renamed from ScanExecutionPhase)
- Processes commit log serially
- Output type: `()`
- Transitions to ManifestPhase if checkpoints exist

**ManifestPhase**
- Detects v1 vs v2 checkpoints (checks for _manifest.parquet)
- V2: Extracts sidecars to relation, processes inline adds
- V1: Falls back to direct checkpoint processing
- Conditionally creates tombstone relation (distributed) or uses RowFilter (single-node)

**SidecarPhase**
- Reads from "sidecar_files" relation
- Loads parquet files using scan_parquet_from_paths
- Applies data skipping and tombstone filtering
- Emits results

### 3. Core Module (v2_checkpoint.rs)

**DataSource Trait**
```rust
pub trait DataSource: Send + Sync {
    fn schema(&self) -> &SchemaRef;
    fn get_data(&self) -> DeltaResult<Box<dyn Iterator<Item = DeltaResult<RecordBatch>> + Send>>;
}
```

**TombstoneSource** - Converts FileActionKey set to Arrow data

**Helper Functions:**
- `get_manifest_checkpoint_path()` - Extract manifest file path
- `get_manifest_schema()` - Return checkpoint schema
- `has_sidecar_filter()` / `has_add_filter()` - Manifest filtering predicates
- `create_anti_join_expr()` - NOT IN expression for tombstones
- `create_tombstone_source_node()` - Convenience constructor

## Files to Create/Modify

### New Files
- `kernel/src/scan/v2_checkpoint.rs` - Core v2 checkpoint infrastructure
- `kernel/tests/v2_checkpoint_node_tests.rs` - 8 node structure tests
- `kernel/tests/v2_checkpoint_execution_tests.rs` - 20 execution tests with data verification

### Modified Files
- `kernel/src/scan/mod.rs` - Add module declaration, scan_distributed() method
- `kernel/src/kernel_df.rs` - Add 3 new nodes + executor implementations
- `kernel/src/scan/phases.rs` - Add/modify 3 phases
- `kernel/src/log_replay.rs` - Make FileActionKey public

## Testing Requirements

**CRITICAL:** All tests must verify actual extracted data against static expected values, NOT just counts.

### Node Tests (8 total)
- TombstoneSource execution with various data sizes
- Node structure compilation
- Helper function correctness

### Execution Tests (20 total)
- Source/NotIn/ScanParquetFromPaths execution with real data
- Phase transitions and state preservation
- V1/V2 checkpoint detection and handling
- Tombstone filtering correctness
- End-to-end v2 checkpoint processing

### Test Infrastructure
Custom `CaptureStringConsumer` implementing `RowVisitor` and `RowConsumer` to capture and verify data during plan execution.

## Success Criteria

1. Zero compilation errors with `cargo check`
2. All 28 tests pass (8 node + 20 execution)
3. Every test compares actual extracted data vs expected values
4. Tombstone deduplication works correctly
5. Multi-level data skipping functional
6. Both distributed and single-node modes work

## Implementation Order

1. Create v2_checkpoint.rs module
2. Add new logical plan nodes
3. Implement executor logic
4. Update visibility (FileActionKey)
5. Add scan_distributed() method
6. Implement state machine phases
7. Create test infrastructure
8. Write and verify all tests
9. Final integration check

