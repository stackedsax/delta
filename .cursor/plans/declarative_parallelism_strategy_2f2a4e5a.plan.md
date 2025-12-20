---
name: Declarative Parallelism Strategy
overview: Enable DataFusion parallelism by declaring ordering requirements via ExecutionPlan trait methods. The optimizer automatically inserts sorts/merges where needed, eliminating manual intervention.
todos:
  - id: declare-ordering-requirements
    content: Implement required_input_ordering() on KdfFilterExec for stateful KDFs
    status: pending
  - id: declare-maintains-order
    content: Implement maintains_input_order() on KdfFilterExec to preserve ordering
    status: pending
  - id: parallel-file-groups
    content: Modify scan to create multiple FileGroups instead of one
    status: pending
  - id: declare-output-ordering
    content: Annotate scan output ordering via EquivalenceProperties
    status: pending
  - id: version-column
    content: Add version column to declarative plan schemas
    status: pending
  - id: integration-tests
    content: Add tests verifying optimizer inserts correct sorts
    status: pending
---

# Declarative Parallelism for DataFusion Delta Kernel

## Key Insight: Let the Optimizer Decide

Instead of **manually inserting** `SortPreservingMergeExec`, we use DataFusion's **declarative ordering system**:

```mermaid
flowchart LR
    subgraph declare [1. Declare Requirements]
        KDF[KdfFilterExec::required_input_ordering]
        Scan[Scan::output_ordering]
    end
    
    subgraph optimize [2. Optimizer Analyzes]
        Analyze[EnforceSorting Rule]
    end
    
    subgraph insert [3. Auto-Insert]
        Merge[SortPreservingMergeExec]
        Sort[SortExec]
    end
    
    declare --> optimize --> insert
```

DataFusion's `ExecutionPlan` trait has these key methods:

- **`required_input_ordering()`** - What ordering this operator needs from its input
- **`maintains_input_order()`** - Whether this operator preserves input ordering
- **`EquivalenceProperties`** - Output ordering information in `PlanProperties`

The `EnforceSorting` optimizer rule automatically inserts sorts when requirements aren't met.---

## Implementation Plan

### Phase 1: Declare KDF Ordering Requirements

**File:** [`kdf_filter.rs`](oxidizedKernel/delta-kernel-df-executor/kernel-datafusion/src/exec/kdf_filter.rs)Add `required_input_ordering()` to `KdfFilterExec`:

```rust
use datafusion_physical_expr_common::sort_expr::{LexRequirement, OrderingRequirements, PhysicalSortRequirement};
use datafusion_physical_expr::expressions::Column;

impl ExecutionPlan for KdfFilterExec {
    // ... existing methods ...

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        if self.is_parallel_safe {
            // Parallel-safe KDFs (CheckpointDedup, PartitionPrune) don't need ordering
            vec![None]
        } else {
            // Stateful KDFs (AddRemoveDedup) require version DESC ordering
            // The optimizer will automatically insert SortExec or SortPreservingMergeExec
            if let Ok(version_idx) = self.child.schema().index_of("version") {
                let version_col = Arc::new(Column::new("version", version_idx));
                let sort_req = PhysicalSortRequirement {
                    expr: version_col,
                    options: Some(SortOptions { descending: true, nulls_first: false }),
                };
                vec![Some(OrderingRequirements::new(LexRequirement::new(vec![sort_req])))]
            } else {
                // No version column - fall back to no requirement (single partition enforces order)
                vec![None]
            }
        }
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        // KDF filters preserve row order (they filter, don't reorder)
        vec![true]
    }
}
```



### Phase 2: Enable Multiple File Groups for Parallelism

**File:** [`scan.rs`](oxidizedKernel/delta-kernel-df-executor/kernel-datafusion/src/scan.rs)Change from single `FileGroup` to multiple groups:

```rust
fn compile_json_scan(node: &ScanNode, _session_state: &SessionState) -> DfResult<Arc<dyn ExecutionPlan>> {
    // ... existing schema setup ...
    
    // NEW: One FileGroup per file enables parallel reads
    let file_groups: Vec<FileGroup> = node.files.iter()
        .map(|file_meta| {
            let pf = PartitionedFile::new(file_meta.location.path().to_string(), file_meta.size as u64);
            FileGroup::new(vec![pf])
        })
        .collect();
    
    // ... build FileScanConfig with multiple groups ...
}
```



### Phase 3: Declare Scan Output Ordering

When files are already version-ordered (from kernel), declare this in `EquivalenceProperties`:

```rust
fn compile_json_scan(node: &ScanNode, _session_state: &SessionState) -> DfResult<Arc<dyn ExecutionPlan>> {
    // ... file groups setup ...
    
    // Declare output ordering if version column exists
    // This tells optimizer that each partition is already sorted
    let equiv_properties = if let Ok(version_idx) = file_schema.index_of("version") {
        let version_col = Arc::new(Column::new("version", version_idx));
        let ordering = vec![PhysicalSortExpr {
            expr: version_col,
            options: SortOptions { descending: true, nulls_first: false },
        }];
        EquivalenceProperties::new_with_orderings(file_schema.clone(), &[ordering.into()])
    } else {
        EquivalenceProperties::new(file_schema.clone())
    };
    
    // Use equiv_properties in PlanProperties
}
```



### Phase 4: Add Version Column to Declarative Plans

**File:** [`state_machines.rs`](oxidizedKernel/delta-kernel-df-executor/kernel/src/plans/state_machines.rs)Include `version` in the schema so ordering can be declared:

```rust
fn create_commit_plan_static(state: &ScanBuildState) -> DeltaResult<CommitPhasePlan> {
    use crate::schema::StructField;
    
    // Add version to schema for ordering purposes
    let base_schema = get_commit_schema().project(&[ADD_NAME, REMOVE_NAME])?;
    let schema = base_schema.try_add_field(
        StructField::nullable("_file_version", DataType::LONG)
    )?;
    
    // ... rest of plan creation ...
}
```

---

## How the Optimizer Handles This

```mermaid
flowchart TB
    subgraph before [Physical Plan Before Optimization]
        S1[Scan N partitions, each ordered by version DESC]
        K1[KdfFilterExec requires version DESC]
        S1 --> K1
    end
    
    subgraph after [Physical Plan After EnforceSorting]
        S2[Scan N partitions]
        M[SortPreservingMergeExec auto-inserted]
        K2[KdfFilterExec]
        S2 --> M --> K2
    end
```

The optimizer sees:

1. `KdfFilterExec` requires `version DESC` input
2. `Scan` has N partitions, each already sorted
3. **Inserts** `SortPreservingMergeExec` to merge sorted streams

If scan output wasn't ordered, it would insert `SortExec` per partition first.---

## Advantages Over Manual Approach

| Manual Insertion | Declarative Requirements ||------------------|-------------------------|| Hard-coded decisions | Optimizer decides optimally || May insert unnecessary sorts | Skips sort if already ordered || Doesn't adapt to plan changes | Works with all optimizer rules || Requires explicit orchestration | Composable and maintainable |---

## Files to Modify

| File | Change ||------|--------|| [`kdf_filter.rs`](oxidizedKernel/delta-kernel-df-executor/kernel-datafusion/src/exec/kdf_filter.rs) | Add `required_input_ordering()`, `maintains_input_order()` || [`scan.rs`](oxidizedKernel/delta-kernel-df-executor/kernel-datafusion/src/scan.rs) | Multiple file groups + output ordering via `EquivalenceProperties` || [`state_machines.rs`](oxidizedKernel/delta-kernel-df-executor/kernel/src/plans/state_machines.rs) | Add version column to scan schemas |---

## Testing Strategy

1. **EXPLAIN inspection**: Verify optimizer inserts expected sorts
   ```sql
               EXPLAIN SELECT * FROM delta_scan;
               -- Should show SortPreservingMergeExec when needed
   ```




2. **Correctness tests**: Existing integration tests comparing DefaultEngine vs DataFusion
3. **Performance benchmarks**: Measure parallel speedup on multi-file tables

---

## Configuration

DataFusion has built-in config options that affect sorting optimization:

```rust
// In DataFusionExecutor::new()
let config = ConfigOptions::default();
config.optimizer.repartition_sorts = true;      // Per-partition sort + merge
config.optimizer.prefer_existing_sort = true;   // Skip sort if already ordered



```