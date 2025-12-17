# Complete Sink Node Implementation Guide

## ✅ Already Completed

1. **Core Infrastructure** (`state_machine.rs`, `kernel_df.rs`) - ✅ Working
2. **Executor Support** - ✅ Working

## 🔨 Remaining Implementation

### Part 1: Convert Snapshot Phases (3 phases)

#### Pattern Overview

**Current ConsumePhase pattern:**
- `get_plan()` returns single plan
- `next(data: Iterator<RecordBatch>)` processes RecordBatch data inline

**New Phase pattern:**
- `get_plans()` returns `Vec<LogicalPlanNode>` 
- Consumer processes data via `RowConsumer` trait
- `next()` retrieves results from consumer

#### Implementation Strategy for CheckpointHintPhase

**Current code structure:**
```rust
impl ConsumePhase for CheckpointHintPhase {
    fn get_plan(&self) -> DeltaResult<LogicalPlanNode> {
        LogicalPlanNode::scan_json(checkpoint_file, schema)
    }
    
    fn next(self: Box<Self>, data: Iterator<RecordBatch>) -> StateMachinePhase {
        // Process RecordBatch to extract checkpoint hint
        let checkpoint_hint = parse_recordbatch(data);
        // Create next phase with extracted data
        StateMachinePhase::Consume(Box::new(ListingPhase { checkpoint_hint }))
    }
}
```

**Simplified Approach - Keep RecordBatch Processing:**

Since phases do complex RecordBatch processing, we can create a bridge consumer that collects RecordBatches:

```rust
use std::cell::RefCell;
use std::sync::{Arc, Mutex};

// Generic consumer that collects RecordBatches
struct RecordBatchCollector {
    batches: RefCell<Vec<crate::arrow::array::RecordBatch>>,
}

impl RowVisitor for RecordBatchCollector {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        // Return empty - we want the whole batch
        (&[], &[])
    }
    
    fn visit<'a>(&mut self, _row_count: usize, _getters: &[&'a dyn GetData<'a>]) -> DeltaResult<()> {
        // We'll collect via a different mechanism
        Ok(())
    }
}

// Better: Use a special collector that engine_data passes through
struct BatchPassthroughCollector {
    batches: Ref Cell<Vec<Arc<dyn EngineData>>>,
    column_names: &'static [ColumnName],
    column_types: &'static [DataType],
}

impl RowConsumer for BatchPassthroughCollector {
    fn consume_row<'a>(&mut self, _i: usize, _getters: &[&'a dyn GetData<'a>]) -> DeltaResult<()> {
        // Rows consumed individually - not efficient for RecordBatch processing
        // Better approach below
        Ok(())
    }
}
```

**BETTER APPROACH: Adapter Pattern**

Create adapter that wraps old ConsumePhase and makes it work with new Phase trait:

```rust
// In state_machine.rs - add this adapter

pub struct ConsumePhaseAdapter<T: ConsumePhase> {
    inner: T,
    collected_data: Arc<Mutex<Vec<crate::arrow::array::RecordBatch>>>,
}

impl<T: ConsumePhase> ConsumePhaseAdapter<T> {
    pub fn new(inner: T) -> Self {
        Self {
            inner,
            collected_data: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

// Consumer that collects RecordBatches
struct RecordBatchCollector {
    batches: Arc<Mutex<Vec<crate::arrow::array::RecordBatch>>>,
}

impl RowVisitor for RecordBatchCollector {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        (&[], &[])
    }
    
    fn visit<'a>(&mut self, _row_count: usize, _getters: &[&'a dyn GetData<'a>]) -> DeltaResult<()> {
        Ok(())
    }
}

impl RowConsumer for RecordBatchCollector {
    fn consume_row<'a>(&mut self, _i: usize, _getters: &[&'a dyn GetData<'a>]) -> DeltaResult<()> {
        // This won't work well - we need batch-level access
        Ok(())
    }
}

impl<T: ConsumePhase> Phase for ConsumePhaseAdapter<T> {
    type Output = T::Output;
    
    fn get_plans(&self) -> DeltaResult<Vec<LogicalPlanNode>> {
        // Get the old plan and wrap it
        let plan = self.inner.get_plan()?;
        // For now, return without Sink - this is temporary
        Ok(vec![plan])
    }
    
    fn next(self: Box<Self>) -> DeltaResult<StateMachinePhase<Self::Output>> {
        // Problem: We need data but don't have it yet
        // This adapter approach won't work cleanly
        todo!()
    }
}
```

**ACTUAL BEST APPROACH: Direct Conversion**

The RecordBatch processing needs to stay in the phase logic. Here's the actual pattern:

```rust
// Keep the phase struct the same
pub struct CheckpointHintPhase {
    table_root: Url,
    log_root: Url,
    version: Option<Version>,
    log_tail: Vec<crate::path::ParsedLogPath>,
}

// Add a shared state for collected data
struct CheckpointHintData {
    batches: Vec<crate::arrow::array::RecordBatch>,
}

// Implement Phase trait
impl Phase for CheckpointHintPhase {
    type Output = Snapshot;
    
    fn get_plans(&self) -> DeltaResult<Vec<LogicalPlanNode>> {
        // Read _last_checkpoint file
        let checkpoint_path = self.log_root.join("_last_checkpoint")?;
        let file_meta = FileMeta {
            location: checkpoint_path,
            last_modified: 0,
            size: 0,
        };
        
        use crate::schema::{DataType, StructField, StructType};
        let checkpoint_schema = Arc::new(StructType::new_unchecked([
            StructField::new("version", DataType::LONG, false),
            StructField::nullable("size", DataType::LONG),
            StructField::nullable("parts", DataType::INTEGER),
            StructField::nullable("sizeInBytes", DataType::LONG),
            StructField::nullable("numOfAddFiles", DataType::LONG),
        ]));
        
        // KEY INSIGHT: For RecordBatch processing, we DON'T use Sink::Kernel
        // Instead, we return plan without sink and handle in driver
        // OR: We modify executor to pass RecordBatches to a different callback
        
        let plan = LogicalPlanNode::scan_json(vec![file_meta], checkpoint_schema)?;
        Ok(vec![plan])
    }
    
    fn next(self: Box<Self>) -> DeltaResult<StateMachinePhase<Self::Output>> {
        // Problem: How do we get the RecordBatch data here?
        // The executor consumed it but we need it
        
        todo!("Need to redesign data flow")
    }
}
```

### THE REAL ISSUE

The current `ConsumePhase` passes `Iterator<RecordBatch>` to `next()`. With the new model:
1. Executor processes data through Sink
2. But `next()` is called separately
3. No data parameter

**Solutions:**

**Option A: Store data in phase**
```rust
pub struct CheckpointHintPhase {
    // ... existing fields
    collected_data: Arc<Mutex<Option<Vec<RecordBatch>>>>,
}

// Consumer stores data
struct DataCollector {
    storage: Arc<Mutex<Option<Vec<RecordBatch>>>>,
}

impl RowConsumer for DataCollector {
    fn consume_row(...) {
        // Collect into storage
    }
}

impl Phase for CheckpointHintPhase {
    fn next(self: Box<Self>) -> DeltaResult<StateMachinePhase> {
        // Read from collected_data
        let data = self.collected_data.lock()?.take();
        // Process it
    }
}
```

**Option B: Special executor method for ConsumePhase**
```rust
// In executor
fn execute_and_collect(&self, plan: LogicalPlanNode) -> DeltaResult<Vec<RecordBatch>> {
    // Execute plan and return all RecordBatches
}

// Driver calls this for consume phases
let batches = executor.execute_and_collect(plan)?;
phase = phase.next_with_data(batches)?;
```

**Option C: Keep old ConsumePhase for now**

Don't convert snapshot phases yet. They work fine. Focus on:
1. Converting scan phases (PartialResultPhase → Sink::Results) - simpler
2. These just stream results, no complex data consumption

### RECOMMENDED IMPLEMENTATION PATH

Given the complexity, here's the practical approach:

#### Step 1: Keep ConsumePhase Working (Backward Compat)

The deprecated `ConsumePhase` trait still exists. Old phases continue working.

#### Step 2: Convert Scan Phases First (Easier)

Scan phases use `PartialResultPhase` - much simpler to convert:

```rust
// Before
impl PartialResultPhase for CommitReplayPhase {
    fn get_plan(&self) -> DeltaResult<LogicalPlanNode> {
        LogicalPlanNode::scan_json(...)
            .filter(...)
    }
    
    fn next(self: Box<Self>) -> DeltaResult<StateMachinePhase> {
        Ok(StateMachinePhase::PartialResult(Box::new(NextPhase)))
    }
}

// After  
impl Phase for CommitReplayPhase {
    fn get_plans(&self) -> DeltaResult<Vec<LogicalPlanNode>> {
        let plan = LogicalPlanNode::scan_json(...)?
            .filter(...)?
            .sink(SinkDestination::Results)?;  // Just add sink!
        
        Ok(vec![plan])
    }
    
    fn next(self: Box<Self>) -> DeltaResult<StateMachinePhase> {
        Ok(StateMachinePhase::Active(Box::new(NextPhase)))
    }
}
```

#### Step 3: Design Better ConsumePhase Conversion

For ConsumePhases, we need a better pattern. Options:

1. **Extend Sink::Kernel to pass RecordBatches**
2. **Add Sink::KernelBatch variant**
3. **Keep ConsumePhase for now**

### Part 2: Scan Phase Conversion (PRIORITY)

These are straightforward conversions. Files to modify:

**File: `kernel/src/scan/phases.rs`**

Find all `impl PartialResultPhase` and convert:

1. Change `impl PartialResultPhase for X` → `impl Phase for X`
2. Change `fn get_plan(&self)` → `fn get_plans(&self) -> Vec<...>`
3. Add `.sink(SinkDestination::Results)?` to end of plan
4. Wrap plan in `Ok(vec![plan])`
5. Change `StateMachinePhase::PartialResult` → `StateMachinePhase::Active`

Example for each phase in scan/phases.rs - apply this pattern to all.

### Part 3: FFI Updates

**File: `ffi/src/state_machine.rs`**

Current FFI:
```rust
pub unsafe extern "C" fn phase_type(phase: Handle<SharedPhase>) -> i32;
pub unsafe extern "C" fn phase_get_plan(phase: Handle<SharedPhase>) -> Handle<SharedExternEngine>;
pub unsafe extern "C" fn consume_phase_next(...) -> Handle<SharedPhase>;
pub unsafe extern "C" fn partial_result_phase_next(...) -> Handle<SharedPhase>;
```

New FFI:
```rust
pub unsafe extern "C" fn phase_is_terminus(phase: Handle<SharedPhase>) -> bool;
pub unsafe extern "C" fn phase_get_plans(phase: Handle<SharedPhase>) -> Handle<SharedPlanArray>;
pub unsafe extern "C" fn phase_next(phase: Handle<SharedPhase>) -> Handle<SharedPhase>;
```

Implementation:
```rust
#[repr(C)]
pub struct SharedPlanArray {
    plans: *mut Handle<SharedExternEngine>,
    len: usize,
}

#[no_mangle]
pub unsafe extern "C" fn phase_get_plans(
    phase: Handle<SharedPhase>,
) -> Handle<SharedPlanArray> {
    let phase_ref = phase.as_ref();
    let plans = match phase_ref.inner.get_plans() {
        Ok(p) => p,
        Err(e) => return Handle::from_error(e),
    };
    
    // Convert Vec<LogicalPlanNode> to array of handles
    let handles: Vec<_> = plans.into_iter()
        .map(|plan| plan_to_handle(plan))
        .collect();
    
    Box::new(SharedPlanArray {
        plans: Box::into_raw(handles.into_boxed_slice()) as *mut _,
        len: handles.len(),
    }).into()
}
```

### Part 4: Tests

Create tests in `kernel/tests/sink_node_tests.rs`:

```rust
#[test]
fn test_sink_results_execution() {
    // Expected scan files
    let expected_paths = vec![
        "part-00000-test.parquet",
        "part-00001-test.parquet",
    ];
    
    // Build plan with Sink::Results
    let plan = LogicalPlanNode::scan_json(test_files(), schema)?
        .sink(SinkDestination::Results)?;
    
    // Execute
    let executor = DefaultPlanExecutor::new(engine);
    let results: Vec<_> = executor.execute(plan)?.collect();
    
    // Extract paths and compare
    let actual_paths = extract_paths(results)?;
    assert_eq!(actual_paths, expected_paths);
}
```

## Next Steps

1. **Immediate**: Convert scan phases (PartialResultPhase → Phase + Sink::Results)
   - File: `kernel/src/scan/phases.rs`
   - Pattern: Add `.sink(SinkDestination::Results)?` to plans
   - ~2 hours work

2. **Design**: Figure out ConsumePhase conversion strategy
   - Option 1: Sink::KernelBatch variant
   - Option 2: Keep ConsumePhase working
   - Option 3: Restructure data flow
   - ~1 hour design discussion

3. **FFI**: Update once Rust side is working
   - ~2 hours implementation

4. **Tests**: Comprehensive testing
   - ~3 hours

**Total: ~8-10 hours remaining**


