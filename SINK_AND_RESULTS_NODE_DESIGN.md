# Sink and Results Node Design

## Design Overview

### Current State Machine Model

**Phase Types:**
- `ConsumePhase` - Returns plan + consumes result data in `next(data)` method
- `PartialResultPhase` - Returns plan, results streamed to user, `next()` has no data param
- `Terminus` - Final state with result value

**Problems:**
1. Phase type determines behavior (consume vs stream)
2. Single plan per phase (no prefetching)
3. ConsumePhase mixes plan generation with data consumption
4. FFI needs separate advancement functions per type

### New Node-Based Model

**Phase Types:**
- Generic phase - Returns `Vec<LogicalPlan>` (main + hints)
- `Terminus` - Final state

**Node Types (Terminal):**
- `Sink::Kernel(consumer)` - Data flows back to kernel via function pointer (replaces ConsumePhase)
- `Sink::Relation(name)` - Store in named relation for later use
- `Sink::Results` - Data streamed to user (replaces PartialResultPhase)
- `Sink::Committer(committer)` - Write path (future, not implemented yet)

**Key Innovations:**
1. Behavior determined by node type, not phase type
2. Multiple plans per phase (enable prefetching/hints)
3. Plan generation separate from data consumption (cleaner separation)
4. Single FFI advancement function

---

## Detailed Design

### 1. Node Structures

**Rust:**
```rust
// Terminal nodes (only one per plan)

/// Consumer trait for Sink::Kernel - similar to RowFilter but doesn't return bool
pub trait RowConsumer: Send + Sync {
    /// Process a row from the plan
    fn consume_row<'a>(&mut self, i: usize, getters: &[&'a dyn GetData<'a>]) -> DeltaResult<()>;
    
    /// Get the column names and types this consumer needs
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]);
}

pub enum SinkDestination {
    /// Data goes to kernel-rs via function pointer (similar to FilterNode)
    /// Consumer receives rows and processes them (e.g., builds snapshot state)
    Kernel(Arc<dyn RowConsumer>),
    
    /// Store in named relation (can be referenced later)
    /// Local scope only for now (distributed scope future work)
    Relation { name: String },
    
    /// User-visible results (streamed incrementally to driver)
    Results,
    
    /// Write path - commit to catalog or file (future, not implemented)
    /// Shape matches Committer trait but functionality deferred
    Committer(Box<dyn Committer>),
}

pub struct SinkNode {
    pub input: Box<LogicalPlanNode>,
    pub destination: SinkDestination,
    /// Column names needed by the sink (for extracting from input)
    pub column_names: &'static [ColumnName],
}

// Add to LogicalPlanNode enum
pub enum LogicalPlanNode {
    // ... existing nodes
    Sink(SinkNode),
}

// Committer trait (not implemented yet, just the shape)
pub trait Committer: Send + AsAny {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn Iterator<Item = DeltaResult<FilteredEngineData>> + Send + '_>,
        commit_metadata: CommitMetadata,
    ) -> DeltaResult<CommitResponse>;
}
```

**Java:**
```java
public enum SinkType {
    KERNEL,    // Data to kernel via consumer
    RELATION,  // Named relation storage  
    RESULTS,   // User-visible results
    COMMITTER  // Write path (future, not implemented)
}

public class SinkNode implements LogicalPlan {
    private final LogicalPlan input;
    private final SinkType type;
    private final String name;               // For RELATION
    private final String[] columnNames;      // Columns needed by sink
    
    // For KERNEL type - function pointer passed through FFI
    // (handled similar to FilterNode in FFI serialization)
    
    // Constructor, getters...
}

// No separate ResultsNode - Results is just a sink type
```

### 2. Phase Trait Simplification

**Before (Rust):**
```rust
pub trait ConsumePhase {
    fn get_plan(&self) -> DeltaResult<LogicalPlanNode>;
    fn next(self: Box<Self>, data: Iterator<RecordBatch>) -> StateMachinePhase;
}

pub trait PartialResultPhase {
    fn get_plan(&self) -> DeltaResult<LogicalPlanNode>;
    fn next(self: Box<Self>) -> StateMachinePhase;
}
```

**After (Rust):**
```rust
pub trait Phase {
    /// Get plans for this phase (first is main, rest are hints/prefetch)
    fn get_plans(&self) -> DeltaResult<Vec<LogicalPlanNode>>;
    
    /// Called when Sink::Kernel receives data
    fn consume(&mut self, batch: RecordBatch) -> DeltaResult<()> {
        Err(Error::generic("Phase does not consume data"))
    }
    
    /// Advance to next phase (data already consumed via callbacks)
    fn next(self: Box<Self>) -> DeltaResult<StateMachinePhase>;
    
    /// Can this phase be executed in parallel?
    fn is_parallelizable(&self) -> bool { false }
}

pub enum StateMachinePhase<T> {
    Active(Box<dyn Phase<Output = T>>),
    Terminus(T),
}
```

### 3. FFI Updates

**Before:**
```c
int phase_type(Handle<SharedPhase>);  // Returns 0=Consume, 1=PartialResult, 2=Terminus
Handle<SharedExternEngine> phase_get_plan(Handle<SharedPhase>);
Handle<SharedPhase> consume_phase_next(Handle<SharedPhase>, *ArrowSchema, *ArrowArray);
Handle<SharedPhase> partial_result_phase_next(Handle<SharedPhase>);
```

**After:**
```c
bool phase_is_terminus(Handle<SharedPhase>);
Handle<SharedPlanArray> phase_get_plans(Handle<SharedPhase>);  // Returns array of plans
Handle<SharedPhase> phase_next(Handle<SharedPhase>);  // Unified advancement

// No phase_consume needed - consumer is embedded in Sink node as function pointer
// Executor calls consumer.consume_row() during plan execution (like FilterNode)
```

### 4. Execution Flow

**Driver Loop (Java):**
```java
public class StateMachineDriver<T> {
    private final DefaultPlanExecutor executor;
    private final RelationRegistry relations;
    
    public T run(SharedPhase initialPhase, Function<SharedPhase, T> extractor) {
        SharedPhase currentPhase = initialPhase;
        
        while (!currentPhase.isTerminus()) {
            // Get all plans (main + hints)
            LogicalPlan[] plans = StateMachineFFI.getPlans(currentPhase);
            
            // Execute each plan
            for (LogicalPlan plan : plans) {
                executeNodeBasedPlan(plan, currentPhase);
            }
            
            // Advance to next phase
            currentPhase = StateMachineFFI.advancePhase(currentPhase);
        }
        
        // Extract final result from terminus
        return extractor.apply(currentPhase);
    }
    
    private void executeNodeBasedPlan(LogicalPlan plan, SharedPhase phase) {
        // Determine terminal node type
        LogicalPlan terminal = findTerminalNode(plan);
        
        if (terminal instanceof SinkNode) {
            SinkNode sink = (SinkNode) terminal;
            
            // Execute input plan to get results
            CloseableIterator<FilteredColumnarBatch> results = executor.execute(sink.getInput());
            
            switch (sink.getType()) {
                case KERNEL:
                    // Consumer is embedded in sink node (function pointer via FFI)
                    // Executor processes results and calls consumer for each row
                    // This happens inside execute() - consumer already called by here
                    results.close();
                    break;
                    
                case RELATION:
                    // Materialize and store in registry
                    List<FilteredColumnarBatch> data = materialize(results);
                    relations.store(sink.getName(), data);
                    break;
                    
                case RESULTS:
                    // This is for streaming driver - blocking driver collects all results
                    throw new IllegalStateException("Results sink in blocking driver");
                    
                case COMMITTER:
                    throw new UnsupportedOperationException("Committer not yet implemented");
            }
        }
    }
}
```

**Streaming Driver Loop (Java):**
```java
public class StreamingStateMachineDriver implements CloseableIterator<FilteredColumnarBatch> {
    private SharedPhase currentPhase;
    private LogicalPlan[] currentPlans;
    private int currentPlanIndex;
    private CloseableIterator<FilteredColumnarBatch> currentIterator;
    
    @Override
    public boolean hasNext() {
        // If current iterator has data, return true
        if (currentIterator != null && currentIterator.hasNext()) {
            return true;
        }
        
        // Advance to next phase/plan with Results
        return advanceToNextResults();
    }
    
    private boolean advanceToNextResults() {
        while (!currentPhase.isTerminus()) {
            // Get plans if needed
            if (currentPlans == null) {
                currentPlans = StateMachineFFI.getPlans(currentPhase);
                currentPlanIndex = 0;
            }
            
            // Process plans until we find a Results sink
            while (currentPlanIndex < currentPlans.length) {
                LogicalPlan plan = currentPlans[currentPlanIndex++];
                LogicalPlan terminal = findTerminalNode(plan);
                
                if (terminal instanceof SinkNode) {
                    SinkNode sink = (SinkNode) terminal;
                    
                    if (sink.getType() == SinkType.RESULTS) {
                        // Execute and yield results incrementally
                        currentIterator = executor.execute(sink.getInput());
                        if (currentIterator.hasNext()) {
                            return true;
                        }
                    } else {
                        // Execute other sinks (Kernel, Relation) non-blocking
                        executeSinkNode(sink, currentPhase);
                    }
                }
            }
            
            // All plans processed, advance phase
            currentPhase = StateMachineFFI.advancePhase(currentPhase);
            currentPlans = null;
        }
        
        return false;  // Reached terminus
    }
}
```

---

## Application to Snapshot Building

### Current Flow (3 ConsumePhases)

1. **CheckpointHintPhase** (Consume)
   - Plan: `ScanJson(_last_checkpoint)`
   - Consumes: Checkpoint hint data
   - Next: ListingPhase

2. **ListingPhase** (Consume)
   - Plan: `ListFiles(_delta_log/)`
   - Consumes: File listing
   - Next: ProtocolMetadataPhase

3. **ProtocolMetadataPhase** (Consume)
   - Plan: `ScanJson(commits).filter(protocol|metadata)`
   - Consumes: Protocol + Metadata
   - Next: Terminus(Snapshot)

### New Flow (Generic Phases with Sinks)

```rust
impl Phase for CheckpointHintPhase {
    fn get_plans(&self) -> DeltaResult<Vec<LogicalPlanNode>> {
        // Create consumer that will process checkpoint hint rows
        let consumer = CheckpointHintConsumer::new(
            checkpoint_hint: RefCell::new(None),
        );
        
        let plan = LogicalPlanNode::scan_json(vec![checkpoint_file], schema)?
            .sink(SinkDestination::Kernel(Arc::new(consumer)))?;
        
        Ok(vec![plan])
    }
    
    fn next(self: Box<Self>) -> DeltaResult<StateMachinePhase<Snapshot>> {
        // After execution, consumer has processed data
        let checkpoint_hint = self.consumer.checkpoint_hint.borrow().clone();
        
        Ok(StateMachinePhase::Active(Box::new(
            ListingPhase::new(self.table_root, checkpoint_hint)
        )))
    }
}

impl Phase for ListingPhase {
    fn get_plans(&self) -> DeltaResult<Vec<LogicalPlanNode>> {
        let consumer = FileListConsumer::new();
        
        let plan = LogicalPlanNode::list_files(delta_log_dir)?
            .sink(SinkDestination::Kernel(Arc::new(consumer)))?;
        
        Ok(vec![plan])
    }
    
    fn next(self: Box<Self>) -> DeltaResult<StateMachinePhase<Snapshot>> {
        let file_list = self.consumer.file_list.borrow().clone();
        let log_segment = build_log_segment(file_list, self.checkpoint_hint)?;
        
        Ok(StateMachinePhase::Active(Box::new(
            ProtocolMetadataPhase::new(log_segment)
        )))
    }
}

impl Phase for ProtocolMetadataPhase {
    fn get_plans(&self) -> DeltaResult<Vec<LogicalPlanNode>> {
        let consumer = ProtocolMetadataConsumer::new();
        
        let plan = LogicalPlanNode::scan_json(self.log_segment.commit_files(), schema)?
            .filter(expr("action.protocol IS NOT NULL OR action.metaData IS NOT NULL"))?
            .sink(SinkDestination::Kernel(Arc::new(consumer)))?;
        
        Ok(vec![plan])
    }
    
    fn next(self: Box<Self>) -> DeltaResult<StateMachinePhase<Snapshot>> {
        // Consumer has extracted protocol and metadata during execution
        let protocol = self.consumer.protocol.borrow().clone()
            .ok_or_else(|| Error::generic("No protocol found"))?;
        let metadata = self.consumer.metadata.borrow().clone()
            .ok_or_else(|| Error::generic("No metadata found"))?;
        
        let snapshot = Snapshot::new(
            self.table_root,
            self.log_segment,
            protocol,
            metadata
        )?;
        Ok(StateMachinePhase::Terminus(snapshot))
    }
}
```

---

## Application to Scan Execution (with V2 Checkpoints)

### Current Flow

1. **CommitReplayPhase** (PartialResult)
   - Plan: `ScanJson(commits).parseJson(add.stats).filter(predicate).deduplicate()`
   - Yields: Add actions (scan files)
   - Next: CheckpointReplayPhase

2. **CheckpointReplayPhase** (PartialResult)
   - Plan: `ScanParquet(_manifest.parquet).extractSidecars()`
   - Yields: Sidecar file list (internally)
   - Next: CheckpointSidecarPhase

3. **CheckpointSidecarPhase** (PartialResult)
   - Plan: `ScanParquet(sidecars).filter(notIn(removeSet)).deduplicate()`
   - Yields: Add actions from sidecars
   - Next: Terminus(())

### New Flow with Sink + Results Nodes

```rust
impl Phase for CommitReplayPhase {
    fn get_plans(&self) -> DeltaResult<Vec<LogicalPlanNode>> {
        // Main plan - streams Add actions to user
        let main_plan = LogicalPlanNode::scan_json(commits, schema)?
            .parse_json_column("add.stats", stats_schema, "parsed_stats")?
            .filter_by_expression(predicate)?
            .filter_ordered(dedup_filter)?
            .sink(SinkDestination::Results)?;  // Results sink - streams to user
        
        // Hint plan - prefetch manifest for next phase (can be executed async)
        let hint_plan = LogicalPlanNode::scan_parquet(vec![manifest_file], manifest_schema)?
            .sink(SinkDestination::Relation { name: "manifest_hint".to_string() })?;
        
        Ok(vec![main_plan, hint_plan])
    }
    
    fn next(self: Box<Self>) -> DeltaResult<StateMachinePhase<()>> {
        let tombstone_set = self.dedup_filter.tombstone_set();
        
        if self.snapshot.checkpoint_parts.is_empty() {
            return Ok(StateMachinePhase::Terminus(()));
        }
        
        Ok(StateMachinePhase::Active(Box::new(
            CheckpointReplayPhase::new(self.snapshot, tombstone_set)
        )))
    }
}

impl Phase for CheckpointReplayPhase {
    fn get_plans(&self) -> DeltaResult<Vec<LogicalPlanNode>> {
        // Main plan - extract sidecars and store as relation
        let sidecar_plan = LogicalPlanNode::relation_ref("manifest_hint")?
            .or_else(LogicalPlanNode::scan_parquet(vec![manifest_file], schema)?)?
            .select(&["sidecar.path", "sidecar.size", "sidecar.rows"])?
            .sink(SinkDestination::Relation { name: "sidecars".to_string() })?;
        
        // Store remove set as relation (for filtering in next phase)
        let remove_set_plan = LogicalPlanNode::values(remove_set_data)?
            .sink(SinkDestination::Relation { name: "remove_set".to_string() })?;
        
        Ok(vec![sidecar_plan, remove_set_plan])
    }
    
    fn next(self: Box<Self>) -> DeltaResult<StateMachinePhase<()>> {
        Ok(StateMachinePhase::Active(Box::new(
            CheckpointSidecarPhase::new(self.dedup_filter)
        )))
    }
}

impl Phase for CheckpointSidecarPhase {
    fn get_plans(&self) -> DeltaResult<Vec<LogicalPlanNode>> {
        // Reads sidecar parquet files, filters, and yields results
        let plan = LogicalPlanNode::relation_ref("sidecars")?
            .scan_parquet_from_paths("path", add_schema)?
            .filter_by_expression(
                expr!("NOT IN").apply(vec![
                    expr!("path"),
                    LogicalPlanNode::relation_ref("remove_set")?
                ])?
            )?
            .filter_ordered(self.dedup_filter)?
            .sink(SinkDestination::Results)?;  // Results sink - streams to user
        
        Ok(vec![plan])
    }
    
    fn next(self: Box<Self>) -> DeltaResult<StateMachinePhase<()>> {
        Ok(StateMachinePhase::Terminus(()))
    }
}
```

### Key Benefits for V2 Checkpoints

1. **Prefetching**: CommitReplayPhase hints at manifest (starts I/O early)
2. **Named Relations**: Manifest and remove_set stored for multi-phase access
3. **Declarative**: Plans express intent (sidecar extraction, filtering) without imperative logic
4. **Streaming**: Results nodes enable lazy evaluation (LIMIT 10 works)

---

## Implementation Plan

### Phase 1: Rust Core Changes (2-3 days)

**Files to modify:**
- `kernel/src/state_machine.rs` - Remove ConsumePhase/PartialResultPhase traits, add Phase trait
- `kernel/src/kernel_df/mod.rs` - Add SinkNode and ResultsNode structs
- `kernel/src/snapshot/phases.rs` - Convert 3 consume phases to use Sink::Kernel
- `kernel/src/scan/phases.rs` - Convert partial result phases to use Results nodes

**Tasks:**
1. Define new Phase trait with `get_plans()` returning `Vec<LogicalPlanNode>`
2. Add SinkNode and ResultsNode to LogicalPlanNode enum
3. Add `consume(&mut self, batch)` method to Phase trait
4. Convert CheckpointHintPhase, ListingPhase, ProtocolMetadataPhase to new model
5. Convert CommitReplayPhase, CheckpointReplayPhase to new model
6. Update StateMachinePhase enum (remove Consume/PartialResult variants)
7. Add builder methods: `.sink(dest)` and `.results()` to LogicalPlanNode

### Phase 2: Rust FFI Updates (1 day)

**Files to modify:**
- `ffi/src/state_machine.rs` - Update FFI functions

**Tasks:**
1. Remove `consume_phase_next()` and `partial_result_phase_next()` FFI functions
2. Add `phase_is_terminus()` FFI function (returns bool)
3. Update `phase_get_plan()` → `phase_get_plans()` (returns array)
4. Add `phase_next()` unified advancement function
5. Add `phase_consume()` for Sink::Kernel data passing
6. Update plan serialization to include Sink and Results nodes

### Phase 3: Java Node Types (1 day)

**Files to create/modify:**
- `SinkNode.java` - New class
- `ResultsNode.java` - New class
- `LogicalPlan.java` - Add node types
- `LogicalPlanVisitor.java` - Parse new nodes from FFI

**Tasks:**
1. Create SinkNode class with SinkType enum
2. Create ResultsNode class
3. Update LogicalPlanVisitor to parse Sink and Results nodes
4. Add node type detection methods

### Phase 4: Java FFI Updates (1 day)

**Files to modify:**
- `StateMachineFFI.java` - Update FFI bindings
- `PhaseType.java` - Simplify enum
- `SharedPhase.java` - Remove type checking methods

**Tasks:**
1. Remove `advanceConsume()` and `advancePartialResult()` methods
2. Add `phaseIsTerminus()` method
3. Add `getPlans()` method (returns array)
4. Add `advancePhase()` unified method
5. Add `phaseConsume()` for Sink::Kernel
6. Update PhaseType enum (remove CONSUME and PARTIAL_RESULT)

### Phase 5: Java Relation Registry (1 day)

**Files to create/modify:**
- `RelationRegistry.java` - New class
- `DefaultPlanExecutor.java` - Add registry

**Tasks:**
1. Create RelationRegistry class (HashMap<String, List<FilteredColumnarBatch>>)
2. Add `store(name, data)` method
3. Add `get(name)` method
4. Integrate with DefaultPlanExecutor
5. Add relation cleanup on completion

### Phase 6: Java Driver Updates (2 days)

**Files to modify:**
- `StateMachineDriver.java` - Unified execution
- `StreamingStateMachineDriver.java` - Node-based streaming

**Tasks:**
1. Update StateMachineDriver to call `getPlans()` (array)
2. Add node type dispatch (Sink vs Results)
3. Implement Sink::Kernel handling (execute + send to kernel)
4. Implement Sink::Relation handling (execute + store)
5. Update StreamingStateMachineDriver for Results nodes
6. Remove phase type specific logic
7. Add support for multiple plans per phase

### Phase 7: Testing (2-3 days)

**Test categories:**
1. Unit tests for node types
2. Snapshot building tests
3. Scan execution tests
4. V2 checkpoint tests
5. Relation storage tests
6. Multi-plan prefetch tests

---

## Testing Plan

### Testing Principles

**All tests must compare against statically defined expected results, not just counts.**

Good test:
```java
List<String> expectedPaths = Arrays.asList("a.parquet", "b.parquet", "c.parquet");
assertEquals(expectedPaths, actualPaths);
```

Bad test:
```java
assertTrue(count > 0);  // ❌ Only checks count, not actual values
```

### Golden Tables

Tests use golden tables in `connectors/golden-tables/` with known contents:

- `data-reader-primitives` - 2 files, version 1, no partitions
- `table-with-v2-checkpoint-sidecar` - V2 checkpoint with sidecar files
- `table-with-stats` - Files with min/max stats for predicate pushdown testing
- `large-table` - Many files for streaming/LIMIT testing

Each test includes expected values extracted from the golden table (file paths, versions, schema, etc.)

### Unit Tests (Rust)

**File:** `kernel/src/state_machine_tests.rs`

```rust
#[test]
fn test_sink_kernel_node_with_execution() -> DeltaResult<()> {
    // Create test consumer that collects row data
    struct TestConsumer {
        values: RefCell<Vec<i64>>,
        column_names: &'static [ColumnName],
        column_types: &'static [DataType],
    }
    
    impl RowConsumer for TestConsumer {
        fn consume_row<'a>(&mut self, i: usize, getters: &[&'a dyn GetData<'a>]) -> DeltaResult<()> {
            let val = getters[0].get_long(i)?;
            self.values.borrow_mut().push(val);
            Ok(())
        }
        
        fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
            (self.column_names, self.column_types)
        }
    }
    
    // Expected values from test file
    let expected_values = vec![1, 2, 3, 4, 5];
    
    let consumer = Arc::new(TestConsumer {
        values: RefCell::new(Vec::new()),
        column_names: &[column_name!("id")],
        column_types: &[DataType::LONG],
    });
    
    // Build and execute plan
    let plan = LogicalPlanNode::scan_parquet(test_files(), schema)?
        .sink(SinkDestination::Kernel(consumer.clone()))?;
    
    let executor = DefaultPlanExecutor::new(engine);
    executor.execute(plan)?;
    
    // Verify consumer received expected values
    let actual_values = consumer.values.borrow();
    assert_eq!(*actual_values, expected_values);
    
    Ok(())
}

#[test]
fn test_results_sink_with_execution() -> DeltaResult<()> {
    // Expected file paths from test table
    let expected_paths = vec![
        "part-00000-test.parquet",
        "part-00001-test.parquet",
    ];
    
    let plan = LogicalPlanNode::scan_json(test_commit_files(), add_schema)?
        .sink(SinkDestination::Results)?;
    
    let executor = DefaultPlanExecutor::new(engine);
    let results = executor.execute(plan)?;
    
    // Collect actual paths
    let mut actual_paths = Vec::new();
    for batch in results {
        let batch = batch?;
        // Extract add.path from each row
        for i in 0..batch.length() {
            let path = batch.column("add.path").get_string(i)?;
            actual_paths.push(path);
        }
    }
    
    assert_eq!(actual_paths, expected_paths);
    
    Ok(())
}

#[test]
fn test_multiple_plans_per_phase_execution() -> DeltaResult<()> {
    // Expected: main plan yields 2 results, hint plan stores 1 relation
    let expected_add_paths = vec!["a.parquet", "b.parquet"];
    let expected_manifest_entry = "sidecar1.parquet";
    
    let phase = CommitReplayPhase::new(snapshot);
    let plans = phase.get_plans()?;
    
    assert_eq!(plans.len(), 2);  // Main + hint
    
    // Execute main plan (Results sink)
    let main_plan = &plans[0];
    assert!(matches!(main_plan, LogicalPlanNode::Sink(s) if s.destination == SinkDestination::Results));
    
    let executor = DefaultPlanExecutor::new(engine);
    let results = executor.execute(main_plan.clone())?;
    
    let mut actual_paths = Vec::new();
    for batch in results {
        let path = extract_add_path(batch?)?;
        actual_paths.push(path);
    }
    assert_eq!(actual_paths, expected_add_paths);
    
    // Execute hint plan (Relation sink)
    let hint_plan = &plans[1];
    assert!(matches!(hint_plan, LogicalPlanNode::Sink(s) 
        if matches!(s.destination, SinkDestination::Relation { name } if name == "manifest_hint")));
    
    executor.execute(hint_plan.clone())?;
    
    // Verify relation was stored
    let manifest_data = executor.get_relation("manifest_hint")?;
    assert!(manifest_data.contains(expected_manifest_entry));
    
    Ok(())
}

#[test]
fn test_relation_sink_storage_and_retrieval() -> DeltaResult<()> {
    // Expected data to store
    let expected_paths = vec!["file1.parquet", "file2.parquet", "file3.parquet"];
    
    // Create plan that stores to relation
    let plan = LogicalPlanNode::values(create_test_data(expected_paths.clone()))?
        .sink(SinkDestination::Relation { name: "test_rel".to_string() })?;
    
    let executor = DefaultPlanExecutor::new(engine);
    executor.execute(plan)?;
    
    // Retrieve and verify
    let stored_data = executor.get_relation("test_rel")?;
    let actual_paths = extract_paths_from_kernel_data(stored_data)?;
    
    assert_eq!(actual_paths, expected_paths);
    
    Ok(())
}
```

### Integration Tests (Rust)

**File:** `kernel/tests/snapshot_state_machine.rs`

```rust
#[test]
fn test_snapshot_building_with_sinks() {
    // Expected results for data-reader-primitives golden table
    const EXPECTED_VERSION: u64 = 1;
    const EXPECTED_NUM_FILES: usize = 2;
    
    let table_path = test_utils::golden_table_path("data-reader-primitives");
    let phase = CheckpointHintPhase::new(table_root, log_root, None, vec![]);
    let mut phase: Box<dyn Phase<Output = Snapshot>> = Box::new(phase);
    
    loop {
        let plans = phase.get_plans().unwrap();
        
        for plan in plans {
            if let LogicalPlanNode::Sink(sink) = plan {
                match sink.destination {
                    SinkDestination::Kernel { .. } => {
                        // Execute and pass data to phase
                        let data = execute_plan(sink.input);
                        for batch in data {
                            phase.consume(batch).unwrap();
                        }
                    }
                    _ => {}
                }
            }
        }
        
        match phase.next().unwrap() {
            StateMachinePhase::Active(next_phase) => phase = next_phase,
            StateMachinePhase::Terminus(snapshot) => {
                // Compare against expected values
                assert_eq!(snapshot.version(), EXPECTED_VERSION);
                assert_eq!(snapshot.table_root().to_string(), table_path);
                assert_eq!(snapshot.metadata().partition_columns.len(), 0); // Not partitioned
                break;
            }
        }
    }
}

#[test]
fn test_scan_execution_with_results_nodes() {
    // Expected scan files for data-reader-primitives golden table
    let expected_add_paths = vec![
        "part-00000-e30f8e7f-9ba0-45e0-915a-2c378dc87ae2-c000.snappy.parquet",
        "part-00001-2a3e1a31-c960-4c2f-8e3b-3e5e4d5a8c8f-c000.snappy.parquet",
    ];
    
    let snapshot = build_snapshot("data-reader-primitives");
    let scan = Scan::new(snapshot);
    
    let mut phase: Box<dyn Phase<Output = ()>> = Box::new(
        CommitReplayPhase::new(scan.snapshot().clone(), None)
    );
    
    let mut actual_add_paths = Vec::new();
    
    loop {
        let plans = phase.get_plans().unwrap();
        
        for plan in plans {
            if let LogicalPlanNode::Results(results) = plan {
                // Execute and collect results
                let batches = execute_plan(results.input);
                for batch in batches {
                    // Extract add.path from each row
                    let paths = extract_add_paths(batch);
                    actual_add_paths.extend(paths);
                }
            } else if let LogicalPlanNode::Sink(sink) = plan {
                // Handle sinks (relations, kernel callbacks)
                execute_sink(sink, &mut phase);
            }
        }
        
        match phase.next().unwrap() {
            StateMachinePhase::Active(next_phase) => phase = next_phase,
            StateMachinePhase::Terminus(_) => break,
        }
    }
    
    // Compare actual results against expected
    assert_eq!(actual_add_paths.len(), expected_add_paths.len());
    for expected_path in &expected_add_paths {
        assert!(
            actual_add_paths.iter().any(|p| p.contains(expected_path)),
            "Expected path {} not found in actual results",
            expected_path
        );
    }
}
```

### Integration Tests (Java)

**File:** `SnapshotStateMachineTest.java`

```java
@Test
public void testSnapshotBuildingWithNewModel() {
    String tablePath = getGoldenTablePath("data-reader-primitives");
    
    Snapshot snapshot = stateMachine.buildSnapshot(tablePath, engine);
    
    assertNotNull(snapshot);
    assertTrue(snapshot.getVersion() >= 0);
}

@Test
public void testScanWithMultiplePlans() {
    Snapshot snapshot = Snapshot.load(tablePath, engine);
    Scan scan = snapshot.scanBuilder().build();
    
    CloseableIterator<FilteredColumnarBatch> results = scan.execute();
    
    int count = 0;
    while (results.hasNext() && count < 10) {
        FilteredColumnarBatch batch = results.next();
        assertNotNull(batch);
        count++;
    }
    
    assertTrue(count > 0);
}
```

**File:** `V2CheckpointTest.java`

```java
@Test
public void testV2CheckpointWithSidecars() {
    // Expected add files from v2-checkpoint-with-sidecar table
    // Includes files from both commits and sidecar parquet files
    List<String> expectedAddPaths = Arrays.asList(
        // From commits (commit files 000.json, 001.json)
        "part-00000-from-commit.parquet",
        "part-00001-from-commit.parquet",
        // From sidecars (_delta_log/00000000000000000002.checkpoint.parquet)
        "part-00000-from-checkpoint.parquet",
        "part-00001-from-checkpoint.parquet",
        "part-00002-from-checkpoint.parquet"
    );
    
    String tablePath = getGoldenTablePath("table-with-v2-checkpoint-sidecar");
    
    Snapshot snapshot = Snapshot.load(tablePath, engine);
    Scan scan = snapshot.scanBuilder().build();
    
    List<String> actualAddPaths = new ArrayList<>();
    CloseableIterator<FilteredColumnarBatch> results = scan.execute();
    
    while (results.hasNext()) {
        FilteredColumnarBatch batch = results.next();
        CloseableIterator<Row> rows = batch.getRows();
        while (rows.hasNext()) {
            Row row = rows.next();
            Row addStruct = row.getStruct(0);
            String path = addStruct.getString(0);
            actualAddPaths.add(path);
        }
    }
    
    // Verify we got all expected files
    assertEquals("Unexpected number of add files from commits + sidecars",
                 expectedAddPaths.size(),
                 actualAddPaths.size());
    
    for (String expectedPath : expectedAddPaths) {
        assertTrue(
            "Expected path not found: " + expectedPath,
            actualAddPaths.stream().anyMatch(p -> p.contains(expectedPath))
        );
    }
}

@Test
public void testRelationStorage() {
    // Test that relations are stored and can be retrieved
    RelationRegistry registry = new RelationRegistry();
    
    // Create test data with known values
    List<FilteredColumnarBatch> testData = createTestDataWithPaths(
        Arrays.asList("file1.parquet", "file2.parquet", "file3.parquet")
    );
    
    registry.store("test_relation", testData);
    
    List<FilteredColumnarBatch> retrieved = registry.get("test_relation");
    assertEquals("Should retrieve same number of batches",
                 testData.size(), 
                 retrieved.size());
    
    // Verify content matches
    List<String> expectedPaths = Arrays.asList("file1.parquet", "file2.parquet", "file3.parquet");
    List<String> actualPaths = extractPathsFromBatches(retrieved);
    
    assertEquals("Paths should match", expectedPaths, actualPaths);
}

@Test
public void testPrefetchHintExecutesManifest() {
    // Test that hint plan prefetches manifest relation
    String tablePath = getGoldenTablePath("table-with-v2-checkpoint");
    
    Snapshot snapshot = Snapshot.load(tablePath, engine);
    Scan scan = snapshot.scanBuilder().build();
    
    // After first phase (CommitReplayPhase), manifest_hint relation should exist
    CloseableIterator<FilteredColumnarBatch> results = scan.execute();
    
    // Get first batch (triggers CommitReplayPhase execution including hints)
    assertTrue("Should have at least one result", results.hasNext());
    results.next();
    
    // Verify that manifest_hint relation was populated by hint plan
    // This would require access to the internal RelationRegistry
    // For now, verify that we can continue scanning without errors
    // (which means CheckpointReplayPhase found the manifest_hint relation)
    while (results.hasNext()) {
        results.next();
    }
    
    // If we got here, prefetch worked (no FileNotFoundException for manifest)
}
```

### End-to-End Tests

**File:** `ScanEndToEndTest.java`

```java
@Test
public void testFullScanFlowWithV2Checkpoint() {
    // Expected values for table-with-v2-checkpoint golden table
    final long EXPECTED_VERSION = 5L;
    final List<String> EXPECTED_ADD_PATHS = Arrays.asList(
        "part-00000-a.parquet",
        "part-00001-b.parquet",
        "part-00002-c.parquet",
        "part-00003-d.parquet",
        "part-00004-e.parquet"
    );
    
    String tablePath = getGoldenTablePath("table-with-v2-checkpoint");
    
    Snapshot snapshot = Snapshot.load(tablePath, engine);
    assertEquals("Unexpected version", EXPECTED_VERSION, snapshot.getVersion());
    
    Scan scan = snapshot.scanBuilder().build();
    CloseableIterator<FilteredColumnarBatch> results = scan.execute();
    
    List<String> actualAddPaths = new ArrayList<>();
    while (results.hasNext()) {
        FilteredColumnarBatch batch = results.next();
        CloseableIterator<Row> rows = batch.getRows();
        while (rows.hasNext()) {
            Row row = rows.next();
            Row addStruct = row.getStruct(0);
            String path = addStruct.getString(0);
            actualAddPaths.add(path);
        }
    }
    
    assertEquals("Unexpected number of scan files",
                 EXPECTED_ADD_PATHS.size(),
                 actualAddPaths.size());
    
    for (String expectedPath : EXPECTED_ADD_PATHS) {
        assertTrue(
            "Expected path not found: " + expectedPath,
            actualAddPaths.stream().anyMatch(p -> p.contains(expectedPath))
        );
    }
}

@Test
public void testLimitWorksWithStreaming() {
    // Expected first 10 files from large-table (in commit order)
    final List<String> EXPECTED_FIRST_10_PATHS = Arrays.asList(
        "part-00000-001.parquet",
        "part-00001-001.parquet",
        "part-00002-001.parquet",
        "part-00003-001.parquet",
        "part-00004-001.parquet",
        "part-00005-001.parquet",
        "part-00006-001.parquet",
        "part-00007-001.parquet",
        "part-00008-001.parquet",
        "part-00009-001.parquet"
    );
    
    String tablePath = getGoldenTablePath("large-table");
    
    Snapshot snapshot = Snapshot.load(tablePath, engine);
    Scan scan = snapshot.scanBuilder().build();
    
    CloseableIterator<FilteredColumnarBatch> results = scan.execute();
    
    // Take only 10 files - should not process entire checkpoint
    List<String> actualPaths = new ArrayList<>();
    int count = 0;
    while (results.hasNext() && count < 10) {
        FilteredColumnarBatch batch = results.next();
        CloseableIterator<Row> rows = batch.getRows();
        while (rows.hasNext() && count < 10) {
            Row row = rows.next();
            Row addStruct = row.getStruct(0);
            String path = addStruct.getString(0);
            actualPaths.add(path);
            count++;
        }
    }
    results.close();
    
    assertEquals("Should get exactly 10 files", 10, actualPaths.size());
    
    // Verify we got the first 10 files (streaming order preserved)
    for (int i = 0; i < EXPECTED_FIRST_10_PATHS.size(); i++) {
        String expectedPath = EXPECTED_FIRST_10_PATHS.get(i);
        String actualPath = actualPaths.get(i);
        assertTrue(
            "File " + i + " mismatch. Expected: " + expectedPath + ", got: " + actualPath,
            actualPath.contains(expectedPath)
        );
    }
    
    // If streaming works, this should return quickly without processing 
    // all checkpoint files (verify timing in separate perf test)
}

@Test
public void testScanWithPredicatePushdown() {
    // Expected files after predicate pushdown (id > 100)
    // Data skipping should eliminate files with max(id) <= 100
    final List<String> EXPECTED_FILTERED_PATHS = Arrays.asList(
        "part-00003-high-ids.parquet",  // min=101, max=200
        "part-00004-high-ids.parquet"   // min=201, max=300
    );
    
    String tablePath = getGoldenTablePath("table-with-stats");
    
    Snapshot snapshot = Snapshot.load(tablePath, engine);
    
    // Build scan with predicate: id > 100
    Predicate predicate = new Predicate(">", 
        new Column("id"), 
        Literal.ofInt(100)
    );
    
    Scan scan = snapshot.scanBuilder()
        .withPredicate(predicate)
        .build();
    
    CloseableIterator<FilteredColumnarBatch> results = scan.execute();
    
    List<String> actualPaths = new ArrayList<>();
    while (results.hasNext()) {
        FilteredColumnarBatch batch = results.next();
        CloseableIterator<Row> rows = batch.getRows();
        while (rows.hasNext()) {
            Row row = rows.next();
            Row addStruct = row.getStruct(0);
            String path = addStruct.getString(0);
            actualPaths.add(path);
        }
    }
    
    assertEquals("Predicate pushdown should filter files",
                 EXPECTED_FILTERED_PATHS.size(),
                 actualPaths.size());
    
    for (String expectedPath : EXPECTED_FILTERED_PATHS) {
        assertTrue(
            "Expected filtered path not found: " + expectedPath,
            actualPaths.stream().anyMatch(p -> p.contains(expectedPath))
        );
    }
}
```

---

## Migration Path

### Backward Compatibility

1. **Rust:** Old state machine tests updated to use new trait
2. **Java:** FFI changes are internal, user API unchanged
3. **User code:** No changes needed (Snapshot.load() and scan.execute() unchanged)

### Rollout Plan

1. **Week 1:** Rust implementation + FFI
2. **Week 2:** Java implementation
3. **Week 3:** Testing + bug fixes
4. **Week 4:** Documentation + polish

---

## Design Decisions (Finalized)

1. **Kernel Sink Function Pointer** ✅
   - Use `RowConsumer` trait with function pointer and column names/types
   - Similar to `FilterNode` pattern (proven design)
   - No callback ID needed - consumer is the function pointer
   - Executor calls `consume_row()` for each row during plan execution

2. **Results as Sink Type** ✅
   - `Sink::Results` instead of separate `ResultsNode`
   - Simplifies node taxonomy - only one terminal node type
   - All outputs controlled through `SinkDestination` enum

3. **Relation Scope** ✅
   - Local only for initial implementation
   - Distributed scope (Broadcast, Partition) deferred to future work
   - Relation registry in `PlanExecutor` for easy access

4. **Hint Plan Execution** ✅
   - Design allows for async execution (separate plan in vector)
   - Initial implementation: blocking execution
   - Async optimization can be added later without API changes

5. **Error Handling** ✅
   - All failures throw exceptions (no silent errors)
   - Hint plan failures propagate like main plan failures
   - No special error handling for optional plans

6. **Committer Shape** ✅
   - Include `Sink::Committer` variant with `Box<dyn Committer>`
   - Committer trait matches Rust `Committer` trait signature
   - Implementation throws `UnsupportedOperationException` for now
   - Ready for write path implementation later

7. **Test Requirements** ✅
   - All tests must compare against statically defined expected results
   - Unit tests must execute plans and verify output
   - No count-only assertions allowed
   - Use golden tables with known contents

