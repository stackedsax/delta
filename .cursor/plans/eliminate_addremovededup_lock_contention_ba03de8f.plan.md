---
name: Eliminate KDF Lock Contention
overview: Zero per-batch locking via stream-owned state. Generic StateCollector<S> for both Filter and Consumer KDFs. Channel-based collection supporting single and multi-partition execution. Simple ExecutionStatus enum for advance().
todos:
  - id: add-generic-state-collector
    content: Add generic StateCollector<S> with channel-based collection
    status: pending
  - id: add-generic-owned-state
    content: Add generic OwnedState<S> with auto-deposit on Drop
    status: pending
  - id: update-add-remove-dedup
    content: Change AddRemoveDedupState.seen_keys from Arc<Mutex<HashSet>> to HashSet
    status: pending
  - id: add-merge-method
    content: Add merge() method to AddRemoveDedupState for combining partition states
    status: pending
  - id: update-filter-by-kdf
    content: Update FilterByKDF with state_factory and create_owned_state()/take_all() API
    status: pending
  - id: update-consume-by-kdf
    content: Update ConsumeByKDF with same pattern (state_factory, collector)
    status: pending
  - id: update-kdf-filter-exec
    content: Update KdfFilterExec to use create_owned_state() per partition
    status: pending
  - id: update-kdf-consume-exec
    content: Update ConsumeKdfExec to use create_owned_state() per partition
    status: pending
  - id: add-execution-status
    content: Add ExecutionStatus C-style enum (Ok, Failed)
    status: pending
  - id: simplify-advance-signature
    content: Change advance() to take ExecutionStatus instead of DeltaResult<DeclarativePlanNode>
    status: pending
  - id: remove-extract-kdf-state
    content: Remove extract_kdf_state - use take_all() directly on KDF
    status: pending
  - id: update-scan-build-state
    content: Update ScanBuildState to hold FilterByKDF/ConsumeByKDF directly
    status: pending
  - id: verify-tests
    content: Run existing tests to verify correctness
    status: pending
---

# Eliminate AddRemoveDedup Lock Contention

## Problem

Current architecture has **double locking** on every batch:

```
Per-batch execution path:
  1. Lock outer Arc<Mutex<FilterKdfState>>     ← LOCK #1
  2. Lock inner Arc<Mutex<HashSet>>            ← LOCK #2  
  3. Access HashSet
  4. Unlock inner
  5. Unlock outer
```

## Solution: Stream-Owned State

Each stream **owns** its state during execution. Zero locking on the hot path. States collected via channel and merged after execution.

```
Per-batch execution path:
  1. state.apply() directly on owned HashSet   ← ZERO LOCKS!
```

## Key Design Principles

1. **Zero per-batch locking** - streams own their state
2. **Channel-based collection** - guaranteed delivery via mpsc
3. **Verification** - created count == deposited count
4. **Multi-partition ready** - same API for 1 or N partitions
5. **Simple advance()** - `ExecutionStatus::Ok`, `FileNotFound`, or `Fatal`

---

## Implementation Details

### 1. AddRemoveDedupState - Plain HashSet + Merge

**File**: `kernel/src/plans/kdf_state/filter/add_remove_dedup.rs`

```rust
use std::collections::HashSet;

/// State with NO synchronization - owned by stream
pub struct AddRemoveDedupState {
    seen_keys: HashSet<FileActionKey>,
}

impl Default for AddRemoveDedupState {
    fn default() -> Self {
        Self { seen_keys: HashSet::new() }
    }
}

impl AddRemoveDedupState {
    pub fn new() -> Self {
        Self::default()
    }

    /// Apply dedup filter - direct HashSet access, ZERO LOCKING!
    #[inline]
    pub fn apply(
        &mut self,
        batch: &dyn EngineData,
        selection: BooleanArray,
    ) -> DeltaResult<BooleanArray> {
        // Direct access to self.seen_keys - no lock needed!
        // ... existing logic using &mut self.seen_keys ...
    }

    /// Merge another state's keys into this one.
    /// Used after parallel execution to combine partition states.
    pub fn merge(&mut self, other: Self) {
        self.seen_keys.extend(other.seen_keys);
    }

    pub fn to_checkpoint_dedup_state(&self) -> CheckpointDedupState {
        CheckpointDedupState::from_hashset(self.seen_keys.clone())
    }

    // ... other methods without locking ...
}
```

### 2. Default for FilterKdfState

**File**: `kernel/src/plans/kdf_state/filter/mod.rs`

```rust
impl Default for FilterKdfState {
    fn default() -> Self {
        Self::AddRemoveDedup(AddRemoveDedupState::new())
    }
}
```

### 3. Generic StateCollector<S> - Reused by All KDFs

**File**: `kernel/src/plans/kdf_state/collector.rs` (new file)

```rust
use std::sync::mpsc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

/// Generic state collector for any KDF state type.
/// Collects states from multiple partitions via channel.
/// Verifies all created states are deposited.
pub struct StateCollector<S: Send + 'static> {
    sender: mpsc::Sender<S>,
    receiver: Mutex<mpsc::Receiver<S>>,
    created: AtomicUsize,
}

impl<S: Send + 'static> StateCollector<S> {
    pub fn new() -> Self {
        let (sender, receiver) = mpsc::channel();
        Self {
            sender,
            receiver: Mutex::new(receiver),
            created: AtomicUsize::new(0),
        }
    }

    /// Get a sender for depositing state (cloned to OwnedState)
    pub fn sender(&self) -> mpsc::Sender<S> {
        self.sender.clone()
    }

    /// Increment created counter (called when OwnedState is created)
    pub fn increment_created(&self) {
        self.created.fetch_add(1, Ordering::SeqCst);
    }

    /// Drain all deposited states and verify count matches created.
    pub fn take_all(&self) -> DeltaResult<Vec<S>> {
        let created = self.created.load(Ordering::SeqCst);
        let receiver = self.receiver.lock().expect("receiver lock poisoned");
        
        let mut states = Vec::with_capacity(created);
        while let Ok(state) = receiver.try_recv() {
            states.push(state);
        }
        
        if states.len() != created {
            return Err(Error::generic(format!(
                "State collection failed: created {}, deposited {}",
                created, states.len()
            )));
        }
        
        Ok(states)
    }
}

impl<S: Send + 'static> Default for StateCollector<S> {
    fn default() -> Self {
        Self::new()
    }
}
```

### 4. Generic OwnedState<S> - Auto-Deposit on Drop

**File**: `kernel/src/plans/kdf_state/owned.rs` (new file)

```rust
use std::sync::mpsc;

/// Generic owned state handle given to streams.
/// Automatically deposits state via channel when dropped.
/// 
/// Used by both FilterByKDF and ConsumeByKDF.
pub struct OwnedState<S: Default + Send + 'static> {
    state: S,
    sender: mpsc::Sender<S>,
}

impl<S: Default + Send + 'static> OwnedState<S> {
    pub(crate) fn new(state: S, sender: mpsc::Sender<S>) -> Self {
        Self { state, sender }
    }

    /// Get mutable reference to inner state.
    /// **ZERO LOCKING** - direct access to owned state!
    #[inline]
    pub fn state_mut(&mut self) -> &mut S {
        &mut self.state
    }

    /// Get reference to inner state.
    pub fn state(&self) -> &S {
        &self.state
    }
}

impl<S: Default + Send + 'static> Drop for OwnedState<S> {
    fn drop(&mut self) {
        // Auto-deposit via channel - guaranteed delivery
        let state = std::mem::take(&mut self.state);
        let _ = self.sender.send(state);
    }
}

// Type aliases for convenience
pub type OwnedFilterState = OwnedState<FilterKdfState>;
pub type OwnedConsumerState = OwnedState<ConsumerKdfState>;
```

### 4b. OwnedFilterState Extensions

```rust
impl OwnedState<FilterKdfState> {
    /// Apply the filter to a batch.
    /// **ZERO LOCKING** - direct access to owned state!
    #[inline]
    pub fn apply(
        &mut self,
        batch: &dyn EngineData,
        selection: BooleanArray,
    ) -> DeltaResult<BooleanArray> {
        self.state.apply(batch, selection)
    }
}
```

### 4c. OwnedConsumerState Extensions

```rust
impl OwnedState<ConsumerKdfState> {
    /// Apply the consumer to a batch.
    /// Returns true to continue, false to break.
    /// **ZERO LOCKING** - direct access to owned state!
    #[inline]
    pub fn apply(&mut self, batch: &dyn EngineData) -> DeltaResult<bool> {
        self.state.apply(batch)
    }
}
```

### 5. FilterByKDF - Clean Public API

**File**: `kernel/src/plans/nodes.rs`

```rust
use std::sync::Arc;

/// Filter rows using a kernel-defined function (KDF).
#[derive(Clone)]
pub struct FilterByKDF {
    /// Factory function to create fresh state for each partition
    state_factory: Arc<dyn Fn() -> FilterKdfState + Send + Sync>,
    
    /// Collector for partition states (shared via Arc)
    state_collector: Arc<StateCollector<FilterKdfState>>,
}

impl FilterByKDF {
    /// Create a new AddRemoveDedup filter.
    pub fn add_remove_dedup() -> Self {
        Self {
            state_factory: Arc::new(|| {
                FilterKdfState::AddRemoveDedup(AddRemoveDedupState::new())
            }),
            state_collector: Arc::new(StateCollector::new()),
        }
    }

    /// Create a new CheckpointDedup filter with pre-seeded keys.
    pub fn checkpoint_dedup_with_keys(keys: HashSet<FileActionKey>) -> Self {
        Self {
            state_factory: Arc::new(move || {
                FilterKdfState::CheckpointDedup(CheckpointDedupState::from_hashset(keys.clone()))
            }),
            state_collector: Arc::new(StateCollector::new()),
        }
    }

    // ==========================================
    // CLEAN PUBLIC API
    // ==========================================

    /// Create fresh owned state for a partition.
    /// 
    /// Called by engine for each `execute(partition, ctx)` call.
    /// Each partition gets its own independent state (own HashSet).
    pub fn create_owned_state(&self) -> OwnedFilterState {
        self.state_collector.increment_created();
        OwnedFilterState::new(
            (self.state_factory)(),
            self.state_collector.sender(),
        )
    }

    /// Extract all partition states with verification.
    /// 
    /// Called after ALL partitions have completed execution.
    /// Verifies created == deposited.
    pub fn take_all(&self) -> DeltaResult<Vec<FilterKdfState>> {
        self.state_collector.take_all()
    }

    /// Extract and merge all partition states (convenience for AddRemoveDedup).
    pub fn take_merged_state(&self) -> DeltaResult<FilterKdfState> {
        let states = self.take_all()?;
        
        if states.is_empty() {
            return Ok(FilterKdfState::default());
        }
        
        if states.len() == 1 {
            return Ok(states.into_iter().next().unwrap());
        }
        
        // Multiple partitions - merge all AddRemoveDedupStates
        let mut merged = AddRemoveDedupState::new();
        for state in states {
            if let FilterKdfState::AddRemoveDedup(s) = state {
                merged.merge(s);
            }
        }
        Ok(FilterKdfState::AddRemoveDedup(merged))
    }

    /// Determine if this KDF is parallel-safe.
    pub fn is_parallel_safe(&self) -> bool {
        let temp = (self.state_factory)();
        match temp {
            FilterKdfState::AddRemoveDedup(_) => false, // Stateful
            FilterKdfState::CheckpointDedup(_) => true, // Read-only
            FilterKdfState::PartitionPrune(_) => true,  // Stateless
        }
    }
}
```

### 5b. ConsumeByKDF - Same Pattern

**File**: `kernel/src/plans/nodes.rs`

```rust
/// Consume rows using a kernel-defined function (KDF).
/// Returns continue/break signal per batch.
#[derive(Clone)]
pub struct ConsumeByKDF {
    /// Factory function to create fresh state for each partition
    state_factory: Arc<dyn Fn() -> ConsumerKdfState + Send + Sync>,
    
    /// Collector for partition states (shared via Arc)
    state_collector: Arc<StateCollector<ConsumerKdfState>>,
}

impl ConsumeByKDF {
    /// Create a new LogSegmentBuilder consumer.
    pub fn log_segment_builder(log_root: Url, end_version: Option<Version>) -> Self {
        Self {
            state_factory: Arc::new(move || {
                ConsumerKdfState::LogSegmentBuilder(
                    LogSegmentBuilderState::new(log_root.clone(), end_version, None)
                )
            }),
            state_collector: Arc::new(StateCollector::new()),
        }
    }

    /// Create a new MetadataProtocolReader consumer.
    pub fn metadata_protocol_reader() -> Self {
        Self {
            state_factory: Arc::new(|| {
                ConsumerKdfState::MetadataProtocolReader(MetadataProtocolReaderState::new())
            }),
            state_collector: Arc::new(StateCollector::new()),
        }
    }

    /// Create a new SidecarCollector consumer.
    pub fn sidecar_collector(log_root: Url) -> Self {
        Self {
            state_factory: Arc::new(move || {
                ConsumerKdfState::SidecarCollector(SidecarCollectorState::new(log_root.clone()))
            }),
            state_collector: Arc::new(StateCollector::new()),
        }
    }

    // ==========================================
    // CLEAN PUBLIC API (same pattern as FilterByKDF)
    // ==========================================

    /// Create fresh owned state for a partition.
    pub fn create_owned_state(&self) -> OwnedConsumerState {
        self.state_collector.increment_created();
        OwnedConsumerState::new(
            (self.state_factory)(),
            self.state_collector.sender(),
        )
    }

    /// Extract all partition states with verification.
    pub fn take_all(&self) -> DeltaResult<Vec<ConsumerKdfState>> {
        self.state_collector.take_all()
    }

    /// Extract single state (for single-partition consumers).
    pub fn take_single(&self) -> DeltaResult<ConsumerKdfState> {
        let mut states = self.take_all()?;
        if states.len() != 1 {
            return Err(Error::generic(format!(
                "Expected single state, got {}", states.len()
            )));
        }
        Ok(states.remove(0))
    }
}
```

### 6. KdfFilterExec - Use OwnedFilterState

**File**: `kernel-datafusion/src/exec/kdf_filter.rs`

```rust
pub struct KdfFilterExec {
    child: Arc<dyn ExecutionPlan>,
    kdf: FilterByKDF,
    is_parallel_safe: bool,
    properties: PlanProperties,
}

impl ExecutionPlan for KdfFilterExec {
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        if !self.is_parallel_safe && partition != 0 {
            return Err(DataFusionError::Internal(
                "Non-parallel-safe KDF can only execute on partition 0".to_string()
            ));
        }
        
        let child_stream = self.child.execute(partition, context)?;
        let schema = child_stream.schema();
        
        // Each partition gets its own fresh state!
        let state = self.kdf.create_owned_state();
        
        Ok(Box::pin(KdfFilterStream {
            schema,
            input: child_stream,
            state,
        }))
    }
    
    // ... other methods ...
}

struct KdfFilterStream {
    schema: ArrowSchemaRef,
    input: SendableRecordBatchStream,
    state: OwnedFilterState,  // OWNED - no Arc, no Mutex!
}

impl Stream for KdfFilterStream {
    type Item = DfResult<RecordBatch>;
    
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.input.poll_next_unpin(cx) {
            Poll::Ready(Some(Ok(batch))) => {
                // =========================================
                // HOT PATH - ZERO LOCKING!
                // =========================================
                let selection = BooleanArray::from(vec![true; batch.num_rows()]);
                let engine_data = ArrowEngineData::new(batch.clone());
                
                let filtered_selection = match self.state.apply(&engine_data, selection) {
                    Ok(sel) => sel,
                    Err(e) => return Poll::Ready(Some(Err(DataFusionError::External(Box::new(e))))),
                };
                
                match filter_record_batch(&batch, &filtered_selection) {
                    Ok(filtered) => Poll::Ready(Some(Ok(filtered))),
                    Err(e) => Poll::Ready(Some(Err(DataFusionError::ArrowError(Box::new(e), None)))),
                }
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(None) => Poll::Ready(None),  // Drop auto-deposits state
            Poll::Pending => Poll::Pending,
        }
    }
}
```

### 6b. ConsumeKdfExec - Same Pattern

**File**: `kernel-datafusion/src/exec/kdf_consume.rs`

```rust
pub struct ConsumeKdfExec {
    child: Arc<dyn ExecutionPlan>,
    kdf: ConsumeByKDF,
    properties: PlanProperties,
}

impl ExecutionPlan for ConsumeKdfExec {
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        let child_stream = self.child.execute(partition, context)?;
        let schema = child_stream.schema();
        
        // Each partition gets its own fresh state!
        let state = self.kdf.create_owned_state();
        
        Ok(Box::pin(ConsumeKdfStream {
            schema,
            input: child_stream,
            state,
            should_continue: true,
        }))
    }
}

struct ConsumeKdfStream {
    schema: ArrowSchemaRef,
    input: SendableRecordBatchStream,
    state: OwnedConsumerState,  // OWNED - no Arc, no Mutex!
    should_continue: bool,
}

impl Stream for ConsumeKdfStream {
    type Item = DfResult<RecordBatch>;
    
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if !self.should_continue {
            return Poll::Ready(None);
        }
        
        match self.input.poll_next_unpin(cx) {
            Poll::Ready(Some(Ok(batch))) => {
                // =========================================
                // HOT PATH - ZERO LOCKING!
                // =========================================
                let engine_data = ArrowEngineData::new(batch.clone());
                
                match self.state.apply(&engine_data) {
                    Ok(true) => Poll::Ready(Some(Ok(batch))),  // Continue
                    Ok(false) => {
                        self.should_continue = false;
                        Poll::Ready(None)  // Break
                    }
                    Err(e) => Poll::Ready(Some(Err(DataFusionError::External(Box::new(e))))),
                }
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(None) => Poll::Ready(None),  // Drop auto-deposits state
            Poll::Pending => Poll::Pending,
        }
    }
}
```

### 7. ExecutionStatus - Simple C-Style Enum

**File**: `kernel/src/plans/state_machines.rs`

```rust
/// Simple execution result for advance().
/// Engine handles detailed error logging separately.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum ExecutionStatus {
    /// Execution completed successfully
    Ok,
    /// File not found - may be recoverable depending on phase
    /// (e.g., _last_checkpoint is optional)
    FileNotFound,
    /// Fatal error - execution cannot continue
    Fatal,
}

impl ExecutionStatus {
    /// Check if this status represents success
    pub fn is_ok(&self) -> bool {
        matches!(self, Self::Ok)
    }
    
    /// Check if this is a recoverable error
    pub fn is_recoverable(&self) -> bool {
        matches!(self, Self::FileNotFound)
    }
    
    /// Check if this is a fatal error
    pub fn is_fatal(&self) -> bool {
        matches!(self, Self::Fatal)
    }
}
```

### 7b. Engine Converts Errors to ExecutionStatus

```rust
// Engine execution wrapper
async fn execute_plan(plan: &DeclarativePlanNode) -> ExecutionStatus {
    match self.execute_internal(plan).await {
        Ok(()) => ExecutionStatus::Ok,
        Err(e) if is_file_not_found(&e) => {
            log::debug!("File not found: {}", e);
            ExecutionStatus::FileNotFound
        }
        Err(e) => {
            log::error!("Execution failed: {}", e);
            ExecutionStatus::Fatal
        }
    }
}

fn is_file_not_found(e: &DataFusionError) -> bool {
    // Check if error is file not found (ObjectStore NotFound, etc.)
    matches!(e, DataFusionError::ObjectStore(object_store::Error::NotFound { .. }))
}
```

### 8. Simplified advance() Signature

**File**: `kernel/src/plans/state_machines.rs`

```rust
pub trait StateMachine {
    type Result;
    
    fn get_plan(&self) -> DeltaResult<DeclarativePlanNode>;
    
    /// Advance with simple status - no plan return needed!
    fn advance(&mut self, status: ExecutionStatus) -> DeltaResult<AdvanceResult<Self::Result>>;
}

impl ScanStateMachine {
    pub fn advance(
        &mut self,
        status: ExecutionStatus,
    ) -> DeltaResult<AdvanceResult<ScanMetadataResult>> {
        // Handle fatal errors
        if status.is_fatal() {
            return Err(Error::generic("Plan execution failed"));
        }

        // NO extract_kdf_state() needed!
        // State automatically available via dedup_filter

        match &self.phase {
            ScanPhase::Commit(_) => {
                // Checkpoint phase needs the merged dedup state
                // ...
            }
            // ... other phases ...
        }
    }
}

impl SnapshotStateMachine {
    pub fn advance(
        &mut self,
        status: ExecutionStatus,
    ) -> DeltaResult<AdvanceResult<Snapshot>> {
        match &self.phase {
            SnapshotPhase::CheckpointHint(_) => {
                // FileNotFound is OK here - _last_checkpoint is optional
                match status {
                    ExecutionStatus::Ok => {
                        // Extract checkpoint hint from consumer state
                        // ...
                    }
                    ExecutionStatus::FileNotFound => {
                        // Continue without hint - this is fine
                        // ...
                    }
                    ExecutionStatus::Fatal => {
                        return Err(Error::generic("Failed to read checkpoint hint"));
                    }
                }
            }
            SnapshotPhase::ListFiles(_) => {
                // FileNotFound is fatal here
                if !status.is_ok() {
                    return Err(Error::generic("Failed to list log files"));
                }
                // ...
            }
            // ... other phases ...
        }
    }
}
```

### 9. ScanBuildState - Hold FilterByKDF Directly

**File**: `kernel/src/plans/state_machines.rs`

```rust
pub struct ScanBuildState {
    snapshot: SnapshotRef,
    state_info: Arc<StateInfo>,
    
    /// Dedup filter - holds state internally
    pub dedup_filter: FilterByKDF,
    
    // ... other fields ...
}

impl ScanBuildState {
    fn new(snapshot: SnapshotRef, state_info: Arc<StateInfo>) -> DeltaResult<Self> {
        Ok(Self {
            snapshot,
            state_info,
            dedup_filter: FilterByKDF::add_remove_dedup(),
            // ...
        })
    }
}

// Plan creation - just clone (shares collector via Arc)
fn create_commit_plan(state: &ScanBuildState) -> CommitPhasePlan {
    CommitPhasePlan {
        dedup_filter: state.dedup_filter.clone(),
        // ...
    }
}

// Checkpoint phase - get merged state
fn create_checkpoint_plan(&self) -> DeltaResult<CheckpointPlan> {
    let merged = self.state.dedup_filter.take_merged_state()?;
    
    let checkpoint_dedup = match merged {
        FilterKdfState::AddRemoveDedup(s) => s.to_checkpoint_dedup_state(),
        _ => CheckpointDedupState::new(),
    };
    
    // ...
}
```

---

## Execution Flow

### Single Partition (Sequential Dedup)

```
State Machine                    Engine
     │                              │
     │  get_plan()                  │
     ├─────────────────────────────►│
     │  CommitPhasePlan {           │
     │    dedup_filter: FilterByKDF │
     │  }                           │
     │◄─────────────────────────────┤
     │                              │
     │                    execute(partition=0, ctx)
     │                              │
     │                    ┌─────────┴─────────┐
     │                    │ create_owned_state()
     │                    │ created++ = 1     │
     │                    │                   │
     │                    │ Stream processes  │
     │                    │ (ZERO LOCKING)    │
     │                    │                   │
     │                    │ Drop → channel    │
     │                    └─────────┬─────────┘
     │                              │
     │  advance(ExecutionStatus::Ok)│
     ├─────────────────────────────►│
     │                              │
     │  take_merged_state()         │
     │  verify: 1 == 1 ✓            │
     │  return single state         │
     │                              │
```

### Multi-Partition (Parallel Dedup)

```
State Machine                    Engine
     │                              │
     │  get_plan()                  │
     ├─────────────────────────────►│
     │                              │
     │                    execute(0) execute(1) execute(N)
     │                        │         │         │
     │                        ▼         ▼         ▼
     │                    ┌───────┐ ┌───────┐ ┌───────┐
     │                    │State 0│ │State 1│ │State N│
     │                    │HashSet│ │HashSet│ │HashSet│
     │                    └───┬───┘ └───┬───┘ └───┬───┘
     │                        │         │         │
     │                        └────┬────┴────┬────┘
     │                             │ channel │
     │                             ▼         ▼
     │                    [state0, state1, ..., stateN]
     │                              │
     │  advance(ExecutionStatus::Ok)│
     ├─────────────────────────────►│
     │                              │
     │  take_merged_state()         │
     │  verify: N == N ✓            │
     │  merge: union all HashSets   │
     │  return merged state         │
     │                              │
```

---

## Performance Summary

| Operation | Before (double lock) | After (stream-owned) |

|-----------|---------------------|----------------------|

| Per-batch apply | 2 mutex locks | **0 locks** |

| State creation | 1 Arc clone | Factory call + Arc clone |

| State deposit | N/A | Channel send (on Drop) |

| State extraction | Lock + plan walk + clone | Channel drain + verify |

| advance() call | DeltaResult + plan + tree walk | `ExecutionStatus` (3 variants) |

**Hot path**: 2 locks → 0 locks per batch

---

## What Gets Deleted

1. `Arc<Mutex<HashSet>>` in AddRemoveDedupState
2. `Arc<Mutex<FilterKdfState>>` in FilterByKDF
3. `Arc<Mutex<ConsumerKdfState>>` in ConsumeByKDF (if present)
4. `extract_kdf_state()` and `extract_kdf_state_recursive()`
5. `extract_consumer_kdf_state()` 
6. Plan return in `advance()` signature
7. Complex error propagation through advance

---

## Generic Infrastructure

Both Filter and Consumer KDFs use the same generic infrastructure:

```
                    StateCollector<S>
                          │
            ┌─────────────┴─────────────┐
            │                           │
   StateCollector<FilterKdfState>    StateCollector<ConsumerKdfState>
            │                           │
      FilterByKDF                  ConsumeByKDF
            │                           │
   OwnedState<FilterKdfState>     OwnedState<ConsumerKdfState>
      (OwnedFilterState)            (OwnedConsumerState)
```

**Shared code**: `StateCollector<S>`, `OwnedState<S>`, channel mechanics, verification logic

**Type-specific**: State factories, apply() methods, merge logic

---

## Future: Parallel Dedup Support

This design is **multi-partition ready**:

1. **N partitions** → N calls to `create_owned_state()`
2. **N fresh HashSets** → each partition accumulates independently
3. **N deposits** → all sent to shared channel via Arc
4. **Verification** → created == deposited
5. **Merge** → union of disjoint HashSets (hash partitioning guarantees no overlap)

No API changes needed - same `create_owned_state()` / `take_all()` works for 1 or N partitions.