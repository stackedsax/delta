---
name: State Machine API
overview: Update Snapshot and Scan to use the new protobuf-based state machine and declarative plan infrastructure, replacing the old LogicalPlanNode-based approach with DeclarativePlanNode and the StateMachine trait.
todos:
  - id: snapshot-sm
    content: Create SnapshotStateMachine implementing StateMachine trait
    status: completed
  - id: scan-sm
    content: Create ScanStateMachine implementing StateMachine trait
    status: completed
  - id: sm-driver
    content: Add execute_state_machine() driver function in executor.rs
    status: completed
  - id: update-snapshot-builder
    content: Update SnapshotBuilder.build() to return SnapshotStateMachine
    status: completed
  - id: add-scan-begin
    content: Add Scan::begin() method returning ScanStateMachine
    status: completed
  - id: update-any-sm
    content: Update AnyStateMachine enum with Snapshot and Scan variants
    status: completed
  - id: integration-tests
    content: Add integration tests for the new API
    status: completed
---

# State Machine API Implementation

## Goal

Replace the old state machine approach (using `LogicalPlanNode` and `StateMachinePhase`) with the new protobuf-based system using `DeclarativePlanNode` and the `StateMachine` trait:

```rust
// Target API
let snapshot_sm = SnapshotBuilder::new(table_root).with_version(version).build();
let snapshot = executor.execute_state_machine(snapshot_sm)?;

let scan = snapshot.scan_builder().with_predicate(pred).build()?;
let scan_sm = scan.begin();
let metadata_iter = executor.execute_state_machine(scan_sm)?;
```

## Architecture Overview

```mermaid
flowchart TD
    subgraph builders [Builders]
        SB[SnapshotBuilder] --> SSM[SnapshotStateMachine]
        Scan --> ScanSM[ScanStateMachine]
    end
    
    subgraph trait_impl [StateMachine Trait]
        SSM --> |get_plan| DPN[DeclarativePlanNode]
        SSM --> |advance| AR[AdvanceResult]
        ScanSM --> |get_plan| DPN
        ScanSM --> |advance| AR
    end
    
    subgraph executor [Executor]
        DPE[DeclarativePlanExecutor] --> |execute| FDI[FilteredDataIter]
        ESM[execute_state_machine] --> DPE
        ESM --> |drives| trait_impl
    end
    
    AR --> |Continue| ESM
    AR --> |Done| Result[Final Result]
```

## Current vs New Systems

| Aspect | Old System | New System |

|--------|-----------|------------|

| Plan type | `LogicalPlanNode` | `DeclarativePlanNode` |

| State machine | `StateMachinePhase<T>` | `StateMachine` trait |

| Executor | `DefaultPlanExecutor` | `DeclarativePlanExecutor` |

| Location | `state_machine.rs`, `kernel_df.rs` | `plans/state_machines.rs`, `plans/executor.rs` |

## Implementation Steps

### 1. Create SnapshotStateMachine

Add to [`plans/state_machines.rs`](oxidizedKernel/delta-kernel-rs/kernel/src/plans/state_machines.rs):

```rust
pub struct SnapshotStateMachine {
    phase: SnapshotPhase,
    table_root: Url,
    version: Option<Version>,
    // Accumulated state
    protocol: Option<Protocol>,
    metadata: Option<Metadata>,
    log_segment: Option<LogSegment>,
}

enum SnapshotPhase {
    ListFiles(FileListingPhasePlan),
    LoadMetadata(MetadataLoadPlan),
    Complete,
}
```

### 2. Create ScanStateMachine

Add to [`plans/state_machines.rs`](oxidizedKernel/delta-kernel-rs/kernel/src/plans/state_machines.rs):

```rust
pub struct ScanStateMachine {
    phase: ScanPhase,
    scan: Scan,
    dedup_state_ptr: u64,
}

enum ScanPhase {
    Commit(CommitPhasePlan),
    CheckpointManifest(CheckpointManifestPlan),
    CheckpointLeaf(CheckpointLeafPlan),
    Complete,
}
```

### 3. Add State Machine Driver

Add to [`plans/executor.rs`](oxidizedKernel/delta-kernel-rs/kernel/src/plans/executor.rs):

```rust
pub fn execute_state_machine<SM: StateMachine>(
    executor: &DeclarativePlanExecutor,
    mut sm: SM,
) -> DeltaResult<SM::Result> {
    loop {
        let plan = sm.get_plan()?;
        let results = executor.execute(plan)?;
        // Process results and get updated plan with KDF state
        let updated_plan = process_results(results)?;
        match sm.advance(Ok(updated_plan))? {
            AdvanceResult::Continue => continue,
            AdvanceResult::Done(result) => return Ok(result),
        }
    }
}
```

### 4. Update SnapshotBuilder

Modify [`snapshot/builder.rs`](oxidizedKernel/delta-kernel-rs/kernel/src/snapshot/builder.rs):

- Change `build()` to return `SnapshotStateMachine` instead of calling old executor
- Or add new `build_sm()` method returning `SnapshotStateMachine`

### 5. Add Scan::begin() Method

Modify [`scan/mod.rs`](oxidizedKernel/delta-kernel-rs/kernel/src/scan/mod.rs):

- Add `begin()` method returning `ScanStateMachine`
- This creates the initial commit phase plan with dedup state

### 6. Update AnyStateMachine

Modify [`plans/state_machines.rs`](oxidizedKernel/delta-kernel-rs/kernel/src/plans/state_machines.rs):

```rust
pub enum AnyStateMachine {
    LogReplay(LogReplayStateMachine),
    Snapshot(SnapshotStateMachine),
    Scan(ScanStateMachine),
}
```

## Key Files to Modify

| File | Change |

|------|--------|

| `plans/state_machines.rs` | Add `SnapshotStateMachine`, `ScanStateMachine`, update `AnyStateMachine` |

| `plans/executor.rs` | Add `execute_state_machine()` driver function |

| `snapshot/builder.rs` | Update `build()` to use new state machine |

| `scan/mod.rs` | Add `Scan::begin()` method |

## Testing Strategy

1. Unit tests for each state machine phase transition
2. Integration test: build snapshot using new API
3. Integration test: execute scan using new API
4. Verify backward compatibility with existing tests