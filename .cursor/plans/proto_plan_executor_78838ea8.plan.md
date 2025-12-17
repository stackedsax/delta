---
name: Proto Plan Executor
overview: Create a new executor that works directly with protobuf-serialized DeclarativePlanNode plans from the Rust state machine, using DefaultEngine for execution.
todos:
  - id: state-machine-interface
    content: Create StateMachine<T> interface for type-safe state machines
    status: completed
  - id: snapshot-builder
    content: Create SnapshotBuilder with forTable() and withVersion() APIs
    status: completed
  - id: snapshot-state-machine-impl
    content: Create SnapshotStateMachineImpl wrapping FFI state machine
    status: completed
  - id: proto-plan-executor
    content: Create ProtoPlanExecutor that executes DeclarativePlanNode protos
    status: completed
  - id: proto-plan-engine
    content: Create ProtoPlanEngine with executeToTerminus() method
    status: completed
  - id: schema-expression-conversion
    content: Add schema and expression conversion to ProtoPlanBridge
    status: completed
  - id: update-snapshot-scan-api
    content: Update Snapshot.scan() and Scan.execute() for new pattern
    status: completed
  - id: scan-state-machine-impl
    content: Create ScanStateMachineImpl for scan execution
    status: completed
---

# Proto-Based Plan Executor with Builder APIs

## Overview

Create a new execution model where state machines are created via builder APIs, and engines execute plans directly against protobuf `DeclarativePlanNode` until terminus.

## Target API Design

```java
// 1. Build and execute snapshot state machine -> produces Rust SharedSnapshot
StateMachineDriver snapshotSM = SnapshotBuilder.forTable(tablePath)
    .withVersion(version)  // optional
    .build();
Snapshot snapshot = engine.executeToTerminus(snapshotSM);
// snapshot wraps Rust SharedSnapshot handle from state machine terminus

// 2. Build scan from snapshot -> produces Rust SharedScan
Scan scan = snapshot.scan()
    .withPredicate(predicate)
    .withReadSchema(schema)
    .build();
// scan wraps Rust SharedScan handle

// 3. Execute scan state machine -> produces result iterator
StateMachineDriver scanSM = scan.execute();
CloseableIterator<FilteredColumnarBatch> results = engine.executeToTerminus(scanSM);
```

**Key principle:** Java objects wrap Rust handles:

- `Snapshot` wraps `Handle<SharedSnapshot>` (from FFI)
- `Scan` wraps `Handle<SharedScan>` (from FFI)
- State machines produce these handles at terminus

## Architecture

```mermaid
flowchart TB
    subgraph Builders["Builder APIs"]
        SB[SnapshotBuilder] --> |"build()"| SSM["StateMachine&lt;Snapshot&gt;"]
        Snap[Snapshot] --> |"scan()"| ScB[ScanBuilder]
        ScB --> |"build()"| Sc[Scan]
        Sc --> |"execute()"| ScSM["StateMachine&lt;ScanResults&gt;"]
    end
    
    subgraph Execution["Engine Execution"]
        SSM --> |"executeToTerminus()"| Eng[ProtoPlanEngine]
        ScSM --> |"executeToTerminus()"| Eng
        Eng --> |"getPlan()"| Proto[DeclarativePlanNode proto]
        Proto --> |"execute"| Exec[ProtoPlanExecutor]
        Exec --> |"results"| Eng
        Eng --> |"advance()"| SSM
    end
    
    subgraph Results["Terminal Results"]
        Eng --> Snap
        Eng --> Res[ScanResults Iterator]
    end
```

## Implementation Tasks

### 0. Update Rust `StateMachine` Trait (Prerequisite)

Modify [`state_machines.rs`](oxidizedKernel/delta-kernel-rs/kernel/src/plans/state_machines.rs):

**Change `get_plan()` to return Result (not Option):**

```rust
// Current:
fn get_plan(&self) -> Option<DeclarativePlanNode>;

// New - returns error if terminal:
fn get_plan(&self) -> DeltaResult<DeclarativePlanNode>;
```

**Rationale:** Terminal state is determined by `advance()` returning `AdvanceResult::Done`. Calling `get_plan()` on a terminal state machine returns an error (not panic).

**Also update FFI** in [`proto_bridge.rs`](oxidizedKernel/delta-kernel-rs/ffi/src/proto_bridge.rs):

```rust
// Update state_machine_get_plan to return ExternResult
pub unsafe extern "C" fn state_machine_get_plan(
    handle: Handle<...>,
    allocate_error: AllocateErrorFn,
) -> ExternResult<ProtoBytes> {
    let sm = handle.as_ref();
    sm.get_plan()
        .map(|plan| ProtoBytes::from_vec(plan.encode_to_vec()))
        .into_extern_result(&allocate_error)
}
```

**Java side** - `StateMachineDriver.getPlan()` throws exception if terminal:

```java
public DeclarativePlanNode getPlan() {
    // FFI returns ExternResult - check for error
    // Throws if called on terminal state machine
}
```

### 1. Fix `StateMachineDriver` to Match Rust API

Modify [`StateMachineDriver.java`](oxidizedKernel/src/main/java/kernel/oxidized_java/StateMachineDriver.java):

**Current issue:** `advance()` returns `void` but FFI returns `bool` (is_done).

**Fix `advance()` to return `boolean`:**

```java
// Current (wrong):
public void advance(DeclarativePlanNode executedPlan) { ... }

// Fixed (matches Rust FFI):
public boolean advance(DeclarativePlanNode executedPlan) {
    // ... serialize plan bytes ...
    MemorySegment result = state_machine_advance.invoke(handle, planBytes, len);
    // ExternResult<bool> - extract bool value
    return extractBoolResult(result);  // true = Done, false = Continue
}

public boolean advanceWithError(int errorCode, String errorMessage) {
    // Encode error info and pass to FFI
    // NULL plan bytes signals error, error details via separate mechanism
    MemorySegment result = state_machine_advance.invoke(handle, NULL, 0);
    return extractBoolResult(result);
}
```

**Add factory methods and result extraction:**

```java
public static StateMachineDriver createSnapshot(String tablePath, Long version);
public static StateMachineDriver createScan(MemorySegment scanHandle);
public Object getTerminalResult();  // Extract Snapshot/ScanResults at terminus
```

### 2. Create `SnapshotBuilder`

New file: `oxidizedKernel/src/main/java/kernel/oxidized_java/SnapshotBuilder.java`

```java
public class SnapshotBuilder {
    private final String tablePath;
    private Long version;  // optional
    
    public static SnapshotBuilder forTable(String tablePath) {
        return new SnapshotBuilder(tablePath);
    }
    
    public SnapshotBuilder withVersion(long version) {
        this.version = version;
        return this;
    }
    
    public StateMachine<Snapshot> build() {
        // Creates LogReplayStateMachine via FFI
        return new SnapshotStateMachineImpl(tablePath, version);
    }
}
```

### 3. Create `ProtoPlanEngine`

New file: `oxidizedKernel/src/main/java/kernel/oxidized_java/ProtoPlanEngine.java`

```java
public class ProtoPlanEngine {
    private final ProtoPlanExecutor executor;
    
    public <T> T executeToTerminus(StateMachineDriver stateMachine) throws Exception {
        while (!stateMachine.isTerminal()) {
            // 1. Get proto plan
            PlanProtos.DeclarativePlanNode plan = stateMachine.getPlan();
            
            // 2. Execute plan - results only returned if Sink is RESULTS type
            //    KDF state is mutated in place via state_ptr
            DeltaResult<PlanProtos.DeclarativePlanNode> result;
            try {
                executor.execute(plan);  // Execute for side effects (KDF state mutation)
                result = DeltaResult.success(plan);  // Same plan, state mutated
            } catch (Exception e) {
                result = DeltaResult.failure(e);
            }
            
            // 3. Advance with result (success or failure)
            AdvanceResult advanceResult = stateMachine.advance(result);
            
            if (advanceResult.isDone()) {
                return (T) advanceResult.getResult();
            }
        }
        return (T) stateMachine.getTerminalResult();
    }
}
```

**Key points from Rust API:**

- `advance(DeltaResult<Plan>)` - wraps plan in success/failure result
- Results iterator NOT passed to advance - only for user-facing `Sink::Results`
- KDF state flows via `state_ptr` in FilterNode (mutated in place during execution)
- Returns `AdvanceResult::Continue` or `AdvanceResult::Done(result)`

### 4. Create `ProtoPlanExecutor`

New file: `oxidizedKernel/src/main/java/kernel/oxidized_java/ProtoPlanExecutor.java`

Executes `DeclarativePlanNode` protos using DefaultEngine:

```java
public class ProtoPlanExecutor {
    private final Engine engine;
    
    public CloseableIterator<FilteredColumnarBatch> execute(
            PlanProtos.DeclarativePlanNode plan) throws Exception {
        return switch (plan.getNodeCase()) {
            case SCAN -> executeScan(plan.getScan());
            case FILE_LISTING -> executeFileListing(plan.getFileListing());
            case FILTER -> executeFilter(plan.getFilter());
            case FILTER_BY_EXPRESSION -> executeFilterByExpression(plan.getFilterByExpression());
            case SELECT -> executeSelect(plan.getSelect());
            case PARSE_JSON -> executeParseJson(plan.getParseJson());
            case FIRST_NON_NULL -> executeFirstNonNull(plan.getFirstNonNull());
            default -> throw new UnsupportedOperationException("Unknown node: " + plan.getNodeCase());
        };
    }
}
```

Reference [`DefaultPlanExecutor.java`](oxidizedKernel/src/main/java/kernel/oxidized_java/DefaultPlanExecutor.java) for execution patterns.

### 5. Update `Snapshot` with new `scan()` API

Modify [`Snapshot.java`](oxidizedKernel/src/main/java/kernel/oxidized_java/Snapshot.java):

```java
public class Snapshot {
    // ... existing code ...
    
    /** Create a scan builder for this snapshot */
    public ScanBuilder scan() {
        return new ScanBuilder(this);
    }
}
```

### 6. Update `ScanBuilder` and `Scan`

Update [`ScanBuilder.java`](oxidizedKernel/src/main/java/kernel/oxidized_java/ScanBuilder.java) to return `Scan` that creates state machines:

```java
public class ScanBuilder {
    public ScanBuilder withPredicate(Predicate predicate) { ... }
    public ScanBuilder withReadSchema(StructType schema) { ... }
    public Scan build() { ... }
}
```

Update [`Scan.java`](oxidizedKernel/src/main/java/kernel/oxidized_java/Scan.java):

```java
public class Scan {
    /** Create a scan state machine for execution */^
    
 Suce thtateMachine<CloseableIterator<FilteredColumnarBatch>> execute() {
        return new ScanStateMachineImpl(this);
    }
}
```

### 7. Add Schema/Expression Conversion to `ProtoPlanBridge`

Enhance [`ProtoPlanBridge.java`](oxidizedKernel/src/main/java/kernel/oxidized_java/ProtoPlanBridge.java):

- `convertSchema(SchemaProtos.Schema)` → `StructType`
- `convertDataType(SchemaProtos.DataType)` → kernel `DataType`
- `convertExpression(SchemaProtos.Expression)` → kernel `Expression`

## Files to Create/Modify

### Rust Side

| File | Action | Description |

|------|--------|-------------|

| `state_machines.rs` | Modify | `get_plan()` returns `DeclarativePlanNode` (not Option) |

| `proto_bridge.rs` | Modify | Update FFI to match, add error code support to advance |

### Java Side

| File | Action | Description |

|------|--------|-------------|

| `StateMachineDriver.java` | Modify | `advance()` returns bool, `advanceWithError(code, msg)`, factory methods |

| `Snapshot.java` | Modify | Wrap Rust `SharedSnapshot`, produce snapshot state machine |

| `Scan.java` | Modify | Wrap Rust `SharedScan`, `execute()` returns scan state machine |

| `ScanBuilder.java` | Modify | Produce Rust `SharedScan` via FFI |

| `SnapshotBuilder.java` | Create | Builder that creates snapshot state machine |

| `ProtoPlanEngine.java` | Create | `executeToTerminus()` driving state machines |

| `ProtoPlanExecutor.java` | Create | Executes proto plans using DefaultEngine |

| `ProtoPlanBridge.java` | Modify | Add schema/expression conversion |

## Key Design Decisions

1. **Proto-first execution**: Plans are executed directly as protos, no conversion to `LogicalPlan`
2. **State machines are opaque**: Callers don't know internal phases, just drive to terminus
3. **Builder pattern**: Clean API for configuring operations before execution
4. **Engine owns execution loop**: `executeToTerminus()` handles the plan/advance cycle