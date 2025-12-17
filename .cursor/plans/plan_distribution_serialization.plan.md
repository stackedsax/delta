# Plan Distribution Serialization

## Overview

This document describes the future design for distributing `DeclarativePlanNode` trees across nodes for parallel execution. The core challenge is that in-memory plans contain raw pointers (`state_ptr`) to KDF state, which cannot be sent over the wire.

## Current State

After cleanup, `FilterByKDF` contains only:

```rust
pub struct FilterByKDF {
    pub function_id: FilterKernelFunctionId,
    pub state_ptr: u64,  // Raw pointer, local execution only
}
```
```protobuf
message FilterByKDF {
  FilterKernelFunctionId function_id = 1;
  uint64 state_ptr = 2;  // Raw pointer (invalid for distribution)
}
```

## Problem

When distributing a plan:

1. Driver builds plan with `state_ptr` pointing to live state in driver memory
2. Plan must be serialized and sent to executor nodes
3. Executors cannot use raw pointers from the driver's address space

## Proposed Design: Two-Type Approach

### Rust Types (In-Memory Execution)

Keep current `DeclarativePlanNode` for local execution with `state_ptr`:

```rust
pub struct FilterByKDF {
    pub function_id: FilterKernelFunctionId,
    pub state_ptr: u64,  // Raw pointer for local execution
}
```

### Proto Types (Wire Format)

Update proto to use serialized state only:

```protobuf
message FilterByKDFWire {
  FilterKernelFunctionId function_id = 1;
  bytes serialized_state = 2;  // Serialized KDF state
}

message DeclarativePlanNodeWire {
  oneof node {
    ScanNode scan = 1;
    FileListingNode file_listing = 2;
    // Note: SchemaQueryNode excluded - local only
    
    FilterByKDFPlanWire filter_by_kdf = 10;
    FilterByExpressionPlan filter_by_expression = 11;
    SelectPlan select = 12;
    ParseJsonPlan parse_json = 13;
    FirstNonNullPlan first_non_null = 14;
  }
}
```

### Conversion Layer

Add conversion methods in `proto_convert.rs`:

```rust
impl DeclarativePlanNode {
    /// Serialize for wire transmission.
    /// Fails if plan contains non-serializable nodes (e.g., SchemaQueryNode).
    pub fn to_wire(&self) -> DeltaResult<proto::DeclarativePlanNodeWire> {
        // Walk tree, serialize KDF states using kdf_serialize()
    }
}

impl TryFrom<proto::DeclarativePlanNodeWire> for DeclarativePlanNode {
    type Error = Error;
    
    fn try_from(proto: proto::DeclarativePlanNodeWire) -> DeltaResult<Self> {
        // Walk tree, deserialize KDF states using kdf_deserialize()
        // Returns new state_ptr for each KDF
    }
}
```

## Distribution Flow

```
┌─────────────────────────────────────────────────────────────────────────┐
│                              DRIVER                                      │
├─────────────────────────────────────────────────────────────────────────┤
│  1. Build plan with live state                                          │
│     DeclarativePlanNode { state_ptr: 0x7fff1234 }                       │
│                                                                          │
│  2. Serialize for distribution                                          │
│     plan.to_wire() → DeclarativePlanNodeWire { serialized_state: [...] }│
│                                                                          │
│  3. Send proto bytes to executors                                       │
└────────────────────────────────┬────────────────────────────────────────┘
                                 │ wire
                                 ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                             EXECUTOR                                     │
├─────────────────────────────────────────────────────────────────────────┤
│  4. Receive and parse proto                                             │
│     DeclarativePlanNodeWire { serialized_state: [...] }                 │
│                                                                          │
│  5. Deserialize to executable plan                                      │
│     DeclarativePlanNode::try_from(proto)                                │
│     → DeclarativePlanNode { state_ptr: 0x7fff5678 } (NEW local pointer) │
│                                                                          │
│  6. Execute plan locally                                                │
└─────────────────────────────────────────────────────────────────────────┘
```

## Implementation Tasks

### 1. Proto Changes

- [ ] Add `FilterByKDFWire` message with `serialized_state` only
- [ ] Add `FilterByKDFPlanWire` wrapper
- [ ] Add `DeclarativePlanNodeWire` message for full tree

### 2. Rust Changes

- [ ] Add `to_wire()` method on `DeclarativePlanNode`
- [ ] Add `TryFrom<DeclarativePlanNodeWire>` implementation
- [ ] Handle non-serializable nodes (return error for SchemaQueryNode)

### 3. Existing KDF Serialization

The serialization infrastructure already exists in `kdf_implementations.rs`:

- `add_remove_dedup_serialize(state_ptr) -> Vec<u8>`
- `add_remove_dedup_deserialize(bytes) -> u64`
- `checkpoint_dedup_serialize(state_ptr) -> Vec<u8>`
- `checkpoint_dedup_deserialize(bytes) -> u64`

The function registry also provides:

- `filter_kdf_serialize(function_id, state_ptr) -> Vec<u8>`
- `filter_kdf_deserialize(function_id, bytes) -> u64`

### 4. Testing Plan

1. **Unit Tests**: Round-trip serialization

   - Create plan with KDF state
   - Serialize to wire format
   - Deserialize on "executor"
   - Verify KDF state preserved (apply to same data, get same results)

2. **Error Handling Tests**:

   - Attempt to serialize plan with SchemaQueryNode → expect error
   - Attempt to deserialize corrupted bytes → expect error

3. **Integration Tests**:

   - Full distribution simulation with mock network

## Rationale

### Why Two Types Instead of Oneof?

A `oneof { state_ptr, serialized_state }` was considered but rejected because:

1. **Semantic confusion**: A single type that can be "local" or "distributed" is unclear
2. **Proto misuse**: Raw pointers in proto messages are a code smell
3. **Explicit boundaries**: Conversion at distribution boundary makes the flow obvious
4. **Type safety**: Compiler ensures you can't accidentally send a local plan over wire

### Why Not Serialize Everything Automatically?

Some nodes like `SchemaQueryNode` are intentionally local-only:

- Used for querying parquet file footers
- State contains schema references that are process-local
- No distribution use case

Making serialization explicit allows us to fail fast when attempting to distribute non-distributable plans.

## Future Considerations

- **Incremental state sync**: For long-running plans, might need to sync KDF state back to driver
- **State compression**: KDF state (HashSet of file keys) could be large; consider compression
- **Lazy serialization**: Only serialize KDF state when actually distributing (optimization)