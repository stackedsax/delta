---
name: Fix Java Plan Executor
overview: "The Java ProtoPlanExecutor has multiple issues: KdfFFI function signatures don't match usage, the required Rust FFI functions are not implemented, and the state machine advance logic has semantic issues. This plan addresses these critical problems to make the executor functional."
todos:
  - id: fix-kdf-signature
    content: Fix KdfFFI.apply() signature to include functionId parameter
    status: pending
  - id: impl-rust-kdf-ffi
    content: Implement kdf_apply, kdf_consume, kdf_free in Rust proto_bridge.rs
    status: pending
    dependencies:
      - fix-kdf-signature
  - id: fix-advance-logic
    content: Fix state_machine_ffi.rs advance to use real plan results
    status: pending
    dependencies:
      - impl-rust-kdf-ffi
  - id: fix-error-handling
    content: Fix StateMachineDriver.advanceWithError to properly pass errors
    status: pending
  - id: verify-tests
    content: Run integration tests to verify fixes work end-to-end
    status: pending
    dependencies:
      - fix-kdf-signature
      - impl-rust-kdf-ffi
      - fix-advance-logic
      - fix-error-handling
---

# Fix Java Plan Executor Implementation

## Summary of Issues Found

### 1. KdfFFI Method Signature Mismatch (Critical)

The `KdfFFI.apply()` method signature doesn't match how it's being called:**Current signature in [`KdfFFI.java`](oxidizedKernel/src/main/java/kernel/oxidized_java/KdfFFI.java) (line 205):**

```java
public static void apply(
    long statePtr,          // 1st param
    long inputBatchAddr,    // 2nd param
    ...8 params total)
```

**Actual calls in [`ProtoPlanExecutor.java`](oxidizedKernel/src/main/java/kernel/oxidized_java/ProtoPlanExecutor.java) (line 598) and tests:**

```java
KdfFFI.apply(
    functionId,             // 1st param (int)
    statePtr,               // 2nd param
    ...9 params total)
```

The method is being called with an extra `functionId` parameter that the signature doesn't accept.

### 2. Missing Rust FFI Functions (Critical)

The following FFI functions are referenced in Java but **do not exist** in the Rust FFI:

- `kdf_apply` - not found in [`proto_bridge.rs`](oxidizedKernel/delta-kernel-rs/ffi/src/proto_bridge.rs) or [`state_machine_ffi.rs`](oxidizedKernel/delta-kernel-rs/ffi/src/state_machine_ffi.rs)
- `kdf_consume` - not implemented (returns `true` always)
- `kdf_create`
- `kdf_serialize`
- `kdf_deserialize`
- `kdf_free`
- `kdf_get_function_id`
- `schema_store_update` / `schema_store_get`

This means FilterByKDF and ConsumeByKDF plan nodes cannot actually execute.

### 3. KdfFFI.consume() Stub Implementation

In [`KdfFFI.java`](oxidizedKernel/src/main/java/kernel/oxidized_java/KdfFFI.java) (line 268-280), the `consume()` method is a stub:

```java
public static boolean consume(...) {
    // Note: kdf_consume doesn't exist in current proto_bridge.rs
    // Consumer KDFs are handled by state machine extract methods
    // For now, always return true (continue)
    return true;
}
```

This means ConsumeByKDF nodes (used for log segment building, checkpoint hints) don't actually process data.

### 4. State Machine Advance Semantic Issues

In [`proto_bridge.rs`](oxidizedKernel/delta-kernel-rs/ffi/src/proto_bridge.rs) (line 156-164), the advance function uses a dummy result instead of the actual executed plan:

```rust
// TODO: Properly convert proto plan back to native and advance
// For now just advance with dummy result
let dummy_result = Ok(DeclarativePlanNode::Scan(ScanNode {
    file_type: FileType::Parquet,
    files: vec![],
    schema: Arc::new(StructType::new_unchecked(vec![])),
}));
sm.advance(dummy_result)?;
```

This breaks the state machine's ability to receive actual execution results.

### 5. StateMachineDriver.advanceWithError Issues

In [`StateMachineDriver.java`](oxidizedKernel/src/main/java/kernel/oxidized_java/StateMachineDriver.java) (line 198-202), error handling is incomplete:

```java
public boolean advanceWithError(String errorMessage) {
    checkNotClosed();
    // Pass null to signal error - error code is ignored
    return StateMachineFFI.advance(handle, null, arena);
}
```

The `errorCode` parameter is ignored in the signature but expected elsewhere.---

## Implementation Plan

### Phase 1: Fix KdfFFI Method Signatures

1. **Update `KdfFFI.apply()` signature** to match actual usage by adding `functionId` parameter
2. **Update `KdfFFI.consume()` signature** to match the pattern
3. **Fix `KdfFFI.free()` signature** - currently ignores functionId but the method handle expects it

### Phase 2: Implement Missing Rust FFI Functions

Add the following functions to [`ffi/src/proto_bridge.rs`](oxidizedKernel/delta-kernel-rs/ffi/src/proto_bridge.rs):

1. `kdf_apply` - Apply filter KDF to Arrow batch, return selection vector
2. `kdf_consume` - Apply consumer KDF to Arrow batch, return continue/break
3. `kdf_get_function_id` - Get function ID from state pointer
4. `kdf_free` - Free KDF state
5. `schema_store_update` - Update schema state (for V2 checkpoint detection)

### Phase 3: Fix State Machine Advance Logic

1. Update `any_sm_advance_impl` and `wrapped_sm_advance_impl` in Rust to properly convert proto plans back to native plans and advance with real results
2. Ensure KDF state pointers are properly recovered during proto-to-native conversion

### Phase 4: Fix Java Error Handling

1. Update `StateMachineDriver.advanceWithError()` to properly pass error information to Rust
2. Add proper error code handling in the FFI layer

---

## Files to Modify

| File | Changes ||------|---------|| [`oxidizedKernel/src/main/java/kernel/oxidized_java/KdfFFI.java`](oxidizedKernel/src/main/java/kernel/oxidized_java/KdfFFI.java) | Fix method signatures, add missing functionId parameters || [`oxidizedKernel/delta-kernel-rs/ffi/src/proto_bridge.rs`](oxidizedKernel/delta-kernel-rs/ffi/src/proto_bridge.rs) | Add kdf_apply, kdf_consume, kdf_free FFI functions || [`oxidizedKernel/delta-kernel-rs/ffi/src/state_machine_ffi.rs`](oxidizedKernel/delta-kernel-rs/ffi/src/state_machine_ffi.rs) | Fix advance logic to use real plan results || [`oxidizedKernel/src/main/java/kernel/oxidized_java/StateMachineDriver.java`](oxidizedKernel/src/main/java/kernel/oxidized_java/StateMachineDriver.java) | Fix advanceWithError signature || [`oxidizedKernel/src/main/java/kernel/oxidized_java/ProtoPlanExecutor.java`](oxidizedKernel/src/main/java/kernel/oxidized_java/ProtoPlanExecutor.java) | Update KDF calls if signatures change |---

## Architecture Diagram

```mermaid
flowchart TB
    subgraph Java [Java Layer]
        PE[ProtoPlanExecutor]
        KDF[KdfFFI]
        SMD[StateMachineDriver]
        SMFFI[StateMachineFFI]
    end

    subgraph Rust [Rust FFI Layer]
        PB[proto_bridge.rs]
        SMFFI_RS[state_machine_ffi.rs]
        KDF_STATE[FilterKdfState / ConsumerKdfState]
    end

    subgraph Missing [Missing FFI - Must Implement]
        KDF_APPLY[kdf_apply]
        KDF_CONSUME[kdf_consume]
        KDF_FREE[kdf_free]
    end

    PE -->|FilterByKDF node| KDF
    PE -->|ConsumeByKDF node| KDF
    KDF -->|BROKEN - function missing| KDF_APPLY
    KDF -->|BROKEN - stub| KDF_CONSUME
    SMD -->|advance| SMFFI
    SMFFI -->|FFI call| SMFFI_RS
    SMFFI_RS -->|uses dummy result| PB
    KDF_APPLY -->|needs impl| KDF_STATE



```