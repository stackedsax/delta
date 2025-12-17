---
name: KDF Apply FFI Fix
overview: Fix the memory leak in kdf_apply by having Java allocate output FFI structs and pass them to Rust, following the Arrow C Data Interface pattern where the consumer provides struct addresses.
todos:
  - id: rust-signature
    content: Update kdf_apply Rust signature to take output pointers, return ExternResult<()>
    status: completed
  - id: java-binding
    content: Update KdfFFI.java method handle and apply() for new signature
    status: completed
  - id: java-test
    content: Update AddRemoveDedupTest.applyDedupFilter() to allocate and pass output structs
    status: completed
  - id: executor
    content: Update DefaultPlanExecutor KDF filter to match new signature
    status: completed
  - id: verify
    content: Build and run tests to verify no memory leaks
    status: in_progress
---

# KDF Apply FFI Memory Fix

## Problem

Memory leaks (~1380 bytes) because Rust allocates output FFI_ArrowArray via `Box::into_raw()` and Java never properly frees it.

## Solution

Follow Arrow C Data Interface pattern: Java allocates ALL FFI structs, Rust just reads/writes them.

## Changes

### 1. Rust FFI ([proto_bridge.rs](oxidizedKernel/delta-kernel-rs/ffi/src/proto_bridge.rs))

Change `kdf_apply` signature to accept output pointers instead of returning one:

```rust
pub unsafe extern "C" fn kdf_apply(
    function_id: i32,
    state_ptr: u64,
    input_batch: *mut FFI_ArrowArray,
    input_schema: *mut FFI_ArrowSchema,
    selection_in: *mut FFI_ArrowArray,
    out_array: *mut FFI_ArrowArray,    // NEW: Java-allocated
    out_schema: *mut FFI_ArrowSchema,  // NEW: Java-allocated
    allocate_error: AllocateErrorFn,
) -> ExternResult<()>
```

In `kdf_apply_impl`, write result directly to output pointers:

```rust
let (out_ffi_array, out_ffi_schema) = ffi::to_ffi(&result_data)?;
unsafe {
    // ptr::write MOVES the values - no destructor runs on Rust side
    // The release callback is transferred to Java's memory
    std::ptr::write(out_array, out_ffi_array);
    std::ptr::write(out_schema, out_ffi_schema);
}
// out_ffi_array/out_ffi_schema were moved, NOT dropped
// Java will call the release callback when it imports and drops
```

**Why Rust doesn't free:** `ptr::write(dst, val)` takes `val` by value (moves it). The value is transferred to `dst`, and no destructor runs on the original. The release callback now lives in Java's struct.

### 2. Java KdfFFI ([KdfFFI.java](oxidizedKernel/src/main/java/kernel/oxidized_java/KdfFFI.java))

Update `kdf_apply` method handle to pass output pointers and return `ExternResult<()>`:

```java
kdf_apply = LINKER.downcallHandle(
    SYMBOL_LOOKUP.find("kdf_apply").orElseThrow(),
    FunctionDescriptor.of(
        EXTERN_RESULT_VOID_LAYOUT,  // Returns ExternResult<()>
        ValueLayout.JAVA_INT,       // function_id
        ValueLayout.JAVA_LONG,      // state_ptr
        ValueLayout.ADDRESS,        // input_batch
        ValueLayout.ADDRESS,        // input_schema
        ValueLayout.ADDRESS,        // selection_in
        ValueLayout.ADDRESS,        // out_array (NEW)
        ValueLayout.ADDRESS,        // out_schema (NEW)
        ValueLayout.ADDRESS         // allocate_error
    )
);
```

Update `apply()` method signature.

### 3. Java Test ([AddRemoveDedupTest.java](oxidizedKernel/src/test/java/kernel/oxidized_java/AddRemoveDedupTest.java))

Update `applyDedupFilter()`:

- Allocate output ArrowArray/ArrowSchema
- Pass output pointers to Rust
- Import result from output structs
- Close all 6 wrappers (3 input + 2 output + 1 selection schema)

### 4. DefaultPlanExecutor ([DefaultPlanExecutor.java](oxidizedKernel/src/main/java/kernel/oxidized_java/DefaultPlanExecutor.java))

Update the KDF filter execution to match new signature.

## Memory Ownership Summary

| Struct | Allocated By | Filled By | Freed By |

|--------|-------------|-----------|----------|

| input batch array | Java | Java (export) | Java (close wrapper) |

| input batch schema | Java | Java (export) | Java (close wrapper) |

| selection array | Java | Java (export) | Java (close wrapper) |

| output array | Java | Rust (write) | Java (close wrapper) |

| output schema | Java | Rust (write) | Java (close wrapper) |

| Data buffers | Java allocator | - | Release callback |