# Rust FFI Implementation Guide for Scan API

This document provides the exact specifications for implementing the Rust FFI layer
to support the new user-facing Scan API.

## 📁 File Structure

```
delta-kernel-rs/
├── proto/
│   └── scan.proto                    ← NEW: Add this file
├── ffi/src/
│   ├── lib.rs                        ← UPDATE: Add new exports
│   ├── state_machine.rs              ← UPDATE: Add scan FFI functions
│   └── snapshot.rs                   ← UPDATE: Add snapshot FFI functions
└── kernel/src/
    └── plans/state_machines.rs       ← Already exists, may need updates
```

## 1. Add Protobuf Messages

### File: `delta-kernel-rs/proto/scan.proto`

Create this new file:

```protobuf
syntax = "proto3";
package delta.kernel;

import "schema.proto";

// ============================================================================
// Scan Result Messages
// ============================================================================

/// Result returned after scan state machine completes
message ScanMetadataResult {
  /// List of files to scan
  repeated FileAction files = 1;
  
  /// Transform expressions to apply when reading files
  /// If length is 1, apply to all files
  /// If length is N, transform i applies to file i
  repeated Expression transform_expressions = 2;
  
  /// Physical schema (parquet column names)
  Schema physical_schema = 3;
  
  /// Logical schema (after column mapping)
  Schema logical_schema = 4;
}

/// File to scan (extracted from Add action)
message FileAction {
  /// Path relative to table root
  string path = 1;
  
  /// File size in bytes
  int64 size = 2;
  
  /// Modification timestamp (milliseconds since epoch)
  int64 modification_time = 3;
  
  /// Whether this is a data change (true) or metadata-only (false)
  bool data_change = 4;
  
  /// JSON statistics (optional)
  optional string stats = 5;
  
  /// Partition values for this file (optional)
  map<string, string> partition_values = 6;
  
  /// Deletion vector descriptor (optional)
  optional DeletionVectorDescriptor deletion_vector = 7;
}

/// Deletion vector metadata
message DeletionVectorDescriptor {
  /// Storage type: "u" = UUID-based path, "p" = relative path, "i" = inline
  string storage_type = 1;
  
  /// Path (for "u" or "p") or inline data (for "i")
  string path_or_inline_dv = 2;
  
  /// Offset within the file (for "u" or "p")
  int32 offset = 3;
  
  /// Size in bytes
  int32 size_in_bytes = 4;
  
  /// Number of deleted rows
  int64 cardinality = 5;
}
```

## 2. FFI Functions - State Machine

### File: `delta-kernel-rs/ffi/src/state_machine.rs`

Add these functions:

```rust
use crate::handle::{Handle, HandlePool};
use crate::kernel_result::KernelResult;
use crate::proto_bridge::ProtoBytes;
use delta_kernel::plans::state_machines::{AnyStateMachine, ScanStateMachine};
use delta_kernel::scan::SharedScan;
use delta_kernel::Expression;
use std::sync::Arc;

/// Create a scan state machine from a snapshot.
///
/// # Arguments
/// * `snapshot_handle` - Handle to a SharedSnapshot
/// * `predicate_ptr` - Optional protobuf Expression bytes (NULL if none)
/// * `predicate_len` - Length of predicate bytes
/// * `projection_ptr` - Optional protobuf Schema bytes (NULL if none)
/// * `projection_len` - Length of projection bytes
///
/// # Returns
/// Handle to SharedAnyStateMachine<ScanStateMachine>
#[no_mangle]
pub extern "C" fn create_scan_state_machine(
    snapshot_handle: Handle<SharedSnapshot>,
    predicate_ptr: *const u8,
    predicate_len: usize,
    projection_ptr: *const u8,
    projection_len: usize,
) -> Handle<SharedAnyStateMachine> {
    // 1. Get snapshot from handle
    let snapshot = snapshot_handle.as_ref();
    
    // 2. Parse predicate if provided
    let predicate = if !predicate_ptr.is_null() && predicate_len > 0 {
        let bytes = unsafe { std::slice::from_raw_parts(predicate_ptr, predicate_len) };
        let proto_expr = schema_proto::Expression::decode(bytes).unwrap();
        Some(Expression::from_proto(&proto_expr))
    } else {
        None
    };
    
    // 3. Parse projection if provided
    let projection = if !projection_ptr.is_null() && projection_len > 0 {
        let bytes = unsafe { std::slice::from_raw_parts(projection_ptr, projection_len) };
        let proto_schema = schema_proto::Schema::decode(bytes).unwrap();
        Some(StructType::from_proto(&proto_schema))
    } else {
        None
    };
    
    // 4. Create scan
    let mut scan = snapshot.scan_builder();
    if let Some(pred) = predicate {
        scan = scan.with_predicate(pred);
    }
    if let Some(proj) = projection {
        scan = scan.with_projection(proj);
    }
    let scan = scan.build();
    
    // 5. Create scan state machine
    let scan_sm = ScanStateMachine::new(scan);
    let any_sm = AnyStateMachine::Scan(scan_sm);
    let shared = Arc::new(any_sm);
    
    // 6. Store in handle pool and return
    HandlePool::global().store(shared)
}

/// Get transform expressions from a scan state machine.
///
/// This should be called after the scan state machine reaches terminal state.
///
/// # Arguments
/// * `sm_handle` - Handle to SharedAnyStateMachine
/// * `out_ptr` - Pointer to output buffer for protobuf bytes
///
/// # Returns
/// KernelResult containing protobuf-serialized list of Expression messages
#[no_mangle]
pub extern "C" fn scan_sm_get_transform_expressions(
    sm_handle: Handle<SharedAnyStateMachine>,
    out_ptr: *mut KernelBoolSlice,
) -> KernelResult<()> {
    // 1. Get state machine from handle
    let any_sm = sm_handle.as_ref();
    
    // 2. Extract scan state machine
    let scan_sm = match any_sm {
        AnyStateMachine::Scan(sm) => sm,
        _ => return KernelResult::error("Not a scan state machine"),
    };
    
    // 3. Get transform expressions from scan state
    let transforms = scan_sm.get_transform_expressions();
    
    // 4. Convert to protobuf
    let mut proto_transforms = Vec::new();
    for expr in transforms {
        proto_transforms.push(expr.to_proto());
    }
    
    // 5. Wrap in a TransformExpressionList message
    let list = scan_proto::TransformExpressionList {
        expressions: proto_transforms,
    };
    
    // 6. Serialize
    let bytes = list.encode_to_vec();
    
    // 7. Return via out_ptr
    unsafe {
        *out_ptr = KernelBoolSlice::from_vec(bytes);
    }
    
    KernelResult::ok(())
}

/// Get the final scan result from a scan state machine.
///
/// This should be called after the scan state machine reaches terminal state.
///
/// # Arguments
/// * `sm_handle` - Handle to SharedAnyStateMachine
/// * `out_ptr` - Pointer to output buffer for protobuf bytes
///
/// # Returns
/// KernelResult containing protobuf-serialized ScanMetadataResult
#[no_mangle]
pub extern "C" fn scan_sm_get_result(
    sm_handle: Handle<SharedAnyStateMachine>,
    out_ptr: *mut KernelBoolSlice,
) -> KernelResult<()> {
    // 1. Get state machine from handle
    let any_sm = sm_handle.as_ref();
    
    // 2. Extract scan state machine
    let scan_sm = match any_sm {
        AnyStateMachine::Scan(sm) => sm,
        _ => return KernelResult::error("Not a scan state machine"),
    };
    
    // 3. Get scan result from terminal state
    let scan_result = scan_sm.get_result();
    
    // 4. Convert to protobuf
    let mut proto_files = Vec::new();
    for file in &scan_result.files {
        proto_files.push(scan_proto::FileAction {
            path: file.path.clone(),
            size: file.size as i64,
            modification_time: file.modification_time,
            data_change: file.data_change,
            stats: file.stats.clone(),
            partition_values: file.partition_values.clone(),
            deletion_vector: file.deletion_vector.as_ref().map(|dv| {
                scan_proto::DeletionVectorDescriptor {
                    storage_type: dv.storage_type.clone(),
                    path_or_inline_dv: dv.path_or_inline_dv.clone(),
                    offset: dv.offset,
                    size_in_bytes: dv.size_in_bytes,
                    cardinality: dv.cardinality as i64,
                }
            }),
        });
    }
    
    let mut proto_transforms = Vec::new();
    for expr in &scan_result.transform_expressions {
        proto_transforms.push(expr.to_proto());
    }
    
    let result = scan_proto::ScanMetadataResult {
        files: proto_files,
        transform_expressions: proto_transforms,
        physical_schema: Some(scan_result.physical_schema.to_proto()),
        logical_schema: Some(scan_result.logical_schema.to_proto()),
    };
    
    // 5. Serialize
    let bytes = result.encode_to_vec();
    
    // 6. Return via out_ptr
    unsafe {
        *out_ptr = KernelBoolSlice::from_vec(bytes);
    }
    
    KernelResult::ok(())
}
```

## 3. FFI Functions - Snapshot

### File: `delta-kernel-rs/ffi/src/snapshot.rs`

Add these functions:

```rust
use crate::handle::Handle;
use crate::kernel_result::KernelResult;
use delta_kernel::snapshot::SharedSnapshot;

/// Get the schema from a snapshot.
///
/// # Arguments
/// * `snapshot_handle` - Handle to SharedSnapshot
/// * `out_ptr` - Pointer to output buffer for protobuf bytes
///
/// # Returns
/// KernelResult containing protobuf-serialized Schema
#[no_mangle]
pub extern "C" fn snapshot_get_schema(
    snapshot_handle: Handle<SharedSnapshot>,
    out_ptr: *mut KernelBoolSlice,
) -> KernelResult<()> {
    // 1. Get snapshot from handle
    let snapshot = snapshot_handle.as_ref();
    
    // 2. Get schema
    let schema = snapshot.schema();
    
    // 3. Convert to protobuf
    let proto_schema = schema.to_proto();
    
    // 4. Serialize
    let bytes = proto_schema.encode_to_vec();
    
    // 5. Return via out_ptr
    unsafe {
        *out_ptr = KernelBoolSlice::from_vec(bytes);
    }
    
    KernelResult::ok(())
}

/// Get the version number from a snapshot.
///
/// # Arguments
/// * `snapshot_handle` - Handle to SharedSnapshot
///
/// # Returns
/// The snapshot version as i64
#[no_mangle]
pub extern "C" fn snapshot_get_version(
    snapshot_handle: Handle<SharedSnapshot>,
) -> i64 {
    let snapshot = snapshot_handle.as_ref();
    snapshot.version() as i64
}
```

## 4. Update FFI Exports

### File: `delta-kernel-rs/ffi/src/lib.rs`

Add these exports:

```rust
// State machine functions
pub use state_machine::{
    create_scan_state_machine,
    scan_sm_get_transform_expressions,
    scan_sm_get_result,
    // ... existing exports
};

// Snapshot functions
pub use snapshot::{
    snapshot_get_schema,
    snapshot_get_version,
    // ... existing exports
};
```

## 5. Update Rust State Machine (if needed)

### File: `delta-kernel-rs/kernel/src/plans/state_machines.rs`

Ensure `ScanStateMachine` has these methods:

```rust
impl ScanStateMachine {
    /// Get transform expressions from the scan state.
    ///
    /// This should be called after the state machine reaches terminal state.
    pub fn get_transform_expressions(&self) -> Vec<Expression> {
        // Extract from terminal state
        // May need to add this to ScanBuildState
        self.state.transform_expressions.clone()
    }
    
    /// Get the final scan result.
    ///
    /// This should be called after the state machine reaches terminal state.
    pub fn get_result(&self) -> ScanResult {
        ScanResult {
            files: self.state.accumulated_files.clone(),
            transform_expressions: self.state.transform_expressions.clone(),
            physical_schema: self.state.physical_schema.clone(),
            logical_schema: self.state.logical_schema.clone(),
        }
    }
}

/// Result of a scan state machine
pub struct ScanResult {
    pub files: Vec<FileAction>,
    pub transform_expressions: Vec<Expression>,
    pub physical_schema: StructType,
    pub logical_schema: StructType,
}

/// File action (from Add action)
pub struct FileAction {
    pub path: String,
    pub size: usize,
    pub modification_time: i64,
    pub data_change: bool,
    pub stats: Option<String>,
    pub partition_values: HashMap<String, String>,
    pub deletion_vector: Option<DeletionVector>,
}
```

## 6. Build Configuration

### Update `delta-kernel-rs/proto/build.rs`

Add scan.proto to the build:

```rust
fn main() {
    prost_build::compile_protos(
        &[
            "proto/state_machine.proto",
            "proto/plan.proto",
            "proto/schema.proto",
            "proto/function_registry.proto",
            "proto/scan.proto",  // ← ADD THIS
        ],
        &["proto/"],
    ).unwrap();
}
```

## 7. Java FFI Bindings Updates

The Java side is already set up to call these functions. You just need to ensure
the method handles are created in the Java FFI classes.

### Already exists in Java:
- `StateMachineDriver.createScan()` - Will call `create_scan_state_machine`
- `Scan.executeScanStateMachine()` - Will call `scan_sm_get_transform_expressions` and `scan_sm_get_result`
- `Snapshot` constructor - Will call `snapshot_get_schema` and `snapshot_get_version`

## 8. Testing

### Rust Unit Tests

Add to `delta-kernel-rs/ffi/tests/scan_ffi_tests.rs`:

```rust
#[test]
fn test_create_scan_state_machine() {
    // Create snapshot
    let snapshot = create_snapshot("/path/to/table");
    
    // Create scan state machine
    let sm = create_scan_state_machine(snapshot, None, None);
    
    // Drive to completion
    while !sm.is_terminal() {
        let plan = sm.get_plan();
        // Execute plan...
        sm.advance(plan);
    }
    
    // Get result
    let result = scan_sm_get_result(sm);
    assert!(!result.files.is_empty());
}
```

### Java Integration Tests

Run the existing `ScanAPITest.java` which has 10 comprehensive tests.

## 9. Implementation Checklist

- [ ] Add `proto/scan.proto` with messages
- [ ] Add `create_scan_state_machine()` to `ffi/src/state_machine.rs`
- [ ] Add `scan_sm_get_transform_expressions()` to `ffi/src/state_machine.rs`
- [ ] Add `scan_sm_get_result()` to `ffi/src/state_machine.rs`
- [ ] Add `snapshot_get_schema()` to `ffi/src/snapshot.rs`
- [ ] Add `snapshot_get_version()` to `ffi/src/snapshot.rs`
- [ ] Update `ffi/src/lib.rs` with exports
- [ ] Update `ScanStateMachine` with `get_transform_expressions()` and `get_result()`
- [ ] Update `proto/build.rs` to include scan.proto
- [ ] Generate Java protobuf classes (`mvn generate-sources`)
- [ ] Run Rust FFI tests
- [ ] Run Java integration tests (`ScanAPITest.java`)

## 10. Verification

Once implemented, verify:

```bash
# Build Rust FFI
cd delta-kernel-rs
cargo build --release

# Generate Java protobufs
cd oxidizedKernel
mvn generate-sources

# Run Java tests
mvn test -Dtest=ScanAPITest

# Run specific test
mvn test -Dtest=ScanAPITest#testBasicTableSnapshotScanWorkflow
```

Expected output:
```
✓ Table opened
✓ Snapshot created: version X
✓ Scan created
✓ Found N files to scan
✓ Read X rows in Y batches
=== Basic Scan Workflow PASSED ===
```

## 📚 Reference

See these documents for more context:
- `SCAN_API_COMPLETE.md` - Complete API design and examples
- `SCAN_API_STATUS.md` - Implementation status
- `SCAN_API_VERIFICATION.md` - Verification checklist

The Java side is 100% complete and ready. Once you implement these Rust FFI
functions, the entire user-facing Scan API will work end-to-end!


