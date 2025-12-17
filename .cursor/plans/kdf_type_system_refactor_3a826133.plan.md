---
name: KDF Type System Refactor
overview: Implement a typed KDF system with separate registries for Filters (engineData -> bool) and SchemaReaders (schema -> ()), migrating existing KDFs to the Filter type and implementing a new SchemaStore KDF for SchemaQueryNode.
todos:
  - id: split-enums
    content: Split KernelFunctionId into FilterKernelFunctionId and SchemaReaderFunctionId in nodes.rs
    status: completed
  - id: create-registries
    content: Create separate FILTER_REGISTRY and SCHEMA_READER_REGISTRY in function_registry.rs
    status: completed
  - id: impl-schema-store
    content: Implement SchemaStore KDF functions in kdf_implementations.rs
    status: completed
  - id: update-nodes
    content: Update FilterByKDF and SchemaQueryNode to use new typed function IDs
    status: completed
  - id: update-proto
    content: Update plan.proto with new enum definitions
    status: completed
  - id: update-usages
    content: Update executor, state_machines, proto_convert, and declarative modules
    status: completed
---

# KDF Type System Implementation

## Overview

Refactor the KDF system to support multiple function types with separate registries. This creates a cleaner architecture where each KDF type has its own registry and function signatures.

## Key Files to Modify

- [`oxidizedKernel/delta-kernel-rs/kernel/src/plans/nodes.rs`](oxidizedKernel/delta-kernel-rs/kernel/src/plans/nodes.rs) - Split `KernelFunctionId` into typed enums
- [`oxidizedKernel/delta-kernel-rs/kernel/src/plans/function_registry.rs`](oxidizedKernel/delta-kernel-rs/kernel/src/plans/function_registry.rs) - Create separate registries
- [`oxidizedKernel/delta-kernel-rs/kernel/src/plans/kdf_implementations.rs`](oxidizedKernel/delta-kernel-rs/kernel/src/plans/kdf_implementations.rs) - Add SchemaStore implementation
- [`oxidizedKernel/delta-kernel-rs/proto/plan.proto`](oxidizedKernel/delta-kernel-rs/proto/plan.proto) - Update proto definitions

## Implementation Details

### 1. New Type Definitions in `nodes.rs`

```rust
/// Filter KDFs: (state_ptr, engineData, selection) -> BooleanArray
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FilterKernelFunctionId {
    AddRemoveDedup,
    CheckpointDedup,
}

/// Schema Reader KDFs: (state_ptr, schema) -> ()
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SchemaReaderFunctionId {
    SchemaStore,
}
```

### 2. Separate Registries in `function_registry.rs`

```rust
// Filter registry entry (existing KDFs - needs full lifecycle for distribution)
pub struct FilterKdfEntry {
    pub apply: FilterApplyFn,  // (state_ptr, batch, selection) -> BooleanArray
    pub serialize: KdfSerializeFn,
    pub deserialize: KdfDeserializeFn,
    pub free: KdfFreeFn,
}

// Schema reader registry entry (simpler - local use only, no distribution)
pub struct SchemaReaderKdfEntry {
    pub store_schema: SchemaReaderStoreFn,  // (state_ptr, schema) -> ()
}

pub static FILTER_REGISTRY: LazyLock<HashMap<FilterKernelFunctionId, FilterKdfEntry>>;
pub static SCHEMA_READER_REGISTRY: LazyLock<HashMap<SchemaReaderFunctionId, SchemaReaderKdfEntry>>;
```

### 3. SchemaStore Implementation in `kdf_implementations.rs`

Simple implementation that just stores a schema reference (no serialize/deserialize/free needed - local use only):

```rust
type SchemaStoreState = Option<SchemaRef>;

pub fn schema_store_create() -> DeltaResult<u64>;
pub fn schema_store_store(state_ptr: u64, schema: SchemaRef) -> DeltaResult<()>;
pub fn schema_store_get(state_ptr: u64) -> DeltaResult<Option<SchemaRef>>;
```

### 4. Update Node Definitions

Update `FilterByKDF` to use `FilterKernelFunctionId`:

```rust
pub struct FilterByKDF {
    pub function_id: FilterKernelFunctionId,  // Changed from KernelFunctionId
    pub state_ptr: u64,
    pub serialized_state: Option<Vec<u8>>,
}
```

Update `SchemaQueryNode` to use `SchemaReaderFunctionId`:

```rust
pub struct SchemaQueryNode {
    pub file_path: String,
    pub function_id: SchemaReaderFunctionId,  // Changed from KernelFunctionId
    pub state_ptr: u64,
}
```

### 5. Update Proto Definitions

Add new enum types in `plan.proto` and update message definitions accordingly.

### 6. Update All Usages

- `executor.rs` - Update KDF apply calls to use filter registry
- `state_machines.rs` - Update references to use new enum types
- `proto_convert.rs` - Update conversions for new types
- `declarative.rs` - Update builder methods