# Relation Registry Implementation Progress

## ✅ Completed

1. **relation_registry.rs module created**
   - Registry stores `Arc<Vec<FilteredEngineDataArc>>` for efficient sharing
   - `store_relation(name, data)` - stores relation
   - `get_relation(name)` - retrieves relation  
   - `clear_relation(name)` - removes specific relation
   - `clear_all_relations()` - clears all
   - `relation_exists(name)` - checks existence
   
2. **Results streaming infrastructure**
   - `RESULTS_SENDER` global for channel
   - `set_results_sender(sender)` - set before execution
   - `get_results_sender()` - get current sender
   - `clear_results_sender()` - cleanup
   - `create_results_channel()` - create channel pair

3. **Dependencies**
   - Added `crossbeam-channel = "0.5"` to Cargo.toml
   - Module registered in lib.rs
   - **Module compiles successfully** ✅

## 🔨 Remaining Work

### 1. Implement execute_relation_ref() in kernel_df.rs (Line ~979)

```rust
fn execute_relation_ref(&self, node: RelationRefNode) -> DeltaResult<FallibleFilteredDataIter> {
    // Retrieve Arc<Vec> from registry
    let batches_arc = crate::relation_registry::get_relation(&node.name)?;
    
    // Clone the Arc to move into iterator
    let batches = Arc::clone(&batches_arc);
    
    // Create iterator that yields each batch
    // Need to figure out how to iterate over Arc<Vec> and yield owned items
    let iter = batches.iter().map(|batch_ref| {
        // Problem: batch_ref is &FilteredEngineDataArc, but we need to return FilteredEngineDataArc
        // Options:
        // A) Clone each batch (requires Clone impl)
        // B) Change to return references (changes signature)
        // C) Use Arc at batch level too
        todo!("Need to resolve ownership")
    });
    
    Ok(Box::new(iter))
}
```

**Issue**: `FilteredEngineDataArc` doesn't impl Clone (has `Box<dyn EngineData>`).  
**Solutions**:
- Option A: Make each batch `Arc<FilteredEngineDataArc>` 
- Option B: Change `FilteredEngineDataArc` to use `Arc<dyn EngineData>` instead of `Box`
- Option C: Iterator returns references (changes API)

### 2. Update SinkDestination::Relation in execute_sink() (Line ~574)

```rust
SinkDestination::Relation { name } => {
    // Collect all batches from input
    let input_iter = self.execute(*input)?;
    let batches: Vec<_> = input_iter.collect::<DeltaResult<Vec<_>>>()?;
    
    // Store in registry
    crate::relation_registry::store_relation(name, batches);
    
    // Return empty iterator
    Ok(Box::new(std::iter::empty()))
}
```

**Should be straightforward** - just replace the error stub.

### 3. Update SinkDestination::Results in execute_sink() (Line ~582)

```rust
SinkDestination::Results => {
    // Check if streaming mode (sender is set)
    if let Some(sender) = crate::relation_registry::get_results_sender() {
        // Stream batches to channel
        let input_iter = self.execute(*input)?;
        for batch_result in input_iter {
            let batch = batch_result?;
            sender.send(Ok(batch))
                .map_err(|_| Error::generic("Results channel closed"))?;
        }
        Ok(Box::new(std::iter::empty()))
    } else {
        // Pass-through mode (current behavior)
        self.execute(*input)
    }
}
```

**Should be straightforward** - replace pass-through with conditional streaming.

### 4. Add execute_with_results() method to PhysicalPlanExecutor

```rust
pub trait PhysicalPlanExecutor {
    fn execute(&self, plan: LogicalPlanNode) -> DeltaResult<FallibleFilteredDataIter>;
    
    // New method for streaming results
    fn execute_with_results(&self, plan: LogicalPlanNode) 
        -> DeltaResult<impl Iterator<Item = DeltaResult<FilteredEngineDataArc>>> 
    {
        // Create channel
        let (sender, receiver) = crate::relation_registry::create_results_channel();
        
        // Set sender globally
        crate::relation_registry::set_results_sender(sender);
        
        // Execute plan (streams to channel)
        self.execute(plan)?;
        
        // Clear sender
        crate::relation_registry::clear_results_sender();
        
        // Return receiver as iterator
        Ok(receiver.into_iter().map(|r| r?))  // Flatten Result<Result<T>>
    }
}
```

## 🤔 Key Design Decision Needed

**Problem**: How to handle ownership of `FilteredEngineDataArc` in relations?

Current: `Arc<Vec<FilteredEngineDataArc>>` but can't iterate and return owned items.

**Option 1: Arc at batch level**
```rust
type RelationData = Arc<Vec<Arc<FilteredEngineDataArc>>>;
```
Pro: Can clone Arc refs, no Box<dyn> cloning needed
Con: Extra indirection, more Arc overhead

**Option 2: Change Box to Arc in FilteredEngineDataArc**
```rust
pub struct FilteredEngineDataArc {
    pub engine_data: Arc<dyn EngineData>,  // Was Box
    pub selection_vector: Vec<bool>,
}
```
Pro: Makes FilteredEngineDataArc cloneable, cleaner design
Con: Changes core type, may affect other code

**Option 3: Return references from relations**
```rust
fn get_relation(name: &str) -> DeltaResult<RelationRef>
// RelationRef implements Iterator<Item = &FilteredEngineDataArc>
```
Pro: Zero-copy
Con: Lifetime issues, API complexity

**Recommendation**: Option 2 (change Box to Arc in FilteredEngineDataArc)
- Most idiomatic for shared ownership
- Makes the type cloneable naturally
- Aligns with Rust best practices for shared trait objects

## Next Steps

1. **Decide on ownership strategy** (recommend Option 2)
2. If Option 2: Change `FilteredEngineDataArc` to use `Arc<dyn EngineData>`
3. Implement `execute_relation_ref()`
4. Implement `SinkDestination::Relation`
5. Implement `SinkDestination::Results` streaming
6. Add `execute_with_results()` method
7. Write tests
8. Verify v2 checkpoint tests still pass
