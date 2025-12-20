---
name: Delta Log Replay Parallelism
overview: "Enable parallel Delta log replay with two strategies: (1) merge-based I/O parallelism with sequential dedup, and (2) hash-partitioned parallel dedup. Kernel declares capability; DataFusion executor decides strategy based on configuration."
todos:
  - id: kernel-partitionable-by
    content: Add partitionable_by and requires_ordering fields to FilterByKDF
    status: pending
  - id: kernel-add-remove-dedup
    content: Update add_remove_dedup() to declare path partitioning and version ordering
    status: pending
  - id: executor-config
    content: Add ParallelismConfig to DataFusionExecutor with enable_parallel_dedup flag
    status: pending
  - id: kdf-distribution
    content: Implement required_input_distribution() with strategy selection logic
    status: pending
  - id: kdf-ordering
    content: Implement required_input_ordering() using kernel's requires_ordering
    status: pending
  - id: kdf-per-partition-state
    content: Create independent AddRemoveDedupState per partition in execute()
    status: pending
  - id: partition-expr-lowering
    content: Lower kernel partitionable_by Expression to DataFusion PhysicalExpr
    status: pending
  - id: integration-tests
    content: Test both strategies produce identical results
    status: pending
---

# Delta Log Replay Parallelism

## Architecture: Separation of Concerns

```mermaid
flowchart TB
    subgraph kernel [Core Kernel - Declares Capability]
        FilterByKDF["FilterByKDF {<br/>  partitionable_by: Some(path),<br/>  requires_ordering: Some(version DESC)<br/>}"]
    end
    
    subgraph executor [DataFusion Executor - Decides Strategy]
        Config["ParallelismConfig {<br/>  enable_parallel_dedup: bool,<br/>  min_files: usize<br/>}"]
        KdfExec[KdfFilterExec]
        Config --> KdfExec
    end
    
    subgraph optimizer [DataFusion Optimizer - Applies Strategy]
        EnforceDist[EnforceDistribution]
        EnforceSort[EnforceSorting]
    end
    
    kernel --> executor --> optimizer
```

| Layer | Responsibility ||-------|---------------|| **Kernel** | Declares semantic capability ("can partition by path", "needs version order") || **Executor** | Decides strategy based on config (sequential vs partitioned) || **Optimizer** | Automatically inserts operators to satisfy requirements |---

## Strategy 1: Merge-Based (Sequential Dedup)

**When:** Default, or `enable_parallel_dedup = false`**Goal:** Parallelize file I/O while keeping dedup single-threaded

### Execution Flow

```mermaid
flowchart TB
    subgraph parallel_io [Parallel I/O - Multiple Partitions]
        F1[File 1] --> S1[Scan Partition 1]
        F2[File 2] --> S2[Scan Partition 2]
        FN[File N] --> SN[Scan Partition N]
    end
    
    subgraph merge [Ordered Merge - Single Stream]
        S1 --> SPM[SortPreservingMergeExec<br/>version DESC]
        S2 --> SPM
        SN --> SPM
    end
    
    subgraph dedup [Sequential Dedup - Single Thread]
        SPM --> KDF[KdfFilterExec<br/>AddRemoveDedup<br/>shared state]
    end
    
    subgraph output [Output]
        KDF --> Result[Result Stream]
    end
```



### How Optimizer Achieves This

**KdfFilterExec declares:**

```rust
fn required_input_distribution(&self) -> Vec<Distribution> {
    vec![Distribution::SinglePartition]  // Merge all partitions into one
}

fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
    vec![Some(version_desc_ordering)]  // Need version DESC
}
```

**Optimizer transformation:**

```javascript
BEFORE optimization:
  Scan[N partitions, each sorted by version DESC]
    └─> KdfFilterExec[requires: SinglePartition + version DESC]

AFTER EnforceDistribution:
  Scan[N partitions]
    └─> SortPreservingMergeExec[version DESC]  ← auto-inserted
          └─> KdfFilterExec

AFTER EnforceSorting:
  (no change needed - merge already provides ordering)
```

**Key insight:** Files are read in parallel, but merged into a single ordered stream before dedup. Dedup uses one shared state instance.---

## Strategy 2: Hash-Partitioned (Parallel Dedup)

**When:** `enable_parallel_dedup = true` AND kernel indicates `partitionable_by`**Goal:** Full parallelism - partition by path, dedup independently per partition

### Execution Flow

```mermaid
flowchart TB
    subgraph scan [Scan Files]
        F1[File 1] --> S[Scan]
        F2[File 2] --> S
        FN[File N] --> S
    end
    
    subgraph repartition [Hash Repartition by Path]
        S --> R["RepartitionExec<br/>hash(coalesce(add.path, remove.path))"]
    end
    
    subgraph per_partition [Per-Partition Processing]
        R --> P1[Partition 1]
        R --> P2[Partition 2]
        R --> PN[Partition N]
        
        P1 --> Sort1[SortExec version DESC]
        P2 --> Sort2[SortExec version DESC]
        PN --> SortN[SortExec version DESC]
        
        Sort1 --> KDF1["KdfFilterExec<br/>state 1"]
        Sort2 --> KDF2["KdfFilterExec<br/>state 2"]
        SortN --> KDFN["KdfFilterExec<br/>state N"]
    end
    
    subgraph combine [Combine Results]
        KDF1 --> C[CoalescePartitionsExec]
        KDF2 --> C
        KDFN --> C
    end
    
    subgraph output [Output]
        C --> Result[Result Stream]
    end
```



### How Optimizer Achieves This

**KdfFilterExec declares:**

```rust
fn required_input_distribution(&self) -> Vec<Distribution> {
    // Hash partition by path - same path always goes to same partition
    let path_expr = coalesce(col("add.path"), col("remove.path"));
    vec![Distribution::HashPartitioned(vec![path_expr])]
}

fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
    // Version DESC ordering - applies WITHIN each partition
    vec![Some(version_desc_ordering)]
}
```

**Optimizer transformation:**

```javascript
BEFORE optimization:
  Scan[N partitions]
    └─> KdfFilterExec[requires: HashPartitioned(path) + version DESC]

AFTER EnforceDistribution:
  Scan[N partitions]
    └─> RepartitionExec[Hash(coalesce(add.path, remove.path)), M partitions]  ← auto-inserted
          └─> KdfFilterExec

AFTER EnforceSorting:
  Scan[N partitions]
    └─> RepartitionExec[Hash(path)]
          └─> SortExec[version DESC]  ← auto-inserted per partition
                └─> KdfFilterExec
                      └─> CoalescePartitionsExec  ← auto-inserted to combine
```

**Key insight:**

- Repartition ensures all rows for a given path go to the same partition
- Sort per partition ensures version ordering within each partition
- Each partition gets independent dedup state - no cross-partition coordination
- Results are simply unioned (no ordering needed in final output)

---

## Kernel API

### FilterByKDF Declaration

```rust
// kernel/src/plans/nodes.rs
pub struct FilterByKDF {
    pub state: Arc<Mutex<FilterKdfState>>,
    
    /// Expression to partition by for parallel execution.
    /// If Some, executor MAY hash-partition input by this expression.
    /// Kernel guarantees correctness when partitioned this way.
    pub partitionable_by: Option<Arc<Expression>>,
    
    /// Required ordering within each partition (or globally if single partition).
    pub requires_ordering: Option<OrderingSpec>,
}

pub struct OrderingSpec {
    pub column: ColumnName,
    pub descending: bool,
}

impl FilterByKDF {
    /// AddRemoveDedup: can partition by path, requires version DESC
    pub fn add_remove_dedup() -> Self {
        Self {
            state: Arc::new(Mutex::new(FilterKdfState::AddRemoveDedup(
                AddRemoveDedupState::new()
            ))),
            partitionable_by: Some(Arc::new(Expression::coalesce(vec![
                Expression::column(["add", "path"]),
                Expression::column(["remove", "path"]),
            ]))),
            requires_ordering: Some(OrderingSpec {
                column: column_name!("version"),
                descending: true,
            }),
        }
    }
    
    /// CheckpointDedup: no ordering needed, can parallelize freely
    pub fn checkpoint_dedup(seen_keys: HashSet<FileActionKey>) -> Self {
        Self {
            state: Arc::new(Mutex::new(FilterKdfState::CheckpointDedup(...))),
            partitionable_by: None,  // Stateless - any distribution works
            requires_ordering: None,  // No ordering requirement
        }
    }
}
```

---

## DataFusion Executor API

### Configuration

```rust
// kernel-datafusion/src/executor.rs
pub struct DataFusionExecutor {
    session_state: SessionState,
    parallelism_config: ParallelismConfig,
}

#[derive(Clone, Debug)]
pub struct ParallelismConfig {
    /// Enable hash-partitioned parallel dedup.
    /// Default: false (use merge-based sequential dedup)
    pub enable_parallel_dedup: bool,
    
    /// Minimum file count to use parallel dedup (when enabled).
    /// Below this threshold, use sequential even if parallel is enabled.
    /// Default: 10
    pub min_files_for_parallel: usize,
    
    /// Target partition count for parallel dedup.
    /// Default: number of CPU cores
    pub target_partitions: usize,
}

impl Default for ParallelismConfig {
    fn default() -> Self {
        Self {
            enable_parallel_dedup: false,  // Safe default
            min_files_for_parallel: 10,
            target_partitions: num_cpus::get(),
        }
    }
}

impl DataFusionExecutor {
    pub fn with_parallel_dedup(mut self, enabled: bool) -> Self {
        self.parallelism_config.enable_parallel_dedup = enabled;
        self
    }
}
```



### KdfFilterExec Strategy Selection

```rust
// kernel-datafusion/src/exec/kdf_filter.rs
impl KdfFilterExec {
    fn use_partitioned_strategy(&self) -> bool {
        // Check kernel says we CAN partition
        let can_partition = self.kdf.partitionable_by.is_some();
        
        // Check executor config says we SHOULD partition
        let config = &self.parallelism_config;
        let should_partition = config.enable_parallel_dedup
            && self.input_file_count >= config.min_files_for_parallel;
        
        can_partition && should_partition
    }
}

impl ExecutionPlan for KdfFilterExec {
    fn required_input_distribution(&self) -> Vec<Distribution> {
        if self.use_partitioned_strategy() {
            let path_expr = self.build_partition_expr();
            vec![Distribution::HashPartitioned(vec![path_expr])]
        } else {
            vec![Distribution::SinglePartition]
        }
    }
    
    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        if let Some(ordering) = &self.kdf.requires_ordering {
            let sort_req = self.build_ordering_requirement(ordering);
            vec![Some(sort_req)]
        } else {
            vec![None]
        }
    }
    
    fn execute(&self, partition: usize, ctx: Arc<TaskContext>) -> Result<...> {
        // Create per-partition state for parallel, or shared state for sequential
        let state = if self.use_partitioned_strategy() {
            // Independent state per partition
            Arc::new(Mutex::new(FilterKdfState::AddRemoveDedup(
                AddRemoveDedupState::new()
            )))
        } else {
            // Shared state (only one partition anyway)
            Arc::clone(&self.kdf.state)
        };
        
        // ... create stream with state
    }
}
```

---

## User API Examples

### Default: Sequential (Safe)

```rust
let executor = DataFusionExecutor::new()?;

// Uses merge-based approach:
// - Parallel file reads
// - SortPreservingMergeExec to single stream
// - Sequential dedup with shared state
let snapshot = Snapshot::async_builder(table_url)
    .build(&executor)
    .await?;
```



### Opt-in: Parallel Dedup

```rust
let executor = DataFusionExecutor::new()?
    .with_parallel_dedup(true);

// Uses partition-based approach:
// - RepartitionExec by path
// - SortExec per partition
// - Parallel dedup with per-partition state
// - CoalescePartitionsExec to combine
let snapshot = Snapshot::async_builder(table_url)
    .build(&executor)
    .await?;
```

---

## Summary: Optimizer Behavior