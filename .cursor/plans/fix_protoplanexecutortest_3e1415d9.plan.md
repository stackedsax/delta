---
name: Fix ProtoPlanExecutorTest
overview: Fix 15 compilation errors across 7 source files in oxidizedKernel that prevent ProtoPlanExecutorTest from compiling and running. The errors involve incorrect API usage, missing methods, and wrong method signatures.
todos:
  - id: fix-scan
    content: "Fix Scan.java: iterator methods, close() signatures, evalColumnarExpression"
    status: pending
  - id: fix-proto-engine
    content: "Fix ProtoPlanEngine.java: advanceWithError signature, remove OperationType"
    status: pending
  - id: fix-proto-executor
    content: "Fix ProtoPlanExecutor.java: handle missing readSchema() method"
    status: pending
  - id: fix-table
    content: "Fix Table.java: createSnapshot() signature"
    status: pending
  - id: fix-schema-visitor
    content: "Fix SchemaVisitor.java: use DateType.DATE singleton"
    status: pending
  - id: fix-predicate-visitor
    content: "Fix PredicateVisitor.java: define UNARY_OPERATORS locally"
    status: pending
  - id: fix-snapshot-builder
    content: "Fix SnapshotBuilder.java: use createSnapshot() instead of createLogReplay()"
    status: pending
  - id: verify
    content: Run tests to verify all compilation errors are fixed
    status: pending
---

# Fix ProtoPlanExecutorTest Compilation

The test fails to compile due to 15 errors in the source files it depends on. These must be fixed in dependency order before the test can run.

## Error Summary

| File | Error Count | Issues ||------|-------------|--------|| Scan.java | 6 | Missing iterator methods, wrong close() signature || ProtoPlanEngine.java | 4 | Wrong method signatures, missing types || ProtoPlanExecutor.java | 1 | Missing readSchema() method || Table.java | 1 | Wrong createSnapshot() signature || SchemaVisitor.java | 1 | Private DateType constructor || PredicateVisitor.java | 1 | UNARY_OPERATORS access || SnapshotBuilder.java | 1 | Missing createLogReplay() method |

## Fixes

### 1. [Scan.java](oxidizedKernel/src/main/java/kernel/oxidized_java/Scan.java)

**Lines 82, 88, 154**: Replace `CloseableIterator.inMemoryIterator(list)` with:

```java
import io.delta.kernel.internal.util.Utils;
// Then use:
Utils.toCloseableIterator(list.iterator())
```

**Line 198**: `ExpressionHandler.evalColumnarExpression()` does not exist. Replace with `getEvaluator()` pattern:

```java
ExpressionEvaluator evaluator = engine.getExpressionHandler()
    .getEvaluator(batch.getSchema(), transformExpr, logicalSchema);
return evaluator.eval(batch);
```

**Lines 206, 264**: Change `throws Exception` to `throws IOException` in close() methods.

### 2. [ProtoPlanEngine.java](oxidizedKernel/src/main/java/kernel/oxidized_java/ProtoPlanEngine.java)

**Line 66**: Fix `advanceWithError` call:

```java
// Before: isDone = stateMachine.advanceWithError(1, e.getMessage());
// After:
isDone = stateMachine.advanceWithError(e.getMessage());
```

**Lines 90, 118**: Remove `OperationType` enum usage and `getDeclarativePhase()` calls. Replace `extractTerminalResult()` with simpler logic using `getSnapshot()`:

```java
private Object extractTerminalResult(StateMachineDriver stateMachine) {
    if (!stateMachine.isTerminal()) {
        throw new IllegalStateException("State machine is not terminal");
    }
    // Just return the snapshot handle for now
    return stateMachine.getSnapshot();
}
```



### 3. [ProtoPlanExecutor.java](oxidizedKernel/src/main/java/kernel/oxidized_java/ProtoPlanExecutor.java)

**Line 91**: Remove `readSchema()` call as ParquetHandler does not support it. SchemaQuery should either:

- Return an empty result (schema detection handled elsewhere)
- Throw UnsupportedOperationException
```java
// Mark as not yet implemented
throw new UnsupportedOperationException(
    "SchemaQuery requires Parquet footer reading not available in ParquetHandler");
```




### 4. [Table.java](oxidizedKernel/src/main/java/kernel/oxidized_java/Table.java)

**Line 88**: Fix `createSnapshot()` call signature:

```java
// Before: StateMachineDriver.createSnapshot(tablePath, version)
// After: Version-specific snapshots not supported yet
if (version != null) {
    throw new UnsupportedOperationException("Version-specific snapshots not yet supported");
}
try (StateMachineDriver sm = StateMachineDriver.createSnapshot(tablePath)) {
```



### 5. [SchemaVisitor.java](oxidizedKernel/src/main/java/kernel/oxidized_java/SchemaVisitor.java)

**Line 288**: Use the static singleton instead of constructor:

```java
// Before: new DateType()
// After:
DateType.DATE
```



### 6. [PredicateVisitor.java](oxidizedKernel/src/main/java/kernel/oxidized_java/PredicateVisitor.java)

**Line 43**: The constant exists but may need different import or definition. Define locally:

```java
private static final Set<String> UNARY_OPERATORS = 
    Set.of("NOT", "IS_NOT_NULL", "IS_NULL");
```



### 7. [SnapshotBuilder.java](oxidizedKernel/src/main/java/kernel/oxidized_java/SnapshotBuilder.java)

**Line 64**: Replace non-existent `createLogReplay()` with `createSnapshot()`:

```java
// Before: StateMachineDriver.createLogReplay(tablePath)
// After:
return StateMachineDriver.createSnapshot(tablePath);
```



## Verification

After applying fixes, run:

```bash
cd /Users/oussama.saoudi/temp/delta-plan/oxidizedKernel && ./run_tests.sh ProtoPlanExecutorTest




```