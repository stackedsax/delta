package io.delta.read

import io.delta.kernel.data.{ColumnVector, FilteredColumnarBatch}
import io.delta.kernel.engine.{Engine => KernelEngine}
import io.delta.kernel.expressions.Predicate
import io.delta.kernel.types.{StructType => KernelStructType}
import io.delta.kernel.utils.CloseableIterator
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.read.{Batch, InputPartition, PartitionReaderFactory, Scan => SparkScan}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.types.{StructType => SparkStructType}
import org.apache.spark.sql.{DataFrame, SparkSession}
import kernel.oxidized_java._

import java.lang.foreign.Arena
import java.util.Optional
import scala.collection.mutable

class DeltaScan(
    tableRoot: String,
    snapshotHandle: java.lang.foreign.MemorySegment,
    kernelLogicalSchema: KernelStructType,
    tableEngine: KernelEngine,
    sparkReadSchema: SparkStructType,
    kernelPredicate: Option[Predicate])
    extends SparkScan
    with Batch {
  import DeltaScan._
  private val normalizedTableRoot: String = normalizeTableRoot(tableRoot)

  // Serialize scan state for executors using RustScanFileState format
  // Note: Predicates are used for data skipping (file-level) via the Rust scan builder,
  // not for row-level filtering. Spark will apply row filters after reading.
  private val serializedScanState = {
    val kernelReadSchema = io.delta.SchemaUtils.convertSparkSchemaToKernelSchema(sparkReadSchema)
    val emptyPartitionColumns = new java.util.ArrayList[String]()
    val scanState = new kernel.oxidized_java.RustScanFileState(
      kernelLogicalSchema, // logical schema
      kernelReadSchema,   // readSchema (physical schema with only selected columns)
      emptyPartitionColumns,
      normalizedTableRoot
    )
    scanState.toJson()
  }

  /** Get the Kernel ScanFiles ColumnarBatchIter and convert to [[DeltaInputPartition]] array. */
  private lazy val planPartitions: Array[InputPartition] = {
    val scanFileAsInputPartitionBuffer = scala.collection.mutable.ArrayBuffer[DeltaInputPartition]()
    val scanFiles = executeScanStateMachine()
    scanFiles.foreach { scanFile =>
      scanFileAsInputPartitionBuffer +=
        DeltaInputPartition(scanFile.path, scanFile.size, serializedScanState)
    }

    logger.info(s"Planned ${scanFileAsInputPartitionBuffer.length} input partitions from state-machine scan")
    scanFileAsInputPartitionBuffer.toArray
  }

  private def executeScanStateMachine(): Seq[PlannedScanFile] = {
    val arena = Arena.ofConfined()
    try {
      logger.info(s"DeltaScan using normalized table root: $normalizedTableRoot")
      val rustEngine = new RustEngineBuilder(
        arena,
        new KernelStringSlice(arena, normalizedTableRoot)
      ).build()
      val rustSnapshot = new RustSnapshot(arena, snapshotHandle)
      val rustScan = new RustScan(arena, rustSnapshot, rustEngine, Optional.ofNullable(kernelPredicate.orNull))

      val spark = SparkSession.getActiveSession
        .orElse(SparkSession.getDefaultSession)
        .getOrElse(
          SparkSession.builder()
            .master("local[1]")
            .appName("delta-kernel-spark-scan")
            .getOrCreate())
      SparkDeclarativePlanExecutor.assertSparkOnlyExecutionEnabled(spark)
      SparkDeclarativePlanExecutor.clearAllPartitionFilterStates()
      val phaseExecutor = new SparkDeclarativePlanExecutor(spark)
      val byPath = mutable.LinkedHashMap.empty[String, PlannedScanFile]
      val useDirectSparkDrain = spark.conf.get("spark.delta2.scan.directDrain.enabled", "false").toBoolean

      val scanDriver = StateMachineDriver.createScanDriver(rustScan.segment())
      try {
        while (!scanDriver.isTerminal) {
          val plan = scanDriver.getPlan()
          logger.debug(s"Scan state-machine plan for $normalizedTableRoot: $plan")
          val tExecuteStart = System.nanoTime()
          val phaseDfOpt = phaseExecutor.executeToDataFrame(plan)
          Delta2PerfStats.addPhaseExecuteNs(System.nanoTime() - tExecuteStart)
          phaseDfOpt.foreach { phaseDf =>
            // Materialize each phase immediately so later state transitions do not affect
            // already-produced phase outputs, and avoid retaining all phase DFs in memory.
            val tCollectStart = System.nanoTime()
            if (useDirectSparkDrain) {
              collectFileMetadataFromDataFrame(phaseDf, byPath)
            } else {
              val results = phaseExecutor.toKernelBatches(phaseDf)
              try {
                collectFileMetadata(results, byPath)
              } finally {
                results.close()
              }
            }
            Delta2PerfStats.addCollectMetadataNs(System.nanoTime() - tCollectStart)
          }
          val tMergeStart = System.nanoTime()
          mergePartitionedFilterStates(plan)
          Delta2PerfStats.addMergeStateNs(System.nanoTime() - tMergeStart)
          logger.info(
            s"Scan state-machine table=$normalizedTableRoot phase=${plan.getNodeCase}")
          val tAdvanceStart = System.nanoTime()
          scanDriver.advance(plan)
          Delta2PerfStats.addAdvanceNs(System.nanoTime() - tAdvanceStart)
        }
      } catch {
        case e: Exception =>
          try scanDriver.advanceWithError(e.getMessage)
          catch { case _: Throwable => () }
          throw e
      } finally {
        scanDriver.close()
      }

      byPath.values.toSeq.sortBy(_.path)
    } finally {
      arena.close()
    }
  }

  private def collectFileMetadata(
      results: CloseableIterator[FilteredColumnarBatch],
      byPath: mutable.LinkedHashMap[String, PlannedScanFile]): Int = {
    var selectedRows = 0
    while (results.hasNext) {
      val filteredBatch = results.next()
      val batch = filteredBatch.getData
      val schema = batch.getSchema
      val directPathIdx = findFieldIndex(schema, Seq("path", "location"))
      val directSizeIdx = findFieldIndex(schema, Seq("size"))

      if (directPathIdx >= 0) {
        val pathCol = batch.getColumnVector(directPathIdx)
        val sizeCol = if (directSizeIdx >= 0) batch.getColumnVector(directSizeIdx) else null
        var row = 0
        while (row < batch.getSize) {
          if (isSelectedRow(filteredBatch, row) && !pathCol.isNullAt(row)) {
            selectedRows += 1
            val path = pathCol.getString(row)
            val size = if (sizeCol != null && !sizeCol.isNullAt(row)) sizeCol.getLong(row) else 0L
            byPath.getOrElseUpdate(path, PlannedScanFile(path, size))
          }
          row += 1
        }
      } else {
        val addIdx = findFieldIndex(schema, Seq("add"))
        if (addIdx >= 0 && schema.at(addIdx).getDataType.isInstanceOf[KernelStructType]) {
          val addSchema = schema.at(addIdx).getDataType.asInstanceOf[KernelStructType]
          val addCol = batch.getColumnVector(addIdx)
          val addPathIdx = findFieldIndex(addSchema, Seq("path"))
          val addSizeIdx = findFieldIndex(addSchema, Seq("size"))
          if (addPathIdx >= 0) {
            val pathChild = addCol.getChild(addPathIdx)
            val sizeChild = if (addSizeIdx >= 0) addCol.getChild(addSizeIdx) else null
            var row = 0
            while (row < batch.getSize) {
              if (isSelectedRow(filteredBatch, row) && !addCol.isNullAt(row) && !pathChild.isNullAt(row)) {
                selectedRows += 1
                val path = pathChild.getString(row)
                val size = if (sizeChild != null && !sizeChild.isNullAt(row)) sizeChild.getLong(row) else 0L
                byPath.getOrElseUpdate(path, PlannedScanFile(path, size))
              }
              row += 1
            }
          }
        }
      }
    }
    selectedRows
  }

  private def collectFileMetadataFromDataFrame(
      df: DataFrame,
      byPath: mutable.LinkedHashMap[String, PlannedScanFile]): Int = {
    val schema = df.schema
    val directPathIdx = findSparkFieldIndex(schema, Seq("path", "location"))
    val directSizeIdx = findSparkFieldIndex(schema, Seq("size"))
    val addIdx = findSparkFieldIndex(schema, Seq("add"))
    val addSchema =
      if (addIdx >= 0 && schema(addIdx).dataType.isInstanceOf[SparkStructType]) {
        Some(schema(addIdx).dataType.asInstanceOf[SparkStructType])
      } else {
        None
      }
    val addPathIdx = addSchema.map(s => findSparkFieldIndex(s, Seq("path"))).getOrElse(-1)
    val addSizeIdx = addSchema.map(s => findSparkFieldIndex(s, Seq("size"))).getOrElse(-1)

    var selectedRows = 0
    val rows = df.queryExecution.toRdd.toLocalIterator
    while (rows.hasNext) {
      val row = rows.next()
      if (directPathIdx >= 0) {
        val path = getNullableString(row, directPathIdx)
        if (path != null) {
          selectedRows += 1
          val size = getNullableLong(row, directSizeIdx).getOrElse(0L)
          byPath.getOrElseUpdate(path, PlannedScanFile(path, size))
        }
      } else if (addIdx >= 0 && addPathIdx >= 0 && !row.isNullAt(addIdx)) {
        val addRow = row.getStruct(addIdx, addSchema.map(_.length).getOrElse(0))
        val path = getNullableString(addRow, addPathIdx)
        if (path != null) {
          selectedRows += 1
          val size = getNullableLong(addRow, addSizeIdx).getOrElse(0L)
          byPath.getOrElseUpdate(path, PlannedScanFile(path, size))
        }
      }
    }
    selectedRows
  }

  private def mergePartitionedFilterStates(plan: kernel.proto.PlanProtos.DeclarativePlanNode): Unit = {
    val statePtrs = mutable.ArrayBuffer.empty[Long]

    def visit(node: kernel.proto.PlanProtos.DeclarativePlanNode): Unit = {
      node.getNodeCase match {
        case kernel.proto.PlanProtos.DeclarativePlanNode.NodeCase.FILTER_BY_KDF =>
          statePtrs += node.getFilterByKdf.getNode.getStatePtr
          visit(node.getFilterByKdf.getChild)
        case kernel.proto.PlanProtos.DeclarativePlanNode.NodeCase.CONSUME_BY_KDF =>
          visit(node.getConsumeByKdf.getChild)
        case kernel.proto.PlanProtos.DeclarativePlanNode.NodeCase.FILTER_BY_EXPRESSION =>
          visit(node.getFilterByExpression.getChild)
        case kernel.proto.PlanProtos.DeclarativePlanNode.NodeCase.SELECT =>
          visit(node.getSelect.getChild)
        case kernel.proto.PlanProtos.DeclarativePlanNode.NodeCase.PARSE_JSON =>
          visit(node.getParseJson.getChild)
        case kernel.proto.PlanProtos.DeclarativePlanNode.NodeCase.FIRST_NON_NULL =>
          visit(node.getFirstNonNull.getChild)
        case kernel.proto.PlanProtos.DeclarativePlanNode.NodeCase.SINK =>
          visit(node.getSink.getChild)
        case _ =>
      }
    }

    visit(plan)

    statePtrs.distinct.foreach { templateStatePtr =>
      if (
        templateStatePtr != 0L &&
        KdfFFI.filterDistributionMode(templateStatePtr) == KdfFFI.FILTER_KDF_DIST_HASH_BY_PATH
      ) {
        val partitionStates = SparkDeclarativePlanExecutor
          .drainPartitionFilterStates(templateStatePtr)
          .map(_._2)
        if (partitionStates.nonEmpty) {
          val arena = Arena.ofConfined()
          try {
            val tempPtrs = partitionStates.map { bytes =>
              val tDeserializeStart = System.nanoTime()
              val ptr =
              KdfFFI.deserializeFilter(KdfFFI.FILTER_KDF_KIND_ADD_REMOVE_DEDUP, bytes, arena)
              Delta2PerfStats.addKdfDeserializeNs(System.nanoTime() - tDeserializeStart)
              ptr
            }.toArray
            try {
              val tMergeStart = System.nanoTime()
              KdfFFI.mergeAddRemoveFiltersInto(templateStatePtr, tempPtrs, arena)
              Delta2PerfStats.addKdfMergeNs(System.nanoTime() - tMergeStart)
            } finally {
              tempPtrs.foreach(KdfFFI.freeFilter)
            }
          } finally {
            arena.close()
          }
        }
      }
    }
  }

  /////////////////////////
  // SparkScan Overrides //
  /////////////////////////

  override def readSchema(): StructType = sparkReadSchema

  override def toBatch: Batch = this

  /////////////////////
  // Batch Overrides //
  /////////////////////

  // A physical representation of a data source scan for batch queries. This interface is used to
  // provide physical information, like how many partitions the scanned data has, and how to read
  // records from the partitions.

  /**
   * Returns a list of input partitions. Each InputPartition represents a data split that can be
   * processed by one Spark task. The number of input partitions returned here is the same as the
   * number of RDD partitions this scan outputs.
   *
   * If the Scan supports filter pushdown, this Batch is likely configured with a filter and is
   * responsible for creating splits for that filter, which is not a full scan.
   *
   * This method will be called only once during a data source scan, to launch one Spark job.
   */
  override def planInputPartitions(): Array[InputPartition] = planPartitions

  override def createReaderFactory(): PartitionReaderFactory = {
    new DeltaReaderFactory()
  }
}

object DeltaScan {
  private val logger = org.slf4j.LoggerFactory.getLogger(this.getClass)

  private def normalizeTableRoot(raw: String): String = {
    try {
      val uri = new java.net.URI(raw)
      if (uri.getScheme == null) raw
      else if (uri.getScheme.equalsIgnoreCase("file")) {
        java.nio.file.Paths
          .get(uri.normalize())
          .toAbsolutePath
          .normalize()
          .toUri
          .toString
      } else {
        uri.normalize().toString
      }
    } catch {
      case _: Throwable => raw
    }
  }

  private case class PlannedScanFile(path: String, size: Long)

  private def isSelectedRow(batch: FilteredColumnarBatch, rowId: Int): Boolean = {
    val selectionVector = batch.getSelectionVector
    if (selectionVector.isEmpty) {
      true
    } else {
      val selection = selectionVector.get()
      !selection.isNullAt(rowId) && selection.getBoolean(rowId)
    }
  }

  private def findFieldIndex(schema: KernelStructType, names: Seq[String]): Int = {
    var idx = 0
    while (idx < schema.length()) {
      val candidate = schema.at(idx).getName
      if (names.contains(candidate)) {
        return idx
      }
      idx += 1
    }
    -1
  }

  private def findSparkFieldIndex(schema: SparkStructType, names: Seq[String]): Int = {
    val lowerNames = names.map(_.toLowerCase).toSet
    schema.fields.indexWhere(field => lowerNames.contains(field.name.toLowerCase))
  }

  private def getNullableString(row: InternalRow, idx: Int): String = {
    if (idx < 0 || row == null || row.isNullAt(idx)) null
    else row.getUTF8String(idx).toString
  }

  private def getNullableLong(row: InternalRow, idx: Int): Option[Long] = {
    if (idx < 0 || row == null || row.isNullAt(idx)) None
    else Some(row.getLong(idx))
  }
}

///////////////////////////////////////////////////////////////////////////////////////////////////
///////////////////////////////////////////////////////////////////////////////////////////////////

/** Serialized and sent from the Driver to the Executors */
case class DeltaInputPartition(relativePath: String, fileSize: Long, serializedScanState: String)
    extends InputPartition with Serializable
