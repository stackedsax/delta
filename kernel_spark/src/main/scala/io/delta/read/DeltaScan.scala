package io.delta.read

import io.delta.kernel.engine.{Engine => KernelEngine}
import org.apache.spark.sql.connector.read.{Batch, InputPartition, PartitionReaderFactory, Scan => SparkScan}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.types.{StructType => SparkStructType}
import kernel.oxidized_java.{RustScanFileRow, Scan => OxidizedScan, ScanFile => OxidizedScanFile, Snapshot => OxidizedSnapshot}

import java.util.Optional

class DeltaScan(
    val scan: OxidizedScan,
    snapshot: OxidizedSnapshot,
    tableEngine: KernelEngine,
    sparkReadSchema: SparkStructType)
    extends SparkScan
    with Batch {
  import DeltaScan._

  // Serialize scan state for executors using RustScanFileState format
  // Note: Predicates are used for data skipping (file-level) via the Rust scan builder,
  // not for row-level filtering. Spark will apply row filters after reading.
  private val serializedScanState = {
    val tableSchema = snapshot.getSchema() // This is Kernel StructType
    val kernelReadSchema = io.delta.SchemaUtils.convertSparkSchemaToKernelSchema(sparkReadSchema)
    val emptyPartitionColumns = new java.util.ArrayList[String]()
    val scanState = new kernel.oxidized_java.RustScanFileState(
      tableSchema,        // logicalSchema (table schema)
      kernelReadSchema,   // readSchema (physical schema with only selected columns)
      emptyPartitionColumns,
      snapshot.getTableRoot()
    )
    scanState.toJson()
  }

  /** Get the Kernel ScanFiles ColumnarBatchIter and convert to [[DeltaInputPartition]] array. */
  private lazy val planPartitions: Array[InputPartition] = {
    val scanFileAsInputPartitionBuffer = scala.collection.mutable.ArrayBuffer[DeltaInputPartition]()
    val scanFiles = scan.getScanFiles(tableEngine)
    try {
      while (scanFiles.hasNext) {
        val scanFile = scanFiles.next()
        val serializedScanFileRow = toRustScanFileJson(scanFile)
        scanFileAsInputPartitionBuffer += DeltaInputPartition(serializedScanFileRow, serializedScanState)
      }
    } finally {
      scanFiles.close()
    }

    logger.info(s"Planned ${scanFileAsInputPartitionBuffer.length} input partitions from state-machine scan")
    scanFileAsInputPartitionBuffer.toArray
  }

  private def toRustScanFileJson(scanFile: OxidizedScanFile): String = {
    val scanFileRow = new RustScanFileRow(
      Optional.empty(),
      scanFile.getPath(),
      scanFile.getSize(),
      scanFile.getTransformExpression())
    scanFileRow.toJson()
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
}

///////////////////////////////////////////////////////////////////////////////////////////////////
///////////////////////////////////////////////////////////////////////////////////////////////////

/** Serialized and sent from the Driver to the Executors */
case class DeltaInputPartition(serializedScanFileRow: String, serializedScanState: String)
    extends InputPartition with Serializable
