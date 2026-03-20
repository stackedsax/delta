package io.delta.read

import io.delta.data.{KernelColumnarBatchToSparkColumnarBatchWrapper, KernelRowToSparkRowWrapper}
import io.delta.engine.KernelSparkEngine
import io.delta.kernel.internal.util.Utils
import io.delta.kernel.utils.{CloseableIterator, FileStatus}
import kernel.oxidized_java.{RustScanFileRow, RustScanFileState}
import org.apache.spark.SparkEnv
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.read.{InputPartition, PartitionReader, PartitionReaderFactory}
import org.apache.spark.sql.vectorized.ColumnarBatch

import java.util.Optional

class DeltaReaderFactory extends PartitionReaderFactory {

  override def createReader(partition: InputPartition): PartitionReader[InternalRow] = {
    new DeltaPartitionReaderOfRows(partition.asInstanceOf[DeltaInputPartition])
  }

  override def createColumnarReader(partition: InputPartition): PartitionReader[ColumnarBatch] = {
    new DeltaPartitionReaderOfColumnarBatch(partition.asInstanceOf[DeltaInputPartition])
  }

  override def supportColumnarReads(partition: InputPartition): Boolean = {
    Option(SparkEnv.get)
      .map(_.conf.getBoolean("io.delta.kernel.spark.supportColumnarReads", defaultValue = true))
      .getOrElse(true)
  }
}

abstract class DeltaPartitionReader[T](deltaInputPartition: DeltaInputPartition)
    extends PartitionReader[T] {

  protected val engine = KernelSparkEngine.createOnExecutor()
  protected val scanFileRow = new RustScanFileRow(
    Optional.empty(),
    deltaInputPartition.relativePath,
    deltaInputPartition.fileSize,
    Optional.empty())
  protected val scanState = RustScanFileState.fromJson(deltaInputPartition.serializedScanState)

  protected val absoluteFilePath: String = {
    val decodedPath = java.net.URLDecoder.decode(scanFileRow.path, "UTF-8")
    if (decodedPath.startsWith("/") || decodedPath.contains("://")) decodedPath
    else s"${scanState.tableRoot}/$decodedPath"
  }

  protected val physicalRowDataIter = engine.getParquetHandler.readParquetFiles(
    Utils.singletonCloseableIterator(FileStatus.of(absoluteFilePath, scanFileRow.size, 0)),
    scanState.readSchema,
    java.util.Optional.empty())

  protected val logicalRowDataColumnarBatchIter =
    Transformer.transformPhysicalData(engine, scanState, scanFileRow, physicalRowDataIter)
}

class DeltaPartitionReaderOfRows(deltaInputPartition: DeltaInputPartition)
    extends DeltaPartitionReader[InternalRow](deltaInputPartition) {

  private var rowIter: CloseableIterator[io.delta.kernel.data.Row] = _
  private var curr: io.delta.kernel.data.Row = _
  private var closed = false

  override def close(): Unit = {
    logicalRowDataColumnarBatchIter.close()
    if (rowIter != null) rowIter.close()
    closed = true
  }

  override def next(): Boolean = {
    if (closed) return false
    if (rowIter != null && rowIter.hasNext) {
      curr = rowIter.next()
      true
    } else if (logicalRowDataColumnarBatchIter.hasNext) {
      rowIter = logicalRowDataColumnarBatchIter.next().getRows
      next()
    } else {
      false
    }
  }

  override def get(): InternalRow = {
    if (curr == null) throw new NoSuchElementException("No current row; call next() first.")
    new KernelRowToSparkRowWrapper(curr)
  }
}

class DeltaPartitionReaderOfColumnarBatch(deltaInputPartition: DeltaInputPartition)
    extends DeltaPartitionReader[ColumnarBatch](deltaInputPartition) {

  private var currentBatch: KernelColumnarBatchToSparkColumnarBatchWrapper = _
  private var closed = false

  override def next(): Boolean = {
    if (closed) return false
    if (logicalRowDataColumnarBatchIter.hasNext) {
      currentBatch = KernelColumnarBatchToSparkColumnarBatchWrapper(
        logicalRowDataColumnarBatchIter.next())
      true
    } else {
      false
    }
  }

  override def get(): ColumnarBatch = {
    if (currentBatch == null) throw new NoSuchElementException("No current batch; call next() first.")
    currentBatch
  }

  override def close(): Unit = {
    if (!closed) {
      logicalRowDataColumnarBatchIter.close()
      if (currentBatch != null) currentBatch.close()
      closed = true
    }
  }
}
