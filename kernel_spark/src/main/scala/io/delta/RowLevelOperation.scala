package io.delta

import io.delta.kernel.{Table => KernelTable}
import io.delta.kernel.engine.{Engine => KernelEngine}
import io.delta.read.{DeltaScan, DeltaScanBuilder}
import io.delta.write.{DeltaOfRowsWriteBuilder, SparkWriteBuilder}
import org.apache.spark.sql.connector.expressions.{Expressions, NamedReference}
import org.apache.spark.sql.connector.read.{ScanBuilder, Scan => SparkScan}
import org.apache.spark.sql.connector.write.{DeltaWriteBuilder, LogicalWriteInfo, RowLevelOperation, RowLevelOperationBuilder, RowLevelOperationInfo, SupportsDelta, WriteBuilder}
import org.apache.spark.sql.util.CaseInsensitiveStringMap

sealed trait RowLevelOperationMode { def description: String }
case object CopyOnWrite extends RowLevelOperationMode { val description = "copy-on-write" }
case object MergeOnRead extends RowLevelOperationMode { val description = "merge-on-read" }

class DeltaRowLevelOperationBuilder(
    kernelTable: KernelTable,
    kernelEngine: KernelEngine,
    info: RowLevelOperationInfo)
    extends RowLevelOperationBuilder {

  val mode: RowLevelOperationMode = CopyOnWrite

  override def build(): RowLevelOperation = mode match {
    case CopyOnWrite => new CopyOnWriteRowLevelOperation(kernelTable, kernelEngine, info)
    case MergeOnRead => new MergeOnReadRowLevelOperation(kernelTable, kernelEngine, info)
  }

}

abstract class BaseDeltaRowLevelOperation(
    kernelTable: KernelTable,
    kernelEngine: KernelEngine,
    info: RowLevelOperationInfo)
    extends RowLevelOperation {

  protected var readScan: DeltaScan = _
  protected var lazyScanBuilder: DeltaScanBuilder = _

  override def command(): RowLevelOperation.Command = info.command()

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
    if (lazyScanBuilder == null) {
      lazyScanBuilder = new DeltaScanBuilder(kernelTable, kernelEngine) {
        override def build(): SparkScan = {
          val scan = super.build().asInstanceOf[DeltaScan]
          BaseDeltaRowLevelOperation.this.readScan = scan
          scan
        }
      }
    }
    lazyScanBuilder
  }
}

class CopyOnWriteRowLevelOperation(
    kernelTable: KernelTable,
    kernelEngine: KernelEngine,
    info: RowLevelOperationInfo)
    extends BaseDeltaRowLevelOperation(kernelTable, kernelEngine, info) {

  private var lazyWriteBuilder: SparkWriteBuilder = _

  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = {
    if (lazyWriteBuilder == null) {
      lazyWriteBuilder = new SparkWriteBuilder(kernelTable, info)
      lazyWriteBuilder.injectReadScan(readScan)
    }
    lazyWriteBuilder
  }
}

class MergeOnReadRowLevelOperation(
    kernelTable: KernelTable,
    kernelEngine: KernelEngine,
    info: RowLevelOperationInfo)
    extends BaseDeltaRowLevelOperation(kernelTable, kernelEngine, info)
    with SupportsDelta {

  private var lazyWriteBuilder: DeltaOfRowsWriteBuilder = _

  override def newWriteBuilder(info: LogicalWriteInfo): DeltaWriteBuilder = {
    if (lazyWriteBuilder == null) {
      lazyWriteBuilder = new DeltaOfRowsWriteBuilder(kernelTable)
    }
    lazyWriteBuilder
  }

  override def rowId(): Array[NamedReference] =
    Array(Expressions.column("_metadata.file_path"), Expressions.column("_metadata.row_index"))
}
