package io.delta

import io.delta.engine.KernelSparkEngine
import io.delta.kernel.exceptions.TableNotFoundException
import io.delta.kernel.internal.SnapshotImpl
import io.delta.kernel.internal.util.VectorUtils
import io.delta.read.DeltaScanBuilder
import io.delta.write.SparkWriteBuilder
import org.apache.spark.sql.connector.catalog.{SupportsRead, SupportsRowLevelOperations, SupportsWrite, Table, TableCapability}
import org.apache.spark.sql.connector.expressions.{Expressions, Transform}
import org.apache.spark.sql.connector.read.ScanBuilder
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, RowLevelOperationBuilder, RowLevelOperationInfo, WriteBuilder}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import scala.collection.JavaConverters._

class DeltaTable(path: String)
    extends Table
    with SupportsWrite
    with SupportsRead
    with SupportsRowLevelOperations {

  private lazy val kernelEngine = KernelSparkEngine.createOnDriver()
  private lazy val kernelTable = io.delta.kernel.Table.forPath(kernelEngine, path)

  override def name(): String = s"delta.`$path`"

  override def schema(): StructType = {
    try {
      SchemaUtils.convertKernelSchemaToSparkSchema(
        kernelTable.getLatestSnapshot(kernelEngine).getSchema(kernelEngine))
    } catch {
      case _: TableNotFoundException => new StructType()
    }
  }

  override def capabilities(): java.util.Set[TableCapability] = {
    Set(TableCapability.BATCH_WRITE, TableCapability.BATCH_READ).asJava
  }

  override def newWriteBuilder(writeInfo: LogicalWriteInfo): WriteBuilder = {
    new SparkWriteBuilder(kernelTable, writeInfo)
  }

  override def partitioning(): Array[Transform] = {
    try {
      val partColNames = VectorUtils.toJavaList[String](
        kernelTable.getLatestSnapshot(kernelEngine)
          .asInstanceOf[SnapshotImpl]
          .getMetadata
          .getPartitionColumns)
      partColNames.asScala.map(Expressions.identity).toArray
    } catch {
      case _: TableNotFoundException => Array.empty
    }
  }

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
    new DeltaScanBuilder(kernelTable, kernelEngine)
  }

  override def newRowLevelOperationBuilder(
      info: RowLevelOperationInfo): RowLevelOperationBuilder = {
    new DeltaRowLevelOperationBuilder(kernelTable, kernelEngine, info)
  }
}
