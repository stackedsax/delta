package io.delta.write

import io.delta.DataUtils
import io.delta.data.AbstractSparkRowArrayToKernelColumnVectorWrapper
import io.delta.engine.KernelSparkEngine
import io.delta.kernel.data.{FilteredColumnarBatch, Row => KernelRow}
import io.delta.kernel.defaults.internal.data.DefaultColumnarBatch
import io.delta.kernel.defaults.internal.json.JsonUtils
import io.delta.kernel.expressions.Literal
import io.delta.kernel.internal.InternalScanFileUtils
import io.delta.kernel.internal.actions.AddFile.{FULL_SCHEMA => ADD_FILE_SCHEMA}
import io.delta.kernel.internal.actions.RemoveFile.{FULL_SCHEMA => REMOVE_FILE_SCHEMA}
import io.delta.kernel.internal.actions.SingleAction
import io.delta.kernel.internal.data.{GenericRow, TransactionStateRow}
import io.delta.kernel.types.{BooleanType, IntegerType, LongType, StringType}
import io.delta.kernel.utils.{CloseableIterable, CloseableIterator}
import io.delta.kernel.{Operation, Table => KernelTable, Transaction => KernelTransaction}
import io.delta.read.{DeltaInputPartition, DeltaScan}
import org.apache.hadoop.conf.Configuration
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.write._

import java.util
import scala.collection.JavaConverters._

class SparkWriteBuilder(kernelTable: KernelTable, logicalWriteInfo: LogicalWriteInfo)
    extends WriteBuilder {

  var readScan: Option[DeltaScan] = None

  def injectReadScan(readScan: DeltaScan): Unit = {
    this.readScan = Some(readScan)
  }

  override def build(): Write = {
    new SparkWrite(kernelTable, logicalWriteInfo, readScan)
  }
}

class SparkWrite(
    kernelTable: KernelTable,
    logicalWriteInfo: LogicalWriteInfo,
    readScan: Option[DeltaScan])
    extends Write {

  override def toBatch: BatchWrite = {
    new SparkBatchWrite(kernelTable, logicalWriteInfo, readScan)
  }
}

private class SparkBatchWrite(
    kernelTable: KernelTable,
    logicalWriteInfo: LogicalWriteInfo,
    readScan: Option[DeltaScan])
    extends BatchWrite {

  private var committed = false
  private val engine = KernelSparkEngine.createOnDriver()
  private val txn = kernelTable
    .createTransactionBuilder(engine, "kernel-spark-dsv2", Operation.WRITE)
    .build(engine)
  val txnStateRowSerialized: String = JsonUtils.rowToJson(txn.getTransactionState(engine))

  override def createBatchWriterFactory(info: PhysicalWriteInfo): DataWriterFactory = {
    new SparkBatchWriterFactory(txnStateRowSerialized)
  }

  override def commit(messages: Array[WriterCommitMessage]): Unit = {
    if (committed) {
      throw new IllegalStateException("commit() is called more than once")
    }
    committed = true

    val removeFileRows: Array[KernelRow] = readScan.map { scan =>
      scan.planInputPartitions().map { partition =>
        val scanFileRow = JsonUtils.rowFromJson(
          partition.asInstanceOf[DeltaInputPartition].serializedScanState,
          InternalScanFileUtils.SCAN_FILE_SCHEMA)
        val addRow = InternalScanFileUtils.getAddFileEntry(scanFileRow)
        val now = System.currentTimeMillis()

        val removeFileOrdinalMap = new util.HashMap[java.lang.Integer, java.lang.Object]()
        removeFileOrdinalMap.put(
          REMOVE_FILE_SCHEMA.indexOf("path"),
          addRow.getString(ADD_FILE_SCHEMA.indexOf("path")))
        removeFileOrdinalMap.put(
          REMOVE_FILE_SCHEMA.indexOf("deletionTimestamp"),
          java.lang.Long.valueOf(now))
        removeFileOrdinalMap.put(
          REMOVE_FILE_SCHEMA.indexOf("dataChange"),
          java.lang.Boolean.TRUE)
        removeFileOrdinalMap.put(
          REMOVE_FILE_SCHEMA.indexOf("extendedFileMetadata"),
          java.lang.Boolean.TRUE)
        removeFileOrdinalMap.put(
          REMOVE_FILE_SCHEMA.indexOf("partitionValues"),
          addRow.getMap(ADD_FILE_SCHEMA.indexOf("partitionValues")))
        removeFileOrdinalMap.put(
          REMOVE_FILE_SCHEMA.indexOf("size"),
          java.lang.Long.valueOf(addRow.getLong(ADD_FILE_SCHEMA.indexOf("size"))))

        SingleAction.createRemoveFileSingleAction(
          new GenericRow(REMOVE_FILE_SCHEMA, removeFileOrdinalMap))
      }
    }.getOrElse(Array.empty)

    val writtenDataActionsArray = messages
      .collect { case msg: SparkWriterCommitMessage => msg }
      .flatMap(_.serializedActions)
      .map(JsonUtils.rowFromJson(_, SingleAction.FULL_SCHEMA))

    txn.commit(engine, arrayToCloseableIterable(writtenDataActionsArray ++ removeFileRows))
  }

  override def abort(messages: Array[WriterCommitMessage]): Unit = {}

  private def arrayToCloseableIterable[T](array: Array[T]): CloseableIterable[T] =
    new CloseableIterable[T] {
      override def iterator: CloseableIterator[T] = new CloseableIterator[T] {
        private val arrayIterator = array.iterator
        override def hasNext: Boolean = arrayIterator.hasNext
        override def next(): T = arrayIterator.next()
        override def close(): Unit = {}
      }
      override def close(): Unit = {}
    }
}

private class SparkBatchWriterFactory(txnStateRowSerialized: String)
    extends DataWriterFactory
    with Serializable {

  override def createWriter(partitionId: Int, taskId: Long): DataWriter[InternalRow] = {
    new SparkBatchDataWriter(txnStateRowSerialized, partitionId, taskId)
  }
}

private class SparkBatchDataWriter(txnStateRowSerialized: String, partitionId: Int, taskId: Long)
    extends DataWriter[InternalRow] {

  private val engine = io.delta.kernel.defaults.engine.DefaultEngine.create(new Configuration())
  private val txnStateRow = JsonUtils.rowFromJson(txnStateRowSerialized, TransactionStateRow.SCHEMA)
  private val partitionColNames = TransactionStateRow.getPartitionColumnsList(txnStateRow)
  private val tableSchema = TransactionStateRow.getLogicalSchema(engine, txnStateRow)
  private val partitionedRecords = scala.collection.mutable
    .Map[Map[String, Literal], scala.collection.mutable.ArrayBuffer[InternalRow]]()

  override def write(record: InternalRow): Unit = {
    val partitionValues = DataUtils.sparkRowToKernelPartitionValues(
      record, tableSchema, partitionColNames.asScala)
    partitionedRecords
      .getOrElseUpdate(partitionValues, scala.collection.mutable.ArrayBuffer[InternalRow]())
      .append(record.copy())
  }

  override def commit(): WriterCommitMessage = {
    val serializedActions = partitionedRecords.flatMap { case (partitionValues, records) =>
      commitPartition(partitionValues.asJava, records.toArray)
    }.toArray
    partitionedRecords.clear()
    new SparkWriterCommitMessage(serializedActions)
  }

  private def commitPartition(
      partitionValues: java.util.Map[String, Literal],
      records: Array[InternalRow]): Array[String] = {
    val logicalData = toKernelColumnarBatch(records)
    val physicalData = KernelTransaction.transformLogicalData(
      engine, txnStateRow, logicalData, partitionValues)
    val writeContext = KernelTransaction.getWriteContext(engine, txnStateRow, partitionValues)

    val dataFiles = engine.getParquetHandler().writeParquetFiles(
      writeContext.getTargetDirectory(), physicalData, writeContext.getStatisticsColumns())
    val actionsIter = KernelTransaction.generateAppendActions(
      engine, txnStateRow, dataFiles, writeContext)

    try {
      val buffer = scala.collection.mutable.ArrayBuffer.empty[String]
      while (actionsIter.hasNext) buffer += JsonUtils.rowToJson(actionsIter.next())
      buffer.toArray
    } finally {
      actionsIter.close()
    }
  }

  override def abort(): Unit = {}
  override def close(): Unit = {}

  private def toKernelColumnarBatch(
      records: Array[InternalRow]): CloseableIterator[FilteredColumnarBatch] = {
    val numColumns = tableSchema.length()
    val columnVectors = (0 until numColumns).map { i =>
      tableSchema.at(i).getDataType match {
        case dt: IntegerType =>
          new AbstractSparkRowArrayToKernelColumnVectorWrapper(dt, records, i) {
            override def getInt(rowId: Int): Int = {
              checkValidRowId(rowId)
              bufferReference(rowId).getInt(colIdx)
            }
          }
        case dt: StringType =>
          new AbstractSparkRowArrayToKernelColumnVectorWrapper(dt, records, i) {
            override def getString(rowId: Int): String = {
              checkValidRowId(rowId)
              bufferReference(rowId).getUTF8String(colIdx).toString
            }
          }
        case dt: BooleanType =>
          new AbstractSparkRowArrayToKernelColumnVectorWrapper(dt, records, i) {
            override def getBoolean(rowId: Int): Boolean = {
              checkValidRowId(rowId)
              bufferReference(rowId).getBoolean(colIdx)
            }
          }
        case dt: LongType =>
          new AbstractSparkRowArrayToKernelColumnVectorWrapper(dt, records, i) {
            override def getLong(rowId: Int): Long = {
              checkValidRowId(rowId)
              bufferReference(rowId).getLong(colIdx)
            }
          }
        case dt => throw new UnsupportedOperationException(s"Unsupported data type: $dt")
      }
    }.toArray.asInstanceOf[Array[io.delta.kernel.data.ColumnVector]]

    val batch = new FilteredColumnarBatch(
      new DefaultColumnarBatch(records.length, tableSchema, columnVectors),
      java.util.Optional.empty())
    io.delta.kernel.internal.util.Utils.singletonCloseableIterator(batch)
  }
}

class SparkWriterCommitMessage(val serializedActions: Array[String])
    extends WriterCommitMessage
    with Serializable
