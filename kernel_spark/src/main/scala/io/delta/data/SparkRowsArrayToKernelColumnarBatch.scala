package io.delta.data

import io.delta.kernel.data.{ColumnVector => KernelColumnVector, ColumnarBatch => KernelColumnarBatch, MapValue}
import io.delta.kernel.{types => kerneltypes}
import org.apache.spark.sql.catalyst.{InternalRow => SparkInternalRow}
import org.apache.spark.sql.catalyst.util.ArrayData

class SparkRowsArrayToKernelColumnarBatch(
    sparkRows: Array[SparkInternalRow],
    kernelSchema: kerneltypes.StructType)
    extends KernelColumnarBatch {

  private val columnVectorCache: Array[Option[KernelColumnVector]] =
    Array.fill(kernelSchema.length())(None)

  override def getSchema: kerneltypes.StructType = kernelSchema

  override def getSize: Int = sparkRows.length

  override def getColumnVector(ordinal: Int): KernelColumnVector = {
    if (columnVectorCache(ordinal).isEmpty) {
      columnVectorCache(ordinal) = Some(createColumnVector(kernelSchema.at(ordinal).getDataType, sparkRows, ordinal))
    }
    columnVectorCache(ordinal).get
  }

  private def createColumnVector(
      columnType: kerneltypes.DataType,
      rowBuffer: Array[SparkInternalRow],
      ordinal: Int): KernelColumnVector = {
    columnType match {
      case _: kerneltypes.IntegerType =>
        new AbstractSparkRowArrayToKernelColumnVectorWrapper(
          columnType,
          rowBuffer,
          colIdx = ordinal) {
          override def getInt(rowId: Int): Int = {
            checkValidRowId(rowId)
            bufferReference(rowId).getInt(colIdx)
          }
        }

      case _: kerneltypes.StringType =>
        new AbstractSparkRowArrayToKernelColumnVectorWrapper(
          columnType,
          rowBuffer,
          colIdx = ordinal) {
          override def getString(rowId: Int): String = {
            checkValidRowId(rowId)
            bufferReference(rowId).getUTF8String(colIdx).toString
          }
        }

      case _: kerneltypes.BooleanType =>
        new AbstractSparkRowArrayToKernelColumnVectorWrapper(
          columnType,
          rowBuffer,
          colIdx = ordinal) {
          override def getBoolean(rowId: Int): Boolean = {
            checkValidRowId(rowId)
            bufferReference(rowId).getBoolean(colIdx)
          }
        }

      case _: kerneltypes.LongType =>
        new AbstractSparkRowArrayToKernelColumnVectorWrapper(
          columnType,
          rowBuffer,
          colIdx = ordinal) {
          override def getLong(rowId: Int): Long = {
            checkValidRowId(rowId)
            bufferReference(rowId).getLong(colIdx)
          }
        }

      case _: kerneltypes.FloatType =>
        new AbstractSparkRowArrayToKernelColumnVectorWrapper(
          columnType,
          rowBuffer,
          colIdx = ordinal) {
          override def getFloat(rowId: Int): Float = {
            checkValidRowId(rowId)
            bufferReference(rowId).getFloat(colIdx)
          }
        }

      case _: kerneltypes.DoubleType =>
        new AbstractSparkRowArrayToKernelColumnVectorWrapper(
          columnType,
          rowBuffer,
          colIdx = ordinal) {
          override def getDouble(rowId: Int): Double = {
            checkValidRowId(rowId)
            bufferReference(rowId).getDouble(colIdx)
          }
        }

      case structType: kerneltypes.StructType =>
        new SparkStructColumnVector(structType, rowBuffer, ordinal)

      case mapType: kerneltypes.MapType =>
        new SparkMapColumnVector(mapType, rowBuffer, ordinal)

      case unsupported =>
        throw new UnsupportedOperationException(s"Unsupported data type: $unsupported")
    }
  }

  private class SparkStructColumnVector(
      structType: kerneltypes.StructType,
      rowBuffer: Array[SparkInternalRow],
      structOrdinal: Int)
      extends AbstractSparkRowArrayToKernelColumnVectorWrapper(structType, rowBuffer, structOrdinal) {

    override def getChild(childOrdinal: Int): KernelColumnVector = {
      val childType = structType.at(childOrdinal).getDataType
      val structRows = rowBuffer.map { row =>
        val parentNull = if (row == null) {
          true
        } else {
          try {
            row.isNullAt(structOrdinal)
          } catch {
            case _: NullPointerException => false
          }
        }
        if (parentNull) {
          null
        } else {
          try {
            row.getStruct(structOrdinal, structType.length())
          } catch {
            case _: NullPointerException => null
          }
        }
      }
      createColumnVector(childType, structRows, childOrdinal)
    }

    override def isNullAt(rowId: Int): Boolean = {
      checkValidRowId(rowId)
      val row = rowBuffer(rowId)
      if (row == null) {
        true
      } else {
        try {
          row.isNullAt(structOrdinal)
        } catch {
          case _: NullPointerException => false
        }
      }
    }
  }

  private class SparkMapColumnVector(
      mapType: kerneltypes.MapType,
      rowBuffer: Array[SparkInternalRow],
      mapOrdinal: Int)
      extends AbstractSparkRowArrayToKernelColumnVectorWrapper(mapType, rowBuffer, mapOrdinal) {

    override def getMap(rowId: Int): MapValue = {
      checkValidRowId(rowId)
      if (isNullAt(rowId)) {
        null
      } else {
        val row = bufferReference(rowId)
        val mapData = row.getMap(mapOrdinal)
        val keyType = mapType.getKeyType
        val valueType = mapType.getValueType
        val keys = new SparkArrayDataColumnVector(keyType, mapData.keyArray())
        val values = new SparkArrayDataColumnVector(valueType, mapData.valueArray())
        new MapValue {
          override def getSize: Int = mapData.numElements()
          override def getKeys: KernelColumnVector = keys
          override def getValues: KernelColumnVector = values
        }
      }
    }
  }

  private class SparkArrayDataColumnVector(
      elementType: kerneltypes.DataType,
      arrayData: ArrayData)
      extends KernelColumnVector {

    override def getDataType: kerneltypes.DataType = elementType
    override def getSize: Int = if (arrayData == null) 0 else arrayData.numElements()
    override def close(): Unit = {}
    override def isNullAt(rowId: Int): Boolean = arrayData == null || arrayData.isNullAt(rowId)

    override def getBoolean(rowId: Int): Boolean = arrayData.getBoolean(rowId)
    override def getInt(rowId: Int): Int = arrayData.getInt(rowId)
    override def getLong(rowId: Int): Long = arrayData.getLong(rowId)
    override def getFloat(rowId: Int): Float = arrayData.getFloat(rowId)
    override def getDouble(rowId: Int): Double = arrayData.getDouble(rowId)
    override def getString(rowId: Int): String = arrayData.getUTF8String(rowId).toString
  }
}
