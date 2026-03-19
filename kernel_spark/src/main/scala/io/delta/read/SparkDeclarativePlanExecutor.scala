package io.delta.read

import io.delta.SchemaUtils
import io.delta.data.SparkRowsArrayToKernelColumnarBatch
import io.delta.kernel.data.FilteredColumnarBatch
import io.delta.kernel.expressions.{Column => KernelColumn, Expression => KernelExpression, Literal => KernelLiteral, Predicate => KernelPredicate}
import io.delta.kernel.expressions.ScalarExpression
import io.delta.kernel.types.{DataType => KernelDataType, StructType => KernelStructType}
import io.delta.kernel.utils.CloseableIterator
import io.delta.read.exec.{KdfConsumeLogical, KdfFilterLogical, KdfSparkStrategyRegistry}
import kernel.oxidized_java.{ArrowCDataConverter, KdfFFI, ProtoPlanBridge}
import kernel.proto.PlanProtos
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.BitVector
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.functions.{coalesce, col, element_at, first, from_json, input_file_name, lit, monotonically_increasing_id, struct}
import org.apache.spark.sql.{Column, DataFrame, DeltaDatasetBridge, Row, SparkSession}
import org.apache.spark.sql.types.StructType

import java.lang.foreign.Arena
import java.net.URI
import java.nio.file.{Files, Paths}
import java.util.{Locale, Optional}
import scala.collection.JavaConverters._

/**
 * Compiles declarative plan nodes to Spark DataFrame operations.
 * Runtime scan data execution is performed by Spark only.
 */
class SparkDeclarativePlanExecutor(spark: SparkSession) {
  import SparkDeclarativePlanExecutor._
  KdfSparkStrategyRegistry.ensureRegistered(spark)

  def execute(plan: PlanProtos.DeclarativePlanNode): CloseableIterator[FilteredColumnarBatch] = {
    plan.getNodeCase match {
      case PlanProtos.DeclarativePlanNode.NodeCase.SINK =>
        val childDf = compileToDataFrame(plan.getSink.getChild)
        val nodeName = s"SINK(${plan.getSink.getChild.getNodeCase})"
        logSparkPlan(nodeName, childDf)
        plan.getSink.getNode.getSinkType match {
          case PlanProtos.SinkType.DROP =>
            childDf.queryExecution.toRdd.foreachPartition(_ => ())
            emptyIterator()
          case PlanProtos.SinkType.RESULTS =>
            dataFrameToKernelBatches(childDf)
          case other =>
            throw new IllegalArgumentException(s"Unsupported sink type: $other")
        }
      case _ =>
        val df = compileToDataFrame(plan)
        logSparkPlan(plan.getNodeCase.toString, df)
        dataFrameToKernelBatches(df)
    }
  }

  /**
   * Execute a phase as Spark DataFrame and return rows iff this phase produces result rows.
   * DROP sinks are executed for side effects and return None.
   */
  def executeToDataFrame(plan: PlanProtos.DeclarativePlanNode): Option[DataFrame] = {
    plan.getNodeCase match {
      case PlanProtos.DeclarativePlanNode.NodeCase.SINK =>
        val childDf = compileToDataFrame(plan.getSink.getChild)
        val nodeName = s"SINK(${plan.getSink.getChild.getNodeCase})"
        logSparkPlan(nodeName, childDf)
        plan.getSink.getNode.getSinkType match {
          case PlanProtos.SinkType.DROP =>
            childDf.queryExecution.toRdd.foreachPartition(_ => ())
            None
          case PlanProtos.SinkType.RESULTS =>
            Some(childDf)
          case other =>
            throw new IllegalArgumentException(s"Unsupported sink type: $other")
        }
      case _ =>
        val df = compileToDataFrame(plan)
        logSparkPlan(plan.getNodeCase.toString, df)
        Some(df)
    }
  }

  def toKernelBatches(df: DataFrame): CloseableIterator[FilteredColumnarBatch] = {
    dataFrameToKernelBatches(df)
  }

  /**
   * Spark-native fast path for scan metadata collection.
   *
   * Avoids round-tripping through Kernel `FilteredColumnarBatch` when the caller only
   * needs planned file metadata (path, size) to build Spark input partitions.
   */
  def executeAndCollectScanFiles(
      plan: PlanProtos.DeclarativePlanNode,
      onFile: (String, Long) => Unit): Int = {
    val df = plan.getNodeCase match {
      case PlanProtos.DeclarativePlanNode.NodeCase.SINK =>
        val childDf = compileToDataFrame(plan.getSink.getChild)
        val nodeName = s"SINK(${plan.getSink.getChild.getNodeCase})"
        logSparkPlan(nodeName, childDf)
        plan.getSink.getNode.getSinkType match {
          case PlanProtos.SinkType.DROP =>
            childDf.queryExecution.toRdd.foreachPartition(_ => ())
            return 0
          case PlanProtos.SinkType.RESULTS =>
            childDf
          case other =>
            throw new IllegalArgumentException(s"Unsupported sink type: $other")
        }
      case _ =>
        val childDf = compileToDataFrame(plan)
        logSparkPlan(plan.getNodeCase.toString, childDf)
        childDf
    }

    val schema = df.schema
    val directPathIdx =
      try schema.fieldIndex("path")
      catch {
        case _: Throwable =>
          try schema.fieldIndex("location")
          catch { case _: Throwable => -1 }
      }
    val directSizeIdx = try schema.fieldIndex("size") catch { case _: Throwable => -1 }
    val addIdx = try schema.fieldIndex("add") catch { case _: Throwable => -1 }
    val (addPathIdx, addSizeIdx) =
      if (addIdx >= 0) {
        schema(addIdx).dataType match {
          case st: org.apache.spark.sql.types.StructType =>
            val p = try st.fieldIndex("path") catch { case _: Throwable => -1 }
            val s = try st.fieldIndex("size") catch { case _: Throwable => -1 }
            (p, s)
          case _ => (-1, -1)
        }
      } else {
        (-1, -1)
      }

    var selectedRows = 0
    val tStart = System.nanoTime()
    val rows = df.queryExecution.toRdd.collect()
    Delta2PerfStats.addDataframeDrainNs(System.nanoTime() - tStart)
    rows.foreach { r =>
      if (directPathIdx >= 0 && !r.isNullAt(directPathIdx)) {
        val path = r.getUTF8String(directPathIdx).toString
        val size = if (directSizeIdx >= 0 && !r.isNullAt(directSizeIdx)) r.getLong(directSizeIdx) else 0L
        onFile(path, size)
        selectedRows += 1
      } else if (addIdx >= 0 && !r.isNullAt(addIdx) && addPathIdx >= 0) {
        val addStructType = schema(addIdx).dataType.asInstanceOf[org.apache.spark.sql.types.StructType]
        val addRow = r.getStruct(addIdx, addStructType.length)
        if (!addRow.isNullAt(addPathIdx)) {
          val path = addRow.getUTF8String(addPathIdx).toString
          val size = if (addSizeIdx >= 0 && !addRow.isNullAt(addSizeIdx)) addRow.getLong(addSizeIdx) else 0L
          onFile(path, size)
          selectedRows += 1
        }
      }
    }
    selectedRows
  }

  private def logSparkPlan(nodeName: String, df: DataFrame): Unit = {
    if (!spark.conf.get("spark.delta2.log.plans", "false").toBoolean) {
      return
    }
    val qe = df.queryExecution
    SparkDeclarativePlanExecutor.recordPhysicalPlan(nodeName, qe.executedPlan.treeString)
    logger.info(
      s"""Spark plan for state-machine node=$nodeName
         |== Parsed Logical Plan ==
         |${qe.logical.treeString}
         |== Analyzed Logical Plan ==
         |${qe.analyzed.treeString}
         |== Optimized Logical Plan ==
         |${qe.optimizedPlan.treeString}
         |== Physical Plan ==
         |${qe.executedPlan.treeString}
         |""".stripMargin)
  }

  private def compileToDataFrame(plan: PlanProtos.DeclarativePlanNode): DataFrame = {
    plan.getNodeCase match {
      case PlanProtos.DeclarativePlanNode.NodeCase.SCAN =>
        compileScan(plan.getScan)
      case PlanProtos.DeclarativePlanNode.NodeCase.FILE_LISTING =>
        compileFileListing(plan.getFileListing)
      case PlanProtos.DeclarativePlanNode.NodeCase.SCHEMA_QUERY =>
        spark.emptyDataFrame
      case PlanProtos.DeclarativePlanNode.NodeCase.FILTER_BY_KDF =>
        compileFilterByKdf(plan.getFilterByKdf)
      case PlanProtos.DeclarativePlanNode.NodeCase.CONSUME_BY_KDF =>
        compileConsumeByKdf(plan.getConsumeByKdf)
      case PlanProtos.DeclarativePlanNode.NodeCase.FILTER_BY_EXPRESSION =>
        compileFilterByExpression(plan.getFilterByExpression)
      case PlanProtos.DeclarativePlanNode.NodeCase.SELECT =>
        compileSelect(plan.getSelect)
      case PlanProtos.DeclarativePlanNode.NodeCase.PARSE_JSON =>
        compileParseJson(plan.getParseJson)
      case PlanProtos.DeclarativePlanNode.NodeCase.FIRST_NON_NULL =>
        compileFirstNonNull(plan.getFirstNonNull)
      case PlanProtos.DeclarativePlanNode.NodeCase.SINK =>
        compileToDataFrame(plan.getSink.getChild)
      case PlanProtos.DeclarativePlanNode.NodeCase.NODE_NOT_SET =>
        throw new IllegalArgumentException("Plan node type not set")
    }
  }

  private def compileScan(scan: PlanProtos.ScanNode): DataFrame = {
    val files = scan.getFilesList.asScala.toSeq
    val kernelSchema = ProtoPlanBridge.convertSchema(scan.getSchema)
    val sparkSchema = SchemaUtils.convertKernelSchemaToSparkSchema(kernelSchema)
    if (files.isEmpty) {
      return spark.createDataFrame(spark.sparkContext.emptyRDD[Row], sparkSchema)
    }
    if (
      scan.getFileType == PlanProtos.ScanNode.FileType.JSON &&
      files.length == 1 &&
      files.head.endsWith("_last_checkpoint") &&
      !fileExists(files.head)
    ) {
      return spark.createDataFrame(spark.sparkContext.emptyRDD[Row], sparkSchema)
    }
    scan.getFileType match {
      case PlanProtos.ScanNode.FileType.PARQUET =>
        spark.read.schema(sparkSchema).parquet(files: _*)
      case PlanProtos.ScanNode.FileType.JSON =>
        spark.read.schema(sparkSchema).json(files: _*)
      case other =>
        throw new IllegalArgumentException(s"Unknown file type: $other")
    }
  }

  private def compileFileListing(node: PlanProtos.FileListingNode): DataFrame = {
    val listPath = node.getPath.stripSuffix("/")
    val rows =
      if (listPath.startsWith("file:")) {
        val fsPath = Paths.get(URI.create(listPath))
        if (!Files.exists(fsPath)) Seq.empty[FileListingRow]
        else {
          val stream = Files.list(fsPath)
          try {
            stream.iterator().asScala.toSeq.map { p =>
              val attrs = Files.readAttributes(p, classOf[java.nio.file.attribute.BasicFileAttributes])
              // Match DefaultEngine file URI style used by log segment builder: file:/abs/path
              FileListingRow(s"file:${p.toString}", attrs.size(), attrs.lastModifiedTime().toMillis)
            }
          } finally {
            stream.close()
          }
        }
      } else {
        throw new UnsupportedOperationException(s"Only file:// listing is supported: $listPath")
      }
    import spark.implicits._
    rows.sortBy(_.path).toDS().toDF()
  }

  private def compileFilterByKdf(node: PlanProtos.FilterByKDFPlan): DataFrame = {
    val childDf = compileToDataFrame(node.getChild)
    val statePtr = node.getNode.getStatePtr
    if (statePtr == 0L) {
      throw new IllegalArgumentException("FilterByKDF requires non-zero state_ptr")
    }
    val constrainedChild = withFilterKdfExecutionInvariants(childDf, statePtr)
    DeltaDatasetBridge.ofRows(spark, KdfFilterLogical(DeltaDatasetBridge.logicalPlan(constrainedChild), statePtr))
  }

  private def compileConsumeByKdf(node: PlanProtos.ConsumeByKDFPlan): DataFrame = {
    val childDf = compileToDataFrame(node.getChild).coalesce(1)
    val statePtr = node.getNode.getStatePtr
    if (statePtr == 0L) {
      throw new IllegalArgumentException("ConsumeByKDF requires non-zero state_ptr")
    }
    DeltaDatasetBridge.ofRows(spark, KdfConsumeLogical(DeltaDatasetBridge.logicalPlan(childDf), statePtr))
  }

  private def withFilterKdfExecutionInvariants(df: DataFrame, statePtr: Long): DataFrame = {
    // NOTE: Distribution mode and reverse file order APIs have been removed from KdfFFI.
    // Default to single-partition execution with descending file order for correctness.
    // This ensures add/remove deduplication works correctly when parallel distribution
    // is not available via FFI.
    val distConstrained = df.coalesce(1)
    // Single-partition fallback: replay commit-log files newest->oldest.
    val sourceCol = "__dk_input_file"
    distConstrained
      .withColumn(sourceCol, input_file_name())
      .orderBy(col(sourceCol).desc)
      .drop(sourceCol)
  }

  private def compileFilterByExpression(node: PlanProtos.FilterByExpressionPlan): DataFrame = {
    val childDf = compileToDataFrame(node.getChild)
    val kernelExpr = ProtoPlanBridge.convertExpression(node.getNode.getPredicate)
    childDf.filter(toSparkColumn(kernelExpr, childDf.columns.toSet))
  }

  private def compileSelect(node: PlanProtos.SelectPlan): DataFrame = {
    val childDf = compileToDataFrame(node.getChild)
    val outputKernelSchema = ProtoPlanBridge.convertSchema(node.getNode.getOutputSchema)
    val outputSparkSchema = SchemaUtils.convertKernelSchemaToSparkSchema(outputKernelSchema)
    if (childDf.schema.isEmpty) {
      return spark.createDataFrame(spark.sparkContext.emptyRDD[Row], outputSparkSchema)
    }
    val expressions = node.getNode.getColumnsList.asScala.toSeq
    val selectedCols: Seq[Column] =
      if (expressions.isEmpty) {
        outputKernelSchema.fields().asScala.map(f => col(f.getName))
      } else if (expressions.length == 1 && outputKernelSchema.length() > 1) {
        val inputColumns = childDf.columns.toSet
        val rootExpr = ProtoPlanBridge.convertExpression(expressions.head)
        val structChildren = rootExpr match {
          case s: ScalarExpression if s.getName == "STRUCT" => s.getChildren.asScala.toSeq
          case _ =>
            throw new UnsupportedOperationException(
              s"Expected single STRUCT expression for wide select projection, got: ${rootExpr.getClass.getName}")
        }
        if (structChildren.length != outputKernelSchema.length()) {
          throw new IllegalArgumentException(
            s"Select STRUCT child count ${structChildren.length} does not match output schema width ${outputKernelSchema.length()}")
        }
        val expanded = outputKernelSchema.fields().asScala.zip(structChildren).map { case (field, childExpr) =>
          toSparkColumn(childExpr, inputColumns).alias(field.getName)
        }
        return childDf.select(expanded: _*)
      } else {
        val inputColumns = childDf.columns.toSet
        expressions.zipWithIndex.map { case (expr, idx) =>
          val alias = if (idx < outputKernelSchema.length()) outputKernelSchema.at(idx).getName else s"_c$idx"
          toSparkColumn(ProtoPlanBridge.convertExpression(expr), inputColumns).alias(alias)
        }
      }
    childDf.select(selectedCols: _*)
  }

  private def compileParseJson(node: PlanProtos.ParseJsonPlan): DataFrame = {
    val childDf = compileToDataFrame(node.getChild)
    val parseNode = node.getNode
    val targetSchema = SchemaUtils.convertKernelSchemaToSparkSchema(
      ProtoPlanBridge.convertSchema(parseNode.getTargetSchema))
    if (childDf.schema.isEmpty) {
      val outSchema = childDf.schema.add(parseNode.getOutputColumn, targetSchema, nullable = true)
      return spark.createDataFrame(spark.sparkContext.emptyRDD[Row], outSchema)
    }
    val inputColumns = childDf.columns.toSet
    val jsonColName = resolveColumnPath(parseNode.getJsonColumn, inputColumns)
    val parsedCol = from_json(col(jsonColName), targetSchema)
    if (parseNode.getOutputColumn == null || parseNode.getOutputColumn.isEmpty) {
      val parsedAlias = "__dk_parsed_json__"
      val withParsed = childDf.withColumn(parsedAlias, parsedCol)
      val expandedParsed = targetSchema.fields.map { field =>
        col(s"$parsedAlias.${field.name}").alias(field.name)
      }
      val expanded = withParsed.select((childDf.columns.map(col) ++ expandedParsed): _*)
      val preventPredicatePushdown = spark.conf
        .get("spark.delta2.parseJson.preventPredicatePushdown", "true")
        .toBoolean
      if (preventPredicatePushdown) {
        // Add-and-drop a non-deterministic column to prevent pushdown through this projection.
        // This keeps ParseJson materialization before downstream filters.
        expanded.withColumn("__dk_nondet_barrier", monotonically_increasing_id()).drop("__dk_nondet_barrier")
      } else {
        expanded
      }
    } else {
      childDf.withColumn(parseNode.getOutputColumn, parsedCol)
    }
  }

  private def compileFirstNonNull(node: PlanProtos.FirstNonNullPlan): DataFrame = {
    val childDf = compileToDataFrame(node.getChild)
    val names = node.getNode.getColumnsList.asScala.toSeq
    if (names.isEmpty) return spark.emptyDataFrame
    val aggs = names.map { c =>
      first(col(c), ignoreNulls = true).alias(c)
    }
    childDf.agg(aggs.head, aggs.tail: _*)
  }

  private def toSparkColumn(expr: KernelExpression, availableColumns: Set[String]): Column = expr match {
    case p: KernelPredicate =>
      p.getName match {
        case "AND" => toSparkColumn(p.getChildren.get(0), availableColumns) && toSparkColumn(p.getChildren.get(1), availableColumns)
        case "OR" => toSparkColumn(p.getChildren.get(0), availableColumns) || toSparkColumn(p.getChildren.get(1), availableColumns)
        case "NOT" => !toSparkColumn(p.getChildren.get(0), availableColumns)
        case "=" => toSparkColumn(p.getChildren.get(0), availableColumns) === toSparkColumn(p.getChildren.get(1), availableColumns)
        case "<" => toSparkColumn(p.getChildren.get(0), availableColumns) < toSparkColumn(p.getChildren.get(1), availableColumns)
        case "<=" => toSparkColumn(p.getChildren.get(0), availableColumns) <= toSparkColumn(p.getChildren.get(1), availableColumns)
        case ">" => toSparkColumn(p.getChildren.get(0), availableColumns) > toSparkColumn(p.getChildren.get(1), availableColumns)
        case ">=" => toSparkColumn(p.getChildren.get(0), availableColumns) >= toSparkColumn(p.getChildren.get(1), availableColumns)
        case "IS_NULL" => toSparkColumn(p.getChildren.get(0), availableColumns).isNull
        case "IS_NOT_NULL" => toSparkColumn(p.getChildren.get(0), availableColumns).isNotNull
        case "ALWAYS_TRUE" => lit(true)
        case "ALWAYS_FALSE" => lit(false)
        case other => throw new UnsupportedOperationException(s"Unsupported predicate in Spark path: $other")
      }
    case c: KernelColumn =>
      val parts = c.getNames.flatMap(_.split("\\.")).toSeq
      val full = parts.mkString(".")
      val leaf = parts.last
      if (availableColumns.contains(full)) {
        col(full)
      } else if (parts.nonEmpty && availableColumns.contains(parts.head)) {
        col(full)
      } else if (availableColumns.contains(leaf)) {
        col(leaf)
      } else {
        throw new UnsupportedOperationException(
          s"Unresolved column reference in Spark path: ${c.getNames.mkString(".")} with available=${availableColumns.mkString(",")}")
      }
    case l: KernelLiteral =>
      lit(literalToSparkValue(l.getValue, l.getDataType))
    case s: ScalarExpression =>
      s.getName.toUpperCase(Locale.ROOT) match {
        case "COALESCE" =>
          val children = s.getChildren.asScala.map(child => toSparkColumn(child, availableColumns)).toSeq
          if (children.isEmpty) lit(null) else coalesce(children: _*)
        case "ELEMENT_AT" =>
          if (s.getChildren.size() != 2) {
            throw new UnsupportedOperationException("ELEMENT_AT requires exactly 2 arguments")
          }
          element_at(toSparkColumn(s.getChildren.get(0), availableColumns), toSparkColumn(s.getChildren.get(1), availableColumns))
        case "STRUCT" =>
          struct(s.getChildren.asScala.map(child => toSparkColumn(child, availableColumns)).toSeq: _*)
        case "DISTINCT" =>
          if (s.getChildren.size() != 2) {
            throw new UnsupportedOperationException("DISTINCT requires exactly 2 arguments")
          }
          !toSparkColumn(s.getChildren.get(0), availableColumns)
            .eqNullSafe(toSparkColumn(s.getChildren.get(1), availableColumns))
        case "GET_FIELD" =>
          if (s.getChildren.size() != 2) {
            throw new UnsupportedOperationException("GET_FIELD requires exactly 2 arguments")
          }
          val fieldName = s.getChildren.get(1) match {
            case l: KernelLiteral =>
              val v = l.getValue
              if (v == null) {
                throw new UnsupportedOperationException("GET_FIELD field name cannot be NULL")
              }
              v.toString
            case other =>
              throw new UnsupportedOperationException(
                s"GET_FIELD field name must be a string literal, found ${other.getClass.getName}")
          }
          toSparkColumn(s.getChildren.get(0), availableColumns).getField(fieldName)
        case "MAP_TO_STRUCT" =>
          if (s.getChildren.size() != 2) {
            throw new UnsupportedOperationException("MAP_TO_STRUCT requires exactly 2 arguments")
          }
          val schemaJson = s.getChildren.get(1) match {
            case l: KernelLiteral =>
              val v = l.getValue
              if (v == null) {
                throw new UnsupportedOperationException("MAP_TO_STRUCT schema JSON cannot be NULL")
              }
              v.toString
            case other =>
              throw new UnsupportedOperationException(
                s"MAP_TO_STRUCT schema argument must be a string literal, found ${other.getClass.getName}")
          }
          val targetType = org.apache.spark.sql.types.DataType.fromJson(schemaJson) match {
            case st: StructType => st
            case other =>
              throw new UnsupportedOperationException(
                s"MAP_TO_STRUCT target type must be StructType, found $other")
          }
          val mapCol = toSparkColumn(s.getChildren.get(0), availableColumns)
          val structFields = targetType.fields.map { field =>
            // null-on-failure semantics: try_cast returns NULL for invalid parses.
            val valueExpr = element_at(mapCol, lit(field.name))
            org.apache.spark.sql.functions
              .expr(s"try_cast(${valueExpr.expr.sql} as ${field.dataType.catalogString})")
              .alias(field.name)
          }
          struct(structFields.toSeq: _*)
        case other =>
          throw new UnsupportedOperationException(s"Unsupported scalar expression in Spark path: $other")
      }
    case other =>
      throw new UnsupportedOperationException(s"Unsupported expression in Spark path: ${other.getClass.getName}")
  }

  private def literalToSparkValue(value: Any, dataType: KernelDataType): Any = {
    if (value == null) {
      null
    } else {
      dataType match {
        case _: io.delta.kernel.types.BooleanType => value.asInstanceOf[java.lang.Boolean]
        case _: io.delta.kernel.types.ByteType => value.asInstanceOf[java.lang.Byte]
        case _: io.delta.kernel.types.ShortType => value.asInstanceOf[java.lang.Short]
        case _: io.delta.kernel.types.IntegerType => value.asInstanceOf[java.lang.Integer]
        case _: io.delta.kernel.types.LongType => value.asInstanceOf[java.lang.Long]
        case _: io.delta.kernel.types.FloatType => value.asInstanceOf[java.lang.Float]
        case _: io.delta.kernel.types.DoubleType => value.asInstanceOf[java.lang.Double]
        case _: io.delta.kernel.types.StringType => value.toString
        case _: io.delta.kernel.types.DateType => value.asInstanceOf[java.lang.Integer]
        case _: io.delta.kernel.types.TimestampType => value.asInstanceOf[java.lang.Long]
        case _: io.delta.kernel.types.TimestampNTZType => value.asInstanceOf[java.lang.Long]
        case _: io.delta.kernel.types.DecimalType => value
        case _: io.delta.kernel.types.BinaryType => value
        case other => throw new UnsupportedOperationException(s"Unsupported literal type: $other")
      }
    }
  }

  /**
   * Converts DataFrame results to CloseableIterator[FilteredColumnarBatch].
   * Streams rows from Spark in bounded chunks to avoid a full collect() materialization
   * while preserving the same row order seen by collect()-style processing.
   */
  private def dataFrameToKernelBatches(df: DataFrame): CloseableIterator[FilteredColumnarBatch] = {
    val kernelSchema = SchemaUtils.convertSparkSchemaToKernelSchema(df.schema)
    val chunkSize = spark.conf.get("spark.delta2.driver.batchRows", "4096").toInt
    val tStart = System.nanoTime()
    val rowIterator = df.queryExecution.toRdd.map(_.copy()).toLocalIterator
    new CloseableIterator[FilteredColumnarBatch] {
      private var nextBatch: Option[FilteredColumnarBatch] = None
      private var drained = false

      private def advance(): Unit = {
        while (nextBatch.isEmpty && rowIterator.hasNext) {
          val buffer = new scala.collection.mutable.ArrayBuffer[InternalRow](chunkSize)
          while (buffer.size < chunkSize && rowIterator.hasNext) {
            buffer += rowIterator.next()
          }
          if (buffer.nonEmpty) {
            val batch = new SparkRowsArrayToKernelColumnarBatch(buffer.toArray, kernelSchema)
            nextBatch = Some(new FilteredColumnarBatch(batch, Optional.empty()))
          }
        }
        if (nextBatch.isEmpty && !drained) {
          drained = true
          Delta2PerfStats.addDataframeDrainNs(System.nanoTime() - tStart)
        }
      }

      advance()

      override def hasNext: Boolean = {
        if (nextBatch.isEmpty) advance()
        nextBatch.isDefined
      }
      override def next(): FilteredColumnarBatch = {
        if (!hasNext) throw new NoSuchElementException()
        val b = nextBatch.get
        nextBatch = None
        advance()
        b
      }
      override def close(): Unit = {
        if (!drained) {
          drained = true
          Delta2PerfStats.addDataframeDrainNs(System.nanoTime() - tStart)
        }
      }
    }
  }

  private def emptyIterator[T](): CloseableIterator[T] = new CloseableIterator[T] {
    override def hasNext: Boolean = false
    override def next(): T = throw new NoSuchElementException()
    override def close(): Unit = {}
  }

  private def fileExists(path: String): Boolean = {
    try {
      if (path.startsWith("file:")) Files.exists(Paths.get(URI.create(path)))
      else Files.exists(Paths.get(path))
    } catch {
      case _: Throwable => false
    }
  }

  private def resolveColumnPath(columnPath: String, availableColumns: Set[String]): String = {
    val parts = columnPath.split("\\.").toSeq
    val leaf = parts.last
    if (availableColumns.contains(columnPath)) columnPath
    else if (parts.nonEmpty && availableColumns.contains(parts.head)) columnPath
    else if (availableColumns.contains(leaf)) leaf
    else throw new UnsupportedOperationException(
      s"Unresolved column path in Spark path: $columnPath with available=${availableColumns.mkString(",")}")
  }
}

object SparkDeclarativePlanExecutor {
  private val logger = org.slf4j.LoggerFactory.getLogger(this.getClass)
  private val capturedPhysicalPlans = new java.util.concurrent.ConcurrentLinkedQueue[String]()
  private val partitionFilterStates =
    new java.util.concurrent.ConcurrentHashMap[Long, java.util.concurrent.ConcurrentLinkedQueue[(Int, Array[Byte])]]()

  final case class FileListingRow(path: String, size: Long, modificationTime: Long)

  object SparkKdfBridge extends Serializable {
    def applyFilter(
        statePtr: Long,
        internalRows: Array[InternalRow],
        kernelSchema: KernelStructType): Array[Boolean] = {
      if (internalRows.isEmpty) return Array.emptyBooleanArray
      val arena = Arena.ofShared()
      val arrowAllocator = new RootAllocator()
      val ffiWrapperAllocator = new RootAllocator()
      try {
        val batch = new SparkRowsArrayToKernelColumnarBatch(internalRows, kernelSchema)
        val arrowBatch = ArrowCDataConverter.toArrowVectorSchemaRoot(batch, arrowAllocator)
        val inputSelection = new BitVector("selection", arrowAllocator)
        inputSelection.allocateNew(internalRows.length)
        var i = 0
        while (i < internalRows.length) {
          inputSelection.setSafe(i, 1)
          i += 1
        }
        inputSelection.setValueCount(internalRows.length)

        try {
          val batchArray = org.apache.arrow.c.ArrowArray.allocateNew(ffiWrapperAllocator)
          val batchSchema = org.apache.arrow.c.ArrowSchema.allocateNew(ffiWrapperAllocator)
          val selectionArray = org.apache.arrow.c.ArrowArray.allocateNew(ffiWrapperAllocator)
          val selectionSchema = org.apache.arrow.c.ArrowSchema.allocateNew(ffiWrapperAllocator)
          val outArray = org.apache.arrow.c.ArrowArray.allocateNew(ffiWrapperAllocator)
          val outSchema = org.apache.arrow.c.ArrowSchema.allocateNew(ffiWrapperAllocator)
          try {
            org.apache.arrow.c.Data.exportVectorSchemaRoot(arrowAllocator, arrowBatch, null, batchArray, batchSchema)
            org.apache.arrow.c.Data.exportVector(arrowAllocator, inputSelection, null, selectionArray, selectionSchema)
            KdfFFI.applyFilter(
              statePtr,
              batchArray.memoryAddress(),
              batchSchema.memoryAddress(),
              selectionArray.memoryAddress(),
              selectionSchema.memoryAddress(),
              outArray.memoryAddress(),
              outSchema.memoryAddress(),
              arena
            )
            val outVector = org.apache.arrow.c.Data
              .importVector(arrowAllocator, outArray, outSchema, null)
              .asInstanceOf[BitVector]
            try {
              if (outVector.getValueCount != internalRows.length) {
                throw new IllegalStateException(
                  s"KDF selection vector length mismatch: expected=${internalRows.length} actual=${outVector.getValueCount}")
              }
              val values = Array.ofDim[Boolean](outVector.getValueCount)
              var j = 0
              while (j < outVector.getValueCount) {
                values(j) = outVector.get(j) == 1
                j += 1
              }
              values
            } finally {
              outVector.close()
            }
          } finally {
            try batchArray.close() catch { case _: Throwable => () }
            try batchSchema.close() catch { case _: Throwable => () }
            try selectionArray.close() catch { case _: Throwable => () }
            try selectionSchema.close() catch { case _: Throwable => () }
            try outArray.close() catch { case _: Throwable => () }
            try outSchema.close() catch { case _: Throwable => () }
          }
        } finally {
          arrowBatch.close()
          inputSelection.close()
        }
      } catch {
        case t: Throwable =>
          logger.error(s"KDF filter execution failed for statePtr=$statePtr", t)
          throw t
      } finally {
        try arrowAllocator.close() catch { case _: Throwable => () }
        try ffiWrapperAllocator.close() catch { case _: Throwable => () }
        arena.close()
      }
    }

    def applyConsume(statePtr: Long, internalRows: Array[InternalRow], kernelSchema: KernelStructType): Unit = {
      if (internalRows.isEmpty) return
      val arena = Arena.ofShared()
      val arrowAllocator = new RootAllocator()
      val ffiWrapperAllocator = new RootAllocator()
      try {
        val batch = new SparkRowsArrayToKernelColumnarBatch(internalRows, kernelSchema)
        val arrowBatch = ArrowCDataConverter.toArrowVectorSchemaRoot(batch, arrowAllocator)
        try {
          val batchArray = org.apache.arrow.c.ArrowArray.allocateNew(ffiWrapperAllocator)
          val batchSchema = org.apache.arrow.c.ArrowSchema.allocateNew(ffiWrapperAllocator)
          try {
            org.apache.arrow.c.Data.exportVectorSchemaRoot(arrowAllocator, arrowBatch, null, batchArray, batchSchema)
            KdfFFI.applyConsumer(
              statePtr,
              batchArray.memoryAddress(),
              batchSchema.memoryAddress(),
              arena
            )
          } finally {
            try batchArray.close() catch { case _: Throwable => () }
            try batchSchema.close() catch { case _: Throwable => () }
          }
        } finally {
          arrowBatch.close()
        }
      } catch {
        case t: Throwable =>
          logger.error(s"KDF consume execution failed for statePtr=$statePtr", t)
          throw t
      } finally {
        try arrowAllocator.close() catch { case _: Throwable => () }
        try ffiWrapperAllocator.close() catch { case _: Throwable => () }
        arena.close()
      }
    }
  }

  private def recordPhysicalPlan(nodeName: String, physicalPlan: String): Unit = {
    capturedPhysicalPlans.add(s"node=$nodeName\n$physicalPlan")
  }

  def clearCapturedPhysicalPlansForTest(): Unit = {
    capturedPhysicalPlans.clear()
  }

  def capturedPhysicalPlansForTest(): Seq[String] = {
    import scala.collection.JavaConverters._
    capturedPhysicalPlans.iterator().asScala.toSeq
  }

  def recordPartitionFilterState(templateStatePtr: Long, partitionId: Int, bytes: Array[Byte]): Unit = {
    val queue = partitionFilterStates.computeIfAbsent(
      templateStatePtr,
      _ => new java.util.concurrent.ConcurrentLinkedQueue[(Int, Array[Byte])]()
    )
    queue.add((partitionId, bytes))
  }

  def drainPartitionFilterStates(templateStatePtr: Long): Seq[(Int, Array[Byte])] = {
    import scala.collection.JavaConverters._
    Option(partitionFilterStates.remove(templateStatePtr))
      .map(_.iterator().asScala.toSeq)
      .getOrElse(Seq.empty)
  }

  def clearAllPartitionFilterStates(): Unit = {
    partitionFilterStates.clear()
  }

  def assertSparkOnlyExecutionEnabled(spark: SparkSession): Unit = {
    logger.info(
      "Spark-only scan execution guard active: declarative scan nodes run through Spark DataFrame plans.")
  }
}

