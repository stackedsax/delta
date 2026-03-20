/*
 * Copyright (2021) The Delta Lake Project Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.delta

// scalastyle:off import.ordering.noEmptyLine
import java.text.SimpleDateFormat
import java.util.Date

import scala.collection.JavaConverters._

import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.apache.spark.sql.delta.sources.DeltaDataSource

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.{FunctionRegistryBase, NamedRelation, TableFunctionRegistry, UnresolvedLeafNode, UnresolvedRelation}
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, ExpressionInfo, Literal => CatalystLiteral, StringLiteral}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, UnaryNode}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{BooleanType, IntegerType, LongType, StringType, TimestampType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * Resolve Delta specific table-value functions.
 */
object DeltaTableValueFunctions {
  val CDC_NAME_BASED = "table_changes"
  val CDC_PATH_BASED = "table_changes_by_path"
  val READ_DATA = "read_data"
  val READ_METADATA = "read_metadata"
  val supportedFnNames = Seq(
    CDC_NAME_BASED,
    CDC_PATH_BASED,
    READ_DATA,
    READ_METADATA)

  // For use with SparkSessionExtensions
  type TableFunctionDescription =
    (FunctionIdentifier, ExpressionInfo, TableFunctionRegistry.TableFunctionBuilder)

  /**
   * For a supported Delta table value function name, get the TableFunctionDescription to be
   * injected in DeltaSparkSessionExtension
   */
  def getTableValueFunctionInjection(fnName: String): TableFunctionDescription = {
    val (info, builder) = fnName match {
      case CDC_NAME_BASED => FunctionRegistryBase.build[CDCNameBased](fnName, since = None)
      case CDC_PATH_BASED => FunctionRegistryBase.build[CDCPathBased](fnName, since = None)
      case READ_DATA => FunctionRegistryBase.build[ReadData](fnName, since = None)
      case READ_METADATA => FunctionRegistryBase.build[ReadMetadata](fnName, since = None)
      case _ => throw DeltaErrors.invalidTableValueFunction(fnName)
    }
    val ident = FunctionIdentifier(fnName)
    (ident, info, builder)
  }

  /** Helper to extract a string literal from an expression or throw an error. */
  private[delta] def getStringLiteral(e: Expression, whatFor: String): String = e match {
    case StringLiteral(value) => value
    case o =>
      throw DeltaErrors.unsupportedExpression(whatFor, o.dataType, Seq("StringType literal"))
  }

  /**
   * Gets the relation name for error messages from a LogicalRelation.
   */
  private[delta] def getRelationName(l: LogicalRelation): String =
    l.catalogTable.map(_.identifier.toString).getOrElse("relation")
}

///////////////////////////////////////////////////////////////////////////
//                     Logical plans for Delta TVFs                      //
///////////////////////////////////////////////////////////////////////////

/**
 * Represents an unresolved Delta Table Value Function
 */
trait DeltaTableValueFunction extends UnresolvedLeafNode {
  def fnName: String
  val functionArgs: Seq[Expression]
}

/**
 * Base trait for analyzing `table_changes` and `table_changes_for_path`. The resolution works as
 * follows:
 *  1. The TVF logical plan is resolved using the TableFunctionRegistry in the Analyzer. This uses
 *     reflection to create one of `CDCNameBased` or `CDCPathBased` by passing all the arguments.
 *  2. DeltaAnalysis turns the plans to a `TableChanges` node to resolve the DeltaTable. This can
 *     be resolved by the DeltaCatalog for tables or DeltaAnalysis for the path based use.
 *  3. TableChanges then turns into a LogicalRelation that returns the CDC relation.
 */
trait CDCStatementBase extends DeltaTableValueFunction {
  /** Get the table that the function is being called on as an unresolved relation */
  protected def getTable(spark: SparkSession, name: Expression): LogicalPlan

  if (functionArgs.size < 2) {
    throw new DeltaAnalysisException(
      errorClass = "INCORRECT_NUMBER_OF_ARGUMENTS",
      messageParameters = Array(
        "not enough args", // failure
        fnName,
        "2", // minArgs
        "3")) // maxArgs
  }
  if (functionArgs.size > 3) {
    throw new DeltaAnalysisException(
      errorClass = "INCORRECT_NUMBER_OF_ARGUMENTS",
      messageParameters = Array(
        "too many args", // failure
        fnName,
        "2", // minArgs
        "3")) // maxArgs
  }

  protected def getOptions: CaseInsensitiveStringMap = {
    def toDeltaOption(keyPrefix: String, value: Expression): (String, String) = {
      val evaluated = DeltaTableValueFunctionsShims.evaluateTimeOption(value)
      value.dataType match {
        // We dont need to explicitly handle ShortType as it is parsed as IntegerType.
        case _: IntegerType | LongType => (keyPrefix + "Version") -> evaluated
        case _: StringType => (keyPrefix + "Timestamp") -> evaluated
        case _: TimestampType => (keyPrefix + "Timestamp") -> {
          val fmt = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS")
          // when evaluated the time is represented with microseconds, which needs to be trimmed.
          fmt.format(new Date(evaluated.toLong / 1000))
        }
        case _ =>
          throw DeltaErrors.unsupportedExpression(s"${keyPrefix} option", value.dataType,
            Seq("IntegerType", "LongType", "StringType", "TimestampType"))
      }
    }

    val startingOption = toDeltaOption("starting", functionArgs(1))
    val endingOption = functionArgs.drop(2).headOption.map(toDeltaOption("ending", _))
    val options = Map(DeltaDataSource.CDC_ENABLED_KEY -> "true", startingOption) ++ endingOption
    new CaseInsensitiveStringMap(options.asJava)
  }

  protected def getStringLiteral(e: Expression, whatFor: String): String =
    DeltaTableValueFunctions.getStringLiteral(e, whatFor)

  def toTableChanges(spark: SparkSession): TableChanges =
    TableChanges(getTable(spark, functionArgs.head), fnName)
}

/**
 * Plan for the "table_changes" function
 */
case class CDCNameBased(override val functionArgs: Seq[Expression])
  extends CDCStatementBase {
  override def fnName: String = DeltaTableValueFunctions.CDC_NAME_BASED
  // Provide a constructor to get a better error message, when no expressions are provided
  def this() = this(Nil)

  override protected def getTable(spark: SparkSession, name: Expression): LogicalPlan = {
    val stringId = getStringLiteral(name, "table name")
    val identifier = spark.sessionState.sqlParser.parseMultipartIdentifier(stringId)
    UnresolvedRelation(identifier, getOptions, isStreaming = false)
  }
}

/**
 * Plan for the "table_changes_by_path" function
 */
case class CDCPathBased(override val functionArgs: Seq[Expression])
  extends CDCStatementBase {
  override def fnName: String = DeltaTableValueFunctions.CDC_PATH_BASED
  // Provide a constructor to get a better error message, when no expressions are provided
  def this() = this(Nil)

  override protected def getTable(spark: SparkSession, name: Expression): LogicalPlan = {
    UnresolvedPathBasedDeltaTableRelation(getStringLiteral(name, "table path"), getOptions)
  }
}

case class TableChanges(
    child: LogicalPlan,
    fnName: String,
    cdcAttr: Seq[Attribute] = CDCReader.cdcAttributes) extends UnaryNode {

  override lazy val resolved: Boolean = false
  override def withNewChildInternal(newChild: LogicalPlan): LogicalPlan =
    this.copy(child = newChild)

  override def output: Seq[Attribute] = Nil

  /** Converts the table changes plan to a query over a Delta table */
  def toReadQuery: LogicalPlan = child.transformUp {
    case DataSourceV2Relation(d: DeltaTableV2, _, _, _, options) =>
      // withOptions empties the catalog table stats
      d.withOptions(options.asScala.toMap).toLogicalRelation
    case r: NamedRelation =>
      throw DeltaErrors.notADeltaTableException(fnName, r.name)
    case l: LogicalRelation =>
      throw DeltaErrors.notADeltaTableException(
        fnName, DeltaTableValueFunctions.getRelationName(l))
  }
}

/**
 * Base trait for `read_data` and `read_metadata` table value functions.
 * Both accept `(table_or_path, version)` where version is optional.
 * `read_metadata` also accepts an optional third boolean argument `stats` to include/exclude the
 * stats column from the output relation.
 */
trait ReadStatementBase extends DeltaTableValueFunction {
  protected def isMetadataRead: Boolean

  if (functionArgs.isEmpty) {
    throw new DeltaAnalysisException(
      errorClass = "INCORRECT_NUMBER_OF_ARGUMENTS",
      messageParameters = Array(
        "not enough args",
        fnName,
        "1",
        "2"))
  }
  if (functionArgs.size > 3) {
    throw new DeltaAnalysisException(
      errorClass = "INCORRECT_NUMBER_OF_ARGUMENTS",
      messageParameters = Array(
        "too many args",
        fnName,
        "1",
        "3"))
  }

  protected def getStringLiteral(e: Expression, whatFor: String): String =
    DeltaTableValueFunctions.getStringLiteral(e, whatFor)

  protected def getVersionOption(expr: Expression): String = {
    val evaluated = DeltaTableValueFunctionsShims.evaluateTimeOption(expr)
    expr.dataType match {
      case _: IntegerType | LongType => evaluated
      case _ =>
        throw DeltaErrors.unsupportedExpression(
          "version option",
          expr.dataType,
          Seq("IntegerType", "LongType"))
    }
  }

  protected def tableOptions: Map[String, String] = {
    functionArgs.drop(1).headOption match {
      case Some(versionExpr) => Map("versionAsOf" -> getVersionOption(versionExpr))
      case None => Map.empty
    }
  }

  protected def includeStats: Boolean = {
    functionArgs.drop(2).headOption match {
      case None => true
      case Some(CatalystLiteral(v: java.lang.Boolean, _)) => v.booleanValue()
      case Some(CatalystLiteral(v: Boolean, _)) => v
      case Some(expr) if expr.dataType.isInstanceOf[BooleanType] =>
        DeltaTableValueFunctionsShims.evaluateTimeOption(expr).equalsIgnoreCase("true")
      case Some(other) =>
        throw DeltaErrors.unsupportedExpression(
          "stats option",
          other.dataType,
          Seq("BooleanType literal"))
    }
  }

  protected def unresolvedTable(spark: SparkSession, tableOrPathExpr: Expression): LogicalPlan = {
    val tableOrPath = getStringLiteral(tableOrPathExpr, "table name or table path")
    if (tableOrPath.contains("/") || tableOrPath.contains(":")) {
      UnresolvedPathBasedDeltaTableRelation(
        tableOrPath,
        new CaseInsensitiveStringMap(tableOptions.asJava))
    } else {
      val identifier = spark.sessionState.sqlParser.parseMultipartIdentifier(tableOrPath)
      UnresolvedRelation(
        identifier,
        new CaseInsensitiveStringMap(tableOptions.asJava),
        isStreaming = false)
    }
  }

  def toReadPlan(spark: SparkSession): LogicalPlan = {
    val unresolved = unresolvedTable(spark, functionArgs.head)
    if (isMetadataRead) {
      ReadMetadataRelation(unresolved, fnName, includeStats)
    } else {
      ReadDataRelation(unresolved, fnName)
    }
  }
}

case class ReadData(override val functionArgs: Seq[Expression]) extends ReadStatementBase {
  override def fnName: String = DeltaTableValueFunctions.READ_DATA
  override protected def isMetadataRead: Boolean = false
  def this() = this(Nil)
}

case class ReadMetadata(override val functionArgs: Seq[Expression]) extends ReadStatementBase {
  override def fnName: String = DeltaTableValueFunctions.READ_METADATA
  override protected def isMetadataRead: Boolean = true
  def this() = this(Nil)
}

case class ReadDataRelation(child: LogicalPlan, fnName: String) extends UnaryNode {
  override lazy val resolved: Boolean = false
  override def output: Seq[Attribute] = Nil
  override def withNewChildInternal(newChild: LogicalPlan): LogicalPlan = copy(child = newChild)

  def toReadQuery: LogicalPlan = child.transformUp {
    case DataSourceV2Relation(d: DeltaTableV2, _, _, _, options) =>
      d.withOptions(options.asScala.toMap).toLogicalRelation
    case r: NamedRelation =>
      throw DeltaErrors.notADeltaTableException(fnName, r.name)
    case l: LogicalRelation =>
      throw DeltaErrors.notADeltaTableException(
        fnName, DeltaTableValueFunctions.getRelationName(l))
  }
}

case class ReadMetadataRelation(
    child: LogicalPlan,
    fnName: String,
    includeStats: Boolean) extends UnaryNode {
  override lazy val resolved: Boolean = false
  override def output: Seq[Attribute] = Nil
  override def withNewChildInternal(newChild: LogicalPlan): LogicalPlan = copy(child = newChild)

  def toReadQuery: LogicalPlan = child.transformUp {
    case DataSourceV2Relation(d: DeltaTableV2, _, _, _, options) =>
      val table = d.withOptions(options.asScala.toMap)
      val allFiles = table.initialSnapshot.allFiles.toDF()
      if (includeStats) allFiles.logicalPlan else allFiles.drop("stats").logicalPlan
    case r: NamedRelation =>
      throw DeltaErrors.notADeltaTableException(fnName, r.name)
    case l: LogicalRelation =>
      throw DeltaErrors.notADeltaTableException(
        fnName, DeltaTableValueFunctions.getRelationName(l))
  }
}
