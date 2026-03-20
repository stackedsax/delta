package io.delta.read.exec

import io.delta.SchemaUtils
import io.delta.kernel.types.{StructType => KernelStructType}
import io.delta.read.{Delta2PerfStats, SparkDeclarativePlanExecutor}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeSet}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, UnaryNode}
import org.apache.spark.sql.execution.{SparkPlan, SparkStrategy, UnaryExecNode}
import org.apache.spark.sql.types.{StructField, StructType}

final case class KdfFilterLogical(child: LogicalPlan, statePtr: Long) extends UnaryNode {
  override def output: Seq[Attribute] = child.output
  override lazy val references: AttributeSet = child.outputSet
  override protected def withNewChildInternal(newChild: LogicalPlan): LogicalPlan =
    copy(child = newChild)
}

final case class KdfConsumeLogical(child: LogicalPlan, statePtr: Long) extends UnaryNode {
  override def output: Seq[Attribute] = child.output
  override lazy val references: AttributeSet = child.outputSet
  override protected def withNewChildInternal(newChild: LogicalPlan): LogicalPlan =
    copy(child = newChild)
}

final case class KdfFilterExec(child: SparkPlan, statePtr: Long) extends UnaryExecNode {
  override def output: Seq[Attribute] = child.output
  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan = copy(child = newChild)

  private lazy val sparkSchema = StructType(
    output.map(a => StructField(a.name, a.dataType, a.nullable, a.metadata)))
  private lazy val kernelSchema = SchemaUtils.convertSparkSchemaToKernelSchema(sparkSchema)

  override protected def doExecute(): RDD[InternalRow] = {
    child.execute().mapPartitions { rows =>
      val buffered = rows.map(_.copy()).toArray
      if (buffered.isEmpty) Iterator.empty
      else {
        Delta2PerfStats.recordKdfApplyBatchRows(0, buffered.length)
        val tApplyStart = System.nanoTime()
        val selected = SparkDeclarativePlanExecutor.SparkKdfBridge.applyFilter(
          statePtr, buffered, kernelSchema)
        val applyNs = System.nanoTime() - tApplyStart
        Delta2PerfStats.addKdfApplyNs(applyNs)
        Delta2PerfStats.addKdfApplyByKindNs(0, applyNs)
        buffered.indices.iterator.filter(selected).map(buffered)
      }
    }
  }
}

final case class KdfConsumeExec(child: SparkPlan, statePtr: Long) extends UnaryExecNode {
  override def output: Seq[Attribute] = child.output
  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan = copy(child = newChild)

  private lazy val sparkSchema = StructType(
    output.map(a => StructField(a.name, a.dataType, a.nullable, a.metadata)))
  private lazy val kernelSchema = SchemaUtils.convertSparkSchemaToKernelSchema(sparkSchema)

  override protected def doExecute(): RDD[InternalRow] = {
    child.execute().mapPartitions { rows =>
      val buffered = rows.map(_.copy()).toArray
      if (buffered.isEmpty) Iterator.empty
      else {
        SparkDeclarativePlanExecutor.SparkKdfBridge.applyConsume(statePtr, buffered, kernelSchema)
        buffered.iterator
      }
    }
  }
}

object KdfSparkStrategy extends SparkStrategy {
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case KdfFilterLogical(child, statePtr) =>
      KdfFilterExec(planLater(child), statePtr) :: Nil
    case KdfConsumeLogical(child, statePtr) =>
      KdfConsumeExec(planLater(child), statePtr) :: Nil
    case _ =>
      Nil
  }
}

object KdfSparkStrategyRegistry {
  def ensureRegistered(spark: org.apache.spark.sql.SparkSession): Unit = {
    val alreadyRegistered = spark.experimental.extraStrategies.exists(_.getClass == KdfSparkStrategy.getClass)
    if (!alreadyRegistered) {
      spark.experimental.extraStrategies = spark.experimental.extraStrategies :+ KdfSparkStrategy
    }
  }
}

