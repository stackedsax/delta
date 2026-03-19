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

/**
 * Logical node for KDF filter execution.
 */
final case class KdfFilterLogical(child: LogicalPlan, statePtr: Long) extends UnaryNode {
  override def output: Seq[Attribute] = child.output
  // KDF filter semantics depend on full input rows (e.g. add + remove), not just projected outputs.
  override lazy val references: AttributeSet = child.outputSet
  override protected def withNewChildInternal(newChild: LogicalPlan): LogicalPlan =
    copy(child = newChild)
}

/**
 * Logical node for KDF consumer execution.
 */
final case class KdfConsumeLogical(child: LogicalPlan, statePtr: Long) extends UnaryNode {
  override def output: Seq[Attribute] = child.output
  // Consumer KDFs also require full child row content for state updates.
  override lazy val references: AttributeSet = child.outputSet
  override protected def withNewChildInternal(newChild: LogicalPlan): LogicalPlan =
    copy(child = newChild)
}

/**
 * Physical exec node for KDF filter.
 */
final case class KdfFilterExec(child: SparkPlan, statePtr: Long) extends UnaryExecNode {
  override def output: Seq[Attribute] = child.output
  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    copy(child = newChild)

  private lazy val sparkSchema: StructType =
    StructType(output.map(a => StructField(a.name, a.dataType, a.nullable, a.metadata)))
  private lazy val kernelSchema: KernelStructType =
    SchemaUtils.convertSparkSchemaToKernelSchema(sparkSchema)

  override protected def doExecute(): RDD[InternalRow] = {
    // NOTE: Distribution mode, filter kind, cloning, and serialization APIs have been removed
    // from KdfFFI. We now use single-partition execution for all KDF filters.
    // The upstream plan executor (withFilterKdfExecutionInvariants) ensures data is coalesced
    // to a single partition before reaching this node.
    child.execute().mapPartitions { rows =>
      val buffered = rows.map(_.copy()).toArray
      if (buffered.isEmpty) Iterator.empty
      else {
        Delta2PerfStats.recordKdfApplyBatchRows(0, buffered.length) // kdfKind unknown
        val tApplyStart = System.nanoTime()
        val selected = SparkDeclarativePlanExecutor.SparkKdfBridge.applyFilter(statePtr, buffered, kernelSchema)
        val applyNs = System.nanoTime() - tApplyStart
        Delta2PerfStats.addKdfApplyNs(applyNs)
        Delta2PerfStats.addKdfApplyByKindNs(0, applyNs) // kdfKind unknown
        buffered.indices.iterator.filter(i => selected(i)).map(i => buffered(i))
      }
    }
  }
}

/**
 * Physical exec node for KDF consumer.
 */
final case class KdfConsumeExec(child: SparkPlan, statePtr: Long) extends UnaryExecNode {
  override def output: Seq[Attribute] = child.output
  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    copy(child = newChild)

  private lazy val sparkSchema: StructType =
    StructType(output.map(a => StructField(a.name, a.dataType, a.nullable, a.metadata)))
  private lazy val kernelSchema: KernelStructType =
    SchemaUtils.convertSparkSchemaToKernelSchema(sparkSchema)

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

