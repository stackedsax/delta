package org.apache.spark.sql

import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan

/**
 * Bridge helpers for APIs scoped to spark.sql package visibility.
 */
object DeltaDatasetBridge {
  def ofRows(spark: SparkSession, plan: LogicalPlan): DataFrame = Dataset.ofRows(spark, plan)

  def logicalPlan(df: DataFrame): LogicalPlan = df.logicalPlan
}

