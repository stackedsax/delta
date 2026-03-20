package io.delta

import io.delta.sql.DeltaSparkSessionExtension
import org.apache.spark.SparkConf
import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.test.SharedSparkSession

import java.util.UUID

class DMLSuite extends QueryTest with SharedSparkSession {

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set(
        StaticSQLConf.SPARK_SESSION_EXTENSIONS.key,
        classOf[DeltaSparkSessionExtension].getName)
      .set(SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key, classOf[DeltaCatalog].getName)
      .set("spark.sql.catalog.my_delta_catalog", "io.delta.DeltaCatalog")
      // Disable test file name prefixes to avoid file-not-found issues with deletion vectors.
      .set("spark.databricks.delta.testOnly.dataFileNamePrefix", "")
      .set("spark.databricks.delta.testOnly.dvFileNamePrefix", "")
  }

  private def withUniqueTableIdAndItsPath(test: (String, String) => Unit): Unit = {
    val tableName = s"table_${UUID.randomUUID().toString.substring(0, 8)}"
    val tid = s"my_delta_catalog.$tableName"
    val path = s"/tmp/spark_warehouse/$tableName"
    test(tid, path)
  }

  test("read a delta table with rust dsv2") {
    val id = "my_delta_catalog.benchmark_table_oxidized_java"
    val readDataDSv2 = spark.read.format("delta2").table(id)
    assert(readDataDSv2.count() >= 0)
  }

  test("delete with deletion vectors") {
    withUniqueTableIdAndItsPath { (tid, path) =>
      spark
        .range(10)
        .withColumn("part1", col("id") % 5)
        .withColumn("col1", col("id").cast("long"))
        .withColumn("col2", concat(lit("value_"), col("id").cast("string")))
        .withColumn("col3", col("id") % 2 === 0)
        .drop("id")
        .write
        .format("delta")
        .mode("overwrite")
        .partitionBy("part1")
        .option("delta.enableDeletionVectors", "true")
        .save(path)

      val initialCount = spark.table(tid).count()
      assert(initialCount == 10)

      spark.sql(s"DELETE FROM $tid WHERE col1 < 3")

      val afterDeleteCount = spark.table(tid).count()
      assert(afterDeleteCount == 7)
    }
  }
}
