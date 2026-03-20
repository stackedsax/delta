package io.delta

import org.apache.spark.SparkConf
import org.apache.spark.sql.internal.SQLConf

import java.util.UUID
import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.functions._
import org.apache.spark.sql.test.SharedSparkSession

class SparkSuite extends QueryTest with SharedSparkSession {

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set(SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key, classOf[DeltaCatalog].getName)
      .set("spark.sql.catalog.my_delta_catalog", "io.delta.DeltaCatalog")
  }

  private def withUniqueTableId(test: String => Unit): Unit = {
    val tid = s"my_delta_catalog.table_${UUID.randomUUID().toString.substring(0, 8)}"
    test(tid)
  }

  private def createSimpleTable(tid: String): Unit = {
    spark.range(50).writeTo(tid).using("delta2").create()
  }

  private def createPartitionedTable(tid: String): Unit = {
    spark
      .range(50)
      .withColumn("part1", col("id") % 5)
      .withColumn("col1", col("id").cast("long"))
      .withColumn("col2", concat(lit("value_"), col("id").cast("string")))
      .withColumn("col3", col("id") % 2 === 0)
      .drop("id")
      .writeTo(tid)
      .using("delta2")
      .partitionedBy(col("part1"))
      .create()
  }

  def testHelper(testName: String)(testCode: => Unit): Unit = {
    Seq(true, false).foreach { supportColumnarReads =>
      test(s"$testName - supportColumnarReads=$supportColumnarReads") {
        spark.conf.set("io.delta.kernel.spark.supportColumnarReads", supportColumnarReads.toString)
        try {
          testCode
        } finally {
          // Reset the configuration after the test
          spark.conf.unset("io.delta.kernel.spark.supportColumnarReads")
        }
      }
    }
  }

  testHelper("create, write to, and read simple table") {
    withUniqueTableId { tid =>
      createSimpleTable(tid)
      assert(spark.table(tid).count() == 50)
    }
  }

  testHelper("create, write to, and read partitioned table") {
    withUniqueTableId { tid =>
      createPartitionedTable(tid)
      assert(spark.table(tid).count() == 50)
    }
  }

  testHelper("filter by data column on partitioned table") {
    withUniqueTableId { tid =>
      createPartitionedTable(tid)
      assert(spark.table(tid).where("col1 >= 30").count() == 20)
    }
  }

  testHelper("filter by partition column on partitioned table") {
    withUniqueTableId { tid =>
      createPartitionedTable(tid)
      assert(spark.table(tid).where("part1 = 0").count() == 10)
    }
  }

  testHelper("filter by partition and data columns on partitioned table") {
    withUniqueTableId { tid =>
      createPartitionedTable(tid)
      assert(spark.table(tid).where("part1 = 0 and col1 >= 30").count() == 4)
    }
  }

  test("DML operations: DELETE, UPDATE, MERGE") {
    withUniqueTableId { tid =>
      createPartitionedTable(tid)
      assert(spark.table(tid).count() == 50)

      // DELETE
      spark.sql(s"DELETE FROM $tid WHERE col1 < 5")
      assert(spark.table(tid).count() == 45)

      // UPDATE
      spark.sql(s"UPDATE $tid SET col1 = 7 where col1 = 6")
      assert(spark.table(tid).where("col1 = 6").count() == 0)
      assert(spark.table(tid).where("col1 = 7").count() == 2)

      // MERGE
      val sourceDf = spark
        .range(42, 60)
        .withColumn("part1", col("id") % 5)
        .withColumn("col1", col("id"))
        .withColumn("col2", concat(lit("new_value_"), col("id").cast("string")))
        .withColumn("col3", col("id") % 2 === 0)
        .drop("id")

      sourceDf.createOrReplaceTempView("sourceTable")

      spark.sql(
        s"""
           |MERGE INTO $tid AS target
           |USING sourceTable AS source
           |ON target.part1 = source.part1 AND target.col1 = source.col1
           |WHEN MATCHED THEN
           |  UPDATE SET target.col2 = source.col2, target.col3 = source.col3
           |WHEN NOT MATCHED THEN
           |  INSERT (part1, col1, col2, col3) VALUES (source.part1, source.col1, source.col2, source.col3)
           |""".stripMargin
      )

      assert(spark.table(tid).count() == 55)
    }
  }
}