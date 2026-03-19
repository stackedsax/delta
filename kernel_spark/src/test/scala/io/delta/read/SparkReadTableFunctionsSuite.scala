package io.delta.read

import io.delta.DeltaCatalog
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.internal.SQLConf
import org.scalatest.funsuite.AnyFunSuite

import java.io.File
import java.nio.file.Files

class SparkReadTableFunctionsSuite extends AnyFunSuite {

  private def withSparkSession[T](f: SparkSession => T): T = {
    val spark = SparkSession.builder()
      .master("local[4]")
      .appName("spark-read-table-functions-suite")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config(SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key, classOf[DeltaCatalog].getName)
      .config("spark.sql.catalog.delta_catalog", "io.delta.DeltaCatalog")
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.default.parallelism", "8")
      .getOrCreate()
    try {
      spark.sparkContext.setLogLevel("WARN")
      f(spark)
    } finally {
      spark.stop()
    }
  }

  private def fileUri(path: String): String = s"file://${new File(path).getAbsolutePath}"

  private def basicAppendTableUri(): String = {
    val cwd = new File(System.getProperty("user.dir"))
    val repoRoot = if (new File(cwd, "oxidizedKernel").exists()) cwd else cwd.getParentFile
    val tablePath = new File(
      repoRoot,
      "oxidizedKernel/delta-kernel-df-executor/acceptance/tests/dat/out/reader_tests/generated/basic_append/delta")
    fileUri(tablePath.getAbsolutePath)
  }

  private def printAfterOptimizerPlans(label: String, df: org.apache.spark.sql.DataFrame): Unit = {
    val qe = df.queryExecution
    // Spark "after optimizer" equivalents:
    // - optimized logical plan: Catalyst output after logical optimization
    // - executed physical plan: physical plan after planner/optimizer (and AQE wrapper if enabled)
    println(s"[spark-snippet] OPTIMIZED LOGICAL PLAN: $label")
    println(qe.optimizedPlan.numberedTreeString)
    println(s"[spark-snippet] PHYSICAL PLAN (after optimizer): $label")
    println(qe.executedPlan.numberedTreeString)
  }

  test("Spark SQL snippets for read_metadata/read_data") {
    withSparkSession { spark =>
      val tmp = Files.createTempDirectory("spark-read-tvfs").toFile
      val tablePath = tmp.getAbsolutePath
      val tableUri = fileUri(tablePath)

      import spark.implicits._
      Seq((1L, "a"), (2L, "b"), (3L, "c"), (4L, "d"))
        .toDF("number", "letter")
        .repartition(4)
        .write
        .format("delta")
        .save(tablePath)

      val metadataDf = spark.sql(
        s"""
           |SELECT path, size, stats, partitionValues
           |FROM read_metadata('$tableUri', 0, true)
           |ORDER BY path
           |LIMIT 3
           |""".stripMargin)
      val metadataNoStatsDf =
        spark.sql(s"SELECT path, size FROM read_metadata('$tableUri', 0, false) ORDER BY path LIMIT 3")
      val dataDf =
        spark.sql(s"SELECT letter, number FROM read_data('$tableUri', 0) WHERE number >= 2 ORDER BY number")

      println(
        "\n[spark-snippet] SQL: SELECT path, size, stats, partitionValues FROM read_metadata('<table>', 0, true) ORDER BY path LIMIT 3")
      metadataDf.show(3, truncate = false)
      println(
        "\n[spark-snippet] SQL: SELECT path, size FROM read_metadata('<table>', 0, false) ORDER BY path LIMIT 3")
      metadataNoStatsDf.show(3, truncate = false)
      println("\n[spark-snippet] SQL: SELECT letter, number FROM read_data('<table>', 0) WHERE number >= 2 ORDER BY number")
      dataDf.show(truncate = false)

      assert(metadataDf.count() > 0, "read_metadata should return rows")
      assert(!metadataNoStatsDf.columns.contains("stats"), "stats should be omitted when stats=false")
      assert(dataDf.count() == 3, "read_data filtered rows should match expected count")
    }
  }

  test("Spark read_data works with multiple workers in data phase") {
    withSparkSession { spark =>
      val tmp = Files.createTempDirectory("spark-read-tvfs-workers").toFile
      val tablePath = tmp.getAbsolutePath
      val tableUri = fileUri(tablePath)

      import spark.implicits._
      spark.range(0, 200)
        .selectExpr("id as number", "concat('v', cast(id as string)) as letter", "id % 5 as p")
        .repartition(16)
        .write
        .format("delta")
        .partitionBy("p")
        .save(tablePath)

      val expected = spark.read.format("delta").load(tablePath).count()
      val actual = spark.sql(s"SELECT * FROM read_data('$tableUri', 0)").count()
      assert(expected == actual, s"read_data should return all rows under multi-worker execution: expected=$expected actual=$actual")
    }
  }

  test("Spark apples-to-apples on basic_append fixture with explain plans") {
    withSparkSession { spark =>
      val tableUri = basicAppendTableUri()

      val metadataSql =
        s"SELECT path, size, stats, partitionValues FROM read_metadata('$tableUri', 1, true) ORDER BY path LIMIT 3"
      val dataSql =
        s"SELECT letter, number FROM read_data('$tableUri', 1) WHERE number >= 2 ORDER BY number"

      val metadataDf = spark.sql(metadataSql)
      val dataDf = spark.sql(dataSql)

      println(s"\n[spark-apples] SQL: $metadataSql")
      metadataDf.show(3, truncate = false)
      printAfterOptimizerPlans("metadata", metadataDf)
      println("[spark-apples] EXPLAIN EXTENDED metadata")
      metadataDf.explain("extended")

      println(s"\n[spark-apples] SQL: $dataSql")
      dataDf.show(truncate = false)
      printAfterOptimizerPlans("data", dataDf)
      println("[spark-apples] EXPLAIN EXTENDED data")
      dataDf.explain("extended")

      assert(dataDf.count() == 4, "basic_append version 1 has rows with number >= 2 equal to 4")
    }
  }
}
