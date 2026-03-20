package io.delta.read

import io.delta.DeltaCatalog
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{LongType, StringType, StructField, StructType}
import org.scalatest.funsuite.AnyFunSuite
import java.io.File
import java.nio.file.Files

class SparkReadTableFunctionsSuite extends AnyFunSuite {

  private def withSparkSession[T](f: SparkSession => T): T = {
    val spark = SparkSession.builder()
      .master("local[4]")
      .appName("spark-read-tvfs")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config(SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key, classOf[DeltaCatalog].getName)
      .config("spark.sql.catalog.delta_catalog", "io.delta.DeltaCatalog")
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()
    try { spark.sparkContext.setLogLevel("WARN"); f(spark) }
    finally spark.stop()
  }

  private def fileUri(path: String): String = s"file://${new File(path).getAbsolutePath}"

  private def tmpDeltaTable(spark: SparkSession, data: Seq[(Long, String)] = Seq((1L, "a"))): String = {
    import spark.implicits._
    val tmp = Files.createTempDirectory("tvfs").toFile
    data.toDF("number", "letter").write.format("delta").save(tmp.getAbsolutePath)
    fileUri(tmp.getAbsolutePath)
  }

  private def basicAppendTableUri(): String = {
    val cwd = new File(System.getProperty("user.dir"))
    val root = if (new File(cwd, "oxidizedKernel").exists()) cwd else cwd.getParentFile
    fileUri(new File(root,
      "oxidizedKernel/delta-kernel-df-executor/acceptance/tests/dat/out/reader_tests/generated/basic_append/delta"
    ).getAbsolutePath)
  }

  test("TVF argument validation errors") {
    withSparkSession { spark =>
      val uri = tmpDeltaTable(spark)
      def assertArgError(sql: String): Unit = {
        val ex = intercept[AnalysisException](spark.sql(sql).collect())
        assert(ex.getMessage.matches("(?i).*(INCORRECT_NUMBER|Invalid number|not enough|too many|unsupported).*"),
          s"Unexpected: ${ex.getMessage}")
      }
      assertArgError("SELECT * FROM read_metadata()")
      assertArgError("SELECT * FROM read_data()")
      assertArgError(s"SELECT * FROM read_metadata('$uri', 0, true, 'extra')")
      assertArgError(s"SELECT * FROM read_data('$uri', 'not_a_version')")
    }
  }

  test("TVF on non-Delta path throws error") {
    withSparkSession { spark =>
      import spark.implicits._
      val tmp = Files.createTempDirectory("tvfs-parquet").toFile
      val subDir = new File(tmp, "data")
      Seq((1L, "a")).toDF("n", "l").write.format("parquet").save(subDir.getAbsolutePath)
      val uri = fileUri(subDir.getAbsolutePath)
      def assertDeltaError(sql: String): Unit = {
        val ex = intercept[AnalysisException](spark.sql(sql).collect())
        assert(ex.getMessage.matches("(?i).*(Delta|_delta_log).*"), s"Unexpected: ${ex.getMessage}")
      }
      assertDeltaError(s"SELECT * FROM read_metadata('$uri', 0, true)")
      assertDeltaError(s"SELECT * FROM read_data('$uri', 0)")
    }
  }

  test("TVF on empty Delta table returns empty") {
    withSparkSession { spark =>
      val tmp = Files.createTempDirectory("tvfs-empty").toFile
      val uri = fileUri(tmp.getAbsolutePath)
      spark.createDataFrame(spark.sparkContext.emptyRDD[org.apache.spark.sql.Row],
        StructType(Seq(StructField("n", LongType), StructField("l", StringType)))
      ).write.format("delta").save(tmp.getAbsolutePath)
      assert(spark.sql(s"SELECT * FROM read_metadata('$uri', 0, true)").count() == 0)
      assert(spark.sql(s"SELECT * FROM read_data('$uri', 0)").count() == 0)
    }
  }

  test("read_metadata and read_data basic functionality") {
    withSparkSession { spark =>
      import spark.implicits._
      val tmp = Files.createTempDirectory("tvfs").toFile
      val uri = fileUri(tmp.getAbsolutePath)
      Seq((1L, "a"), (2L, "b"), (3L, "c"), (4L, "d")).toDF("number", "letter")
        .repartition(4).write.format("delta").save(tmp.getAbsolutePath)

      assert(spark.sql(s"SELECT * FROM read_metadata('$uri', 0, true)").count() > 0)
      assert(!spark.sql(s"SELECT * FROM read_metadata('$uri', 0, false)").columns.contains("stats"))
      assert(spark.sql(s"SELECT * FROM read_data('$uri', 0) WHERE number >= 2").count() == 3)
    }
  }

  test("read_data multi-partition correctness") {
    withSparkSession { spark =>
      import spark.implicits._
      val tmp = Files.createTempDirectory("tvfs-part").toFile
      val uri = fileUri(tmp.getAbsolutePath)
      spark.range(0, 200).selectExpr("id as number", "'v' as letter", "id % 5 as p")
        .repartition(16).write.format("delta").partitionBy("p").save(tmp.getAbsolutePath)
      val expected = spark.read.format("delta").load(tmp.getAbsolutePath).count()
      assert(spark.sql(s"SELECT * FROM read_data('$uri', 0)").count() == expected)
    }
  }

  test("basic_append fixture") {
    withSparkSession { spark =>
      val uri = basicAppendTableUri()
      assert(spark.sql(s"SELECT * FROM read_metadata('$uri', 1, true)").count() > 0)
      assert(spark.sql(s"SELECT * FROM read_data('$uri', 1) WHERE number >= 2").count() == 4)
    }
  }
}
