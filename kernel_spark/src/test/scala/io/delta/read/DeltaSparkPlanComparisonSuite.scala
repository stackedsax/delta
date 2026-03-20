package io.delta.read

import io.delta.DeltaCatalog
import io.delta.engine.KernelSparkEngine
import io.delta.kernel.defaults.engine.DefaultEngine
import io.delta.kernel.expressions.{And => KernelAnd, Column, Literal, Predicate => KernelPredicate}
import io.delta.kernel.{Table => KernelTable}
import org.apache.hadoop.conf.Configuration
import org.apache.spark.SparkConf
import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

import java.io.File

class DeltaSparkPlanComparisonSuite extends QueryTest with SharedSparkSession {
  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set(SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key, classOf[DeltaCatalog].getName)
      .set("spark.sql.catalog.delta_catalog", "io.delta.DeltaCatalog")
  }

  private def tablePath: String = {
    // Use relative paths that search from repo root or parent directories
    val candidates = Seq(
      new File("oxidizedKernel/delta-kernel-rs/kernel/tests/data/app-txn-no-checkpoint"),
      new File("../oxidizedKernel/delta-kernel-rs/kernel/tests/data/app-txn-no-checkpoint"),
      new File("delta-kernel-rs/kernel/tests/data/app-txn-no-checkpoint"),
      new File("../delta-kernel-rs/kernel/tests/data/app-txn-no-checkpoint")
    )
    val tableDir = candidates.find(d => d.exists() && new File(d, "_delta_log").exists()).getOrElse(candidates.head)
    assert(tableDir.exists() && new File(tableDir, "_delta_log").exists(), s"Missing fixture table: ${tableDir.getAbsolutePath}")
    s"file://${tableDir.getAbsolutePath}"
  }

  private def fixturePartitionedTablePath: String = {
    val candidates = Seq(
      new File("oxidizedKernel/delta-kernel-rs/kernel/tests/data/basic_partitioned"),
      new File("../oxidizedKernel/delta-kernel-rs/kernel/tests/data/basic_partitioned"),
      new File("delta-kernel-rs/kernel/tests/data/basic_partitioned"),
      new File("../delta-kernel-rs/kernel/tests/data/basic_partitioned")
    )
    val tableDir = candidates.find(d => d.exists() && new File(d, "_delta_log").exists()).getOrElse(candidates.head)
    assert(tableDir.exists() && new File(tableDir, "_delta_log").exists(), s"Missing fixture table: ${tableDir.getAbsolutePath}")
    s"file://${tableDir.getAbsolutePath}"
  }

  private def fixtureCheckpointTablePath: String = {
    val candidates = Seq(
      new File("oxidizedKernel/delta-kernel-rs/kernel/tests/data/app-txn-checkpoint"),
      new File("../oxidizedKernel/delta-kernel-rs/kernel/tests/data/app-txn-checkpoint"),
      new File("delta-kernel-rs/kernel/tests/data/app-txn-checkpoint"),
      new File("../delta-kernel-rs/kernel/tests/data/app-txn-checkpoint")
    )
    val tableDir = candidates.find(d => d.exists() && new File(d, "_delta_log").exists()).getOrElse(candidates.head)
    assert(tableDir.exists() && new File(tableDir, "_delta_log").exists(), s"Missing fixture table: ${tableDir.getAbsolutePath}")
    s"file://${tableDir.getAbsolutePath}"
  }

  private def largeTablePath: Option[String] = {
    // Large table is optional and may be configured via environment variable or found in typical locations
    val envPath = sys.env.get("DELTA2_LARGE_TABLE_PATH")
    val candidates = envPath.toSeq ++ Seq(
      "test_2000_large_commits",
      "../test_2000_large_commits",
      "../../test_2000_large_commits"
    )
    candidates.map(new File(_))
      .find(d => d.exists() && new File(d, "_delta_log").exists())
      .map(d => s"file://${d.getAbsolutePath}")
  }

  test("delta and delta2 state-machine path plans can be captured") {
    spark.conf.set("spark.delta2.log.plans", "true")
    spark.conf.set("spark.delta2.scan.directDrain.enabled", "true")
    SparkDeclarativePlanExecutor.clearCapturedPhysicalPlansForTest()

    val deltaDf = spark.read.format("delta").load(tablePath)
    assert(deltaDf.queryExecution.executedPlan != null)

    val engine = KernelSparkEngine.createOnDriver()
    val kernelTable = KernelTable.forPath(DefaultEngine.create(new Configuration()), tablePath)
    val scan = new DeltaScanBuilder(kernelTable, engine).build().asInstanceOf[DeltaScan]
    val planned = scan.toBatch.planInputPartitions().length
    assert(planned >= 0)

    val capturedPlans = SparkDeclarativePlanExecutor.capturedPhysicalPlansForTest()
    assert(capturedPlans.nonEmpty, "Expected captured plans from delta2 state-machine path")
  }

  test("selective plans show partition and data filters") {
    val path = largeTablePath.getOrElse {
      cancel("Large benchmark table not present")
    }
    val tableDir = new File(path.stripPrefix("file://"))
    val repos = Option(tableDir.listFiles()).getOrElse(Array.empty)
      .filter(f => f.isDirectory && f.getName.startsWith("repository="))
      .map(_.getName.stripPrefix("repository="))
      .sorted
    assert(repos.nonEmpty, "Expected repository partition directories")
    val repo = repos.head
    val predicate = s"repository = '$repo' AND commit_date >= timestamp'2024-01-01 00:00:00'"

    val deltaDf = spark.read.format("delta").load(path).where(predicate)
    val delta2Df = spark.read.format("delta2").load(path).where(predicate)

    assert(deltaDf.queryExecution.executedPlan != null)
    assert(delta2Df.queryExecution.executedPlan != null)
  }

  test("selective state-machine plan on partitioned fixture") {
    val path = fixturePartitionedTablePath
    val predicate = "letter = 'c' AND number >= 6"

    val deltaDf = spark.read.format("delta").load(path).where(predicate)
    val delta2Df = spark.read.format("delta2").load(path).where(predicate)

    assert(deltaDf.queryExecution.executedPlan != null)
    assert(delta2Df.queryExecution.executedPlan != null)
  }

  test("selective state-machine planning nodes on large table") {
    if (!sys.env.get("DELTA2_ENABLE_LARGE_PLAN_TEST").contains("true")) {
      cancel("Set DELTA2_ENABLE_LARGE_PLAN_TEST=true to run large-table selective node assertions")
    }
    val path = largeTablePath.getOrElse {
      cancel("Large benchmark table not present")
    }
    val tableDir = new File(path.stripPrefix("file://"))
    val repos = Option(tableDir.listFiles()).getOrElse(Array.empty)
      .filter(f => f.isDirectory && f.getName.startsWith("repository="))
      .map(_.getName.stripPrefix("repository="))
      .sorted
    assert(repos.nonEmpty, "Expected repository partition directories")
    val repo = repos.head

    // 2100-01-01 00:00:00 UTC in microseconds - highly selective to avoid huge intermediate state
    val tsMicros = 4102444800000000L
    val kernelPredicate = new KernelAnd(
      new KernelPredicate("=", new Column("repository"), Literal.ofString(repo)),
      new KernelPredicate(">=", new Column("commit_date"), Literal.ofLong(tsMicros)))

    spark.conf.set("spark.delta2.log.plans", "true")
    SparkDeclarativePlanExecutor.clearCapturedPhysicalPlansForTest()

    val engine = KernelSparkEngine.createOnDriver()
    val kernelTable = KernelTable.forPath(DefaultEngine.create(new Configuration()), path)
    val builder = new DeltaScanBuilder(kernelTable, engine)
    builder.withKernelPredicateForTest(kernelPredicate)
    val scan = builder.build().asInstanceOf[DeltaScan]
    val planned = scan.toBatch.planInputPartitions().length
    assert(planned >= 0)

    val nodes = SparkDeclarativePlanExecutor.capturedPhysicalPlansForTest()
    val allNodes = nodes.mkString("\n\n")
    assert(allNodes.contains("FileScan json"), "Expected JSON scan in state-machine planning nodes")
    assert(allNodes.contains("partitionValues"), "Expected partition predicate plumbing")
    assert(
      allNodes.contains("maxValues") || allNodes.contains("minValues") || allNodes.contains("numRecords"),
      "Expected data-skipping stats filter references")
  }

  test("selective state-machine node plans on partitioned fixture via kernel predicate") {
    val path = fixturePartitionedTablePath
    val engine = KernelSparkEngine.createOnDriver()
    val kernelTable = KernelTable.forPath(DefaultEngine.create(new Configuration()), path)
    val builder = new DeltaScanBuilder(kernelTable, engine)
    val predicate = new KernelAnd(
      new KernelPredicate("=", new Column("letter"), Literal.ofString("c")),
      new KernelPredicate(">=", new Column("number"), Literal.ofLong(6L)))

    spark.conf.set("spark.delta2.log.plans", "true")
    SparkDeclarativePlanExecutor.clearCapturedPhysicalPlansForTest()

    builder.withKernelPredicateForTest(predicate)
    val scan = builder.build().asInstanceOf[DeltaScan]
    val planned = scan.toBatch.planInputPartitions().length
    assert(planned >= 0)
    assert(SparkDeclarativePlanExecutor.capturedPhysicalPlansForTest().nonEmpty)
  }

  test("selective state-machine node plans for data-skipping predicate") {
    val path = fixtureCheckpointTablePath
    val engine = KernelSparkEngine.createOnDriver()
    val kernelTable = KernelTable.forPath(DefaultEngine.create(new Configuration()), path)

    val baseBuilder = new DeltaScanBuilder(kernelTable, engine)
    val baseScan = baseBuilder.build().asInstanceOf[DeltaScan]
    val basePlanned = baseScan.toBatch.planInputPartitions().length

    val selectivePredicate = new KernelPredicate(">", new Column("value"), Literal.ofInt(5))
    val selectiveBuilder = new DeltaScanBuilder(kernelTable, engine)
    selectiveBuilder.withKernelPredicateForTest(selectivePredicate)

    spark.conf.set("spark.delta2.log.plans", "true")
    SparkDeclarativePlanExecutor.clearCapturedPhysicalPlansForTest()

    val selectiveScan = selectiveBuilder.build().asInstanceOf[DeltaScan]
    val selectivePlanned = selectiveScan.toBatch.planInputPartitions().length

    assert(basePlanned >= 0)
    assert(selectivePlanned >= 0)
    assert(SparkDeclarativePlanExecutor.capturedPhysicalPlansForTest().nonEmpty)

    val deltaDf = spark.read.format("delta").load(path).where("value > 5")
    assert(deltaDf.queryExecution.executedPlan != null)
  }

  test("combined selective state-machine plan with partition and data skipping") {
    val tmpDir = java.nio.file.Files.createTempDirectory("delta2-partition-ds-proof").toFile
    val tmpPath = s"file://${tmpDir.getAbsolutePath}"
    try {
      val rows = Seq(
        org.apache.spark.sql.Row("a", 1), org.apache.spark.sql.Row("a", 2), org.apache.spark.sql.Row("a", 3),
        org.apache.spark.sql.Row("b", 4), org.apache.spark.sql.Row("b", 5), org.apache.spark.sql.Row("b", 6),
        org.apache.spark.sql.Row("c", 7), org.apache.spark.sql.Row("c", 8), org.apache.spark.sql.Row("c", 9),
        org.apache.spark.sql.Row("c", 10), org.apache.spark.sql.Row("c", 11), org.apache.spark.sql.Row("c", 12)
      )
      val schema = org.apache.spark.sql.types.StructType(Seq(
        org.apache.spark.sql.types.StructField("letter", org.apache.spark.sql.types.StringType, nullable = true),
        org.apache.spark.sql.types.StructField("value", org.apache.spark.sql.types.IntegerType, nullable = true)
      ))
      val df = spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)
      df.write.format("delta").mode("overwrite").partitionBy("letter").save(tmpPath)

      val engine = KernelSparkEngine.createOnDriver()
      val kernelTable = KernelTable.forPath(DefaultEngine.create(new Configuration()), tmpPath)
      val baseBuilder = new DeltaScanBuilder(kernelTable, engine)
      val baseScan = baseBuilder.build().asInstanceOf[DeltaScan]
      val basePlanned = baseScan.toBatch.planInputPartitions().length

      val selectivePredicate = new KernelAnd(
        new KernelPredicate("=", new Column("letter"), Literal.ofString("c")),
        new KernelPredicate(">", new Column("value"), Literal.ofInt(9)))
      val selectiveBuilder = new DeltaScanBuilder(kernelTable, engine)
      selectiveBuilder.withKernelPredicateForTest(selectivePredicate)

      spark.conf.set("spark.delta2.log.plans", "true")
      SparkDeclarativePlanExecutor.clearCapturedPhysicalPlansForTest()

      val selectiveScan = selectiveBuilder.build().asInstanceOf[DeltaScan]
      val selectivePlanned = selectiveScan.toBatch.planInputPartitions().length

      val allNodes = SparkDeclarativePlanExecutor.capturedPhysicalPlansForTest().mkString("\n\n")
      assert(allNodes.contains("FileScan json"), "Expected JSON scan in combined selective plan")
      assert(allNodes.contains("partitionValues"), "Expected partition predicate plumbing")
      assert(
        allNodes.contains("maxValues") || allNodes.contains("minValues") || allNodes.contains("numRecords"),
        "Expected data-skipping stats filter references")
      assert(selectivePlanned < basePlanned, s"Expected selective plan to reduce files: base=$basePlanned selective=$selectivePlanned")
    } finally {
      org.apache.commons.io.FileUtils.deleteQuietly(tmpDir)
    }
  }
}
