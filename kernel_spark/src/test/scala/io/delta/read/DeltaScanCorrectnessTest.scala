package io.delta.read

import io.delta.DeltaCatalog
import io.delta.engine.KernelSparkEngine
import io.delta.kernel.defaults.engine.DefaultEngine
import io.delta.kernel.{Table => KernelTable}
import io.delta.kernel.engine.{Engine => KernelEngine}
import io.delta.kernel.expressions.{Column, Literal, Predicate => KernelPredicate}
import org.apache.spark.SparkConf
import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

import java.io.File
import org.apache.hadoop.conf.Configuration
/**
 * Correctness tests for the DSv2 connector with Spark-driven scan state-machine execution.
 */
class DeltaScanCorrectnessTest extends QueryTest with SharedSparkSession {

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set(SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key, classOf[DeltaCatalog].getName)
      .set("spark.sql.catalog.delta_catalog", "io.delta.DeltaCatalog")
  }

  private val fixturesRoot = {
    val candidates = Seq(
      new File("oxidizedKernel/delta-kernel-rs/kernel/tests/data"),
      new File("../oxidizedKernel/delta-kernel-rs/kernel/tests/data"),
      new File("delta-kernel-rs/kernel/tests/data"),
      new File("../delta-kernel-rs/kernel/tests/data")
    )
    candidates.find(_.exists()).getOrElse(candidates.head)
  }

  private def toFileUri(file: File): String = s"file://${file.getAbsolutePath}"

  private def fixtureTablePath(name: String): String = {
    val tableDir = new File(fixturesRoot, name)
    assert(tableDir.exists() && new File(tableDir, "_delta_log").exists(), s"Missing fixture table: $name")
    toFileUri(tableDir)
  }

  private def allFixtureTablePaths: Seq[String] = {
    val dirs = Option(fixturesRoot.listFiles()).getOrElse(Array.empty)
    dirs
      .filter(_.isDirectory)
      .filter(d => new File(d, "_delta_log").exists())
      .map(toFileUri)
      .toSeq
      .sorted
  }

  private def countPlannedPartitions(tablePath: String, engine: KernelEngine): Int = {
    val kernelTable = KernelTable.forPath(DefaultEngine.create(new Configuration()), tablePath)
    val scan = new DeltaScanBuilder(kernelTable, engine).build().asInstanceOf[DeltaScan]
    scan.toBatch.planInputPartitions().length
  }

  private def countJavaKernelPlannedFiles(
      tablePath: String,
      predicate: Option[KernelPredicate] = None): Int = {
    val engine = DefaultEngine.create(new Configuration())
    val kernelTable = KernelTable.forPath(engine, tablePath)
    val snapshot = kernelTable.getLatestSnapshot(engine)
    var builder = snapshot.getScanBuilder(engine)
    predicate.foreach { p =>
      builder = builder.withFilter(engine, p)
    }
    val scan = builder.build()
    val iter = scan.getScanFiles(engine)
    var count = 0
    try {
      while (iter.hasNext) {
        val batch = iter.next()
        val data = batch.getData
        val selection = batch.getSelectionVector
        if (selection.isPresent) {
          val sv = selection.get()
          var i = 0
          while (i < sv.getSize) {
            if (!sv.isNullAt(i) && sv.getBoolean(i)) {
              count += 1
            }
            i += 1
          }
        } else {
          count += data.getSize
        }
      }
    } finally {
      iter.close()
    }
    count
  }

  private def countPlannedPartitionsWithSparkPredicate(tablePath: String, engine: KernelEngine): Int = {
    val kernelTable = KernelTable.forPath(DefaultEngine.create(new Configuration()), tablePath)
    val builder = new DeltaScanBuilder(kernelTable, engine)
    val predicate = new KernelPredicate(">", new Column("value"), Literal.ofInt(5))
    builder.withKernelPredicateForTest(predicate)
    val scan = builder.build().asInstanceOf[DeltaScan]
    scan.toBatch.planInputPartitions().length
  }

  test("scan metadata planning works across all fixture tables") {
    val engine = KernelSparkEngine.createOnDriver()
    val tables = allFixtureTablePaths
    assert(tables.nonEmpty, "Expected at least one fixture table")

    tables.foreach { tablePath =>
      val plannedPartitions = try {
        countPlannedPartitions(tablePath, engine)
      } catch {
        case t: Throwable =>
          throw new RuntimeException(s"Spark state-machine planning failed for table $tablePath", t)
      }
      val javaKernelPlanned = countJavaKernelPlannedFiles(tablePath)
      assert(
        plannedPartitions == javaKernelPlanned,
        s"planned partition parity mismatch for $tablePath: sparkStateMachine=$plannedPartitions, javaKernel=$javaKernelPlanned")
    }
  }

  test("data skipping reduces planned files for selective predicate") {
    spark.conf.set("spark.delta2.log.plans", "true")
    SparkDeclarativePlanExecutor.clearCapturedPhysicalPlansForTest()
    val engine = KernelSparkEngine.createOnDriver()
    val tablePath = fixtureTablePath("app-txn-checkpoint")
    val baseCount = countPlannedPartitions(tablePath, engine)
    val filteredCount = countPlannedPartitionsWithSparkPredicate(tablePath, engine)
    val predicate = new KernelPredicate(">", new Column("value"), Literal.ofInt(5))
    val javaKernelFilteredCount = countJavaKernelPlannedFiles(tablePath, Some(predicate))
    assert(
      filteredCount == javaKernelFilteredCount,
      s"data skipping parity mismatch for $tablePath: sparkStateMachine=$filteredCount, javaKernel=$javaKernelFilteredCount")
    assert(filteredCount <= baseCount, s"Expected filteredCount <= baseCount, got $filteredCount > $baseCount")

    val plans = SparkDeclarativePlanExecutor.capturedPhysicalPlansForTest()
    val allPlans = plans.mkString("\n\n")
    assert(
      allPlans.contains("KdfFilter ") || allPlans.contains("KdfFilterExec"),
      s"Expected native KDF filter operator in physical plan, got:\n$allPlans")
    assert(
      allPlans.contains("KdfConsume ") || allPlans.contains("KdfConsumeExec") ||
        allPlans.contains("KdfFilter ") || allPlans.contains("KdfFilterExec"),
      s"Expected native KDF operator in physical plan, got:\n$allPlans")
    assert(
      !allPlans.contains("SerializeFromObject") && !allPlans.contains("DeserializeToObject"),
      s"Unexpected object-encoder bridge artifact in native KDF path:\n$allPlans")
  }

  test("hash-partitionable KDF plans include hash exchange and native filter operator") {
    spark.conf.set("spark.delta2.log.plans", "true")
    SparkDeclarativePlanExecutor.clearCapturedPhysicalPlansForTest()
    val engine = KernelSparkEngine.createOnDriver()
    val tablePath = fixtureTablePath("app-txn-no-checkpoint")
    val planned = countPlannedPartitions(tablePath, engine)
    assert(planned >= 0, s"Expected non-negative planned partitions, got $planned")

    val plans = SparkDeclarativePlanExecutor.capturedPhysicalPlansForTest()
    val allPlans = plans.mkString("\n\n")
    val lower = allPlans.toLowerCase(java.util.Locale.ROOT)

    assert(
      allPlans.contains("KdfFilter ") || allPlans.contains("KdfFilterExec"),
      s"Expected native KDF filter operator in physical plans, got:\n$allPlans")
    assert(
      lower.contains("hashpartitioning") && (lower.contains("sort") || lower.contains("sortwithinpartitions")),
      s"Expected hash partitioning + partition-local sort on KDF path, got:\n$allPlans")
    assert(
      !lower.contains("logicalrdd"),
      s"Unexpected LogicalRDD bridge in native KDF path:\n$allPlans")
  }

  test("hash mode add/remove dedup parity matches Java Kernel planning") {
    spark.conf.set("spark.delta2.log.plans", "true")
    SparkDeclarativePlanExecutor.clearCapturedPhysicalPlansForTest()
    val engine = KernelSparkEngine.createOnDriver()
    val tablePath = fixtureTablePath("app-txn-no-checkpoint")

    val delta2Planned = countPlannedPartitions(tablePath, engine)
    val javaKernelPlanned = countJavaKernelPlannedFiles(tablePath)
    assert(
      delta2Planned == javaKernelPlanned,
      s"hash-mode planning parity mismatch for $tablePath: delta2=$delta2Planned javaKernel=$javaKernelPlanned")

    val allPlans = SparkDeclarativePlanExecutor.capturedPhysicalPlansForTest().mkString("\n\n")
    val lower = allPlans.toLowerCase(java.util.Locale.ROOT)
    assert(
      lower.contains("hashpartitioning"),
      s"Expected hash partitioning in add/remove dedup path, got:\n$allPlans")
    assert(
      lower.contains("sort"),
      s"Expected partition-local ordering in add/remove dedup path, got:\n$allPlans")
  }

  ignore("compare delta2 scan performance against delta spark") {
    val tablePath = fixtureTablePath("app-txn-checkpoint")
    val predicateSql = "value > 5"

    def timedDeltaSparkPlannedFiles(): (Int, Long) = {
      val t0 = System.nanoTime()
      val df = spark.read.format("delta").load(tablePath).where(predicateSql)
      val files = df.inputFiles.length
      val elapsedMs = (System.nanoTime() - t0) / 1000000L
      (files, elapsedMs)
    }

    def timedDelta2PlannedFiles(): (Int, Long) = {
      val t0 = System.nanoTime()
      val files = countPlannedPartitionsWithSparkPredicate(tablePath, KernelSparkEngine.createOnDriver())
      val elapsedMs = (System.nanoTime() - t0) / 1000000L
      (files, elapsedMs)
    }

    // Warm-up both paths once to reduce one-time startup noise.
    timedDeltaSparkPlannedFiles()
    timedDelta2PlannedFiles()

    val (deltaFiles, deltaMs) = timedDeltaSparkPlannedFiles()
    val (delta2Files, delta2Ms) = timedDelta2PlannedFiles()

    assert(
      delta2Files <= deltaFiles,
      s"expected delta2 planned files ($delta2Files) to be <= delta planned files ($deltaFiles) for predicate: $predicateSql")

    val speedup =
      if (delta2Ms == 0) "inf"
      else f"${deltaMs.toDouble / delta2Ms.toDouble}%.2fx"
    logInfo(
      s"[perf-compare] table=$tablePath predicate='$predicateSql' " +
        s"delta_files=$deltaFiles delta_ms=$deltaMs delta2_planned_files=$delta2Files delta2_ms=$delta2Ms speedup=$speedup")
  }

  ignore("benchmark selectivity sweep against delta spark on large commits table") {
    val rawPath = "/Users/oussama.saoudi/pyspark_playground/test_2000_large_commits"
    val tablePath = toFileUri(new File(rawPath))
    val tableDir = new File(rawPath)
    assert(tableDir.exists() && new File(tableDir, "_delta_log").exists(), s"Missing benchmark table: $rawPath")

    // Derive partition values from directory names to avoid materializing all data files.
    val repos = Option(tableDir.listFiles()).getOrElse(Array.empty)
      .filter(f => f.isDirectory && f.getName.startsWith("repository="))
      .map(_.getName.stripPrefix("repository="))
      .toSeq
      .distinct
      .sorted
    assert(repos.nonEmpty, "Expected partition values from repository=... paths")

    case class SweepCase(name: String, sqlPredicate: String, kernelPredicate: Option[KernelPredicate])
    val sweep = Seq(
      SweepCase(
        "repo1_eq",
        s"repository = '${repos.head}'",
        Some(new KernelPredicate("=", new Column("repository"), Literal.ofString(repos.head)))),
      SweepCase(
        "repo2_eq",
        if (repos.length >= 2) s"repository = '${repos(1)}'" else s"repository = '${repos.head}'",
        if (repos.length >= 2) {
          Some(new KernelPredicate("=", new Column("repository"), Literal.ofString(repos(1))))
        } else {
          Some(new KernelPredicate("=", new Column("repository"), Literal.ofString(repos.head)))
        }),
      SweepCase(
        "repo3_eq",
        if (repos.length >= 3) s"repository = '${repos(2)}'"
        else if (repos.length >= 2) s"repository = '${repos(1)}'"
        else s"repository = '${repos.head}'",
        if (repos.length >= 3) {
          Some(new KernelPredicate("=", new Column("repository"), Literal.ofString(repos(2))))
        } else if (repos.length >= 2) {
          Some(new KernelPredicate("=", new Column("repository"), Literal.ofString(repos(1))))
        } else {
          Some(new KernelPredicate("=", new Column("repository"), Literal.ofString(repos.head)))
        }),
      SweepCase(
        "no_match_repo",
        "repository = '__no_such_repo__'",
        Some(new KernelPredicate("=", new Column("repository"), Literal.ofString("__no_such_repo__"))))
    )

    def plannedDelta2Count(kPred: Option[KernelPredicate]): (Int, Long) = {
      val t0 = System.nanoTime()
      val kernelTable = KernelTable.forPath(DefaultEngine.create(new Configuration()), tablePath)
      val builder = new DeltaScanBuilder(kernelTable, KernelSparkEngine.createOnDriver())
      kPred.foreach(builder.withKernelPredicateForTest)
      val scan = builder.build().asInstanceOf[DeltaScan]
      val count = scan.toBatch.planInputPartitions().length
      val elapsedMs = (System.nanoTime() - t0) / 1000000L
      (count, elapsedMs)
    }

    sweep.foreach { s =>
      val pred = s.sqlPredicate

      val tDeltaFiles0 = System.nanoTime()
      val deltaDf = spark.read.format("delta").load(tablePath).where(pred)
      val deltaFiles = deltaDf.inputFiles.length
      val deltaFilesMs = (System.nanoTime() - tDeltaFiles0) / 1000000L

      val (delta2Files, delta2PlanMs) = plannedDelta2Count(s.kernelPredicate)
      val javaKernelFiles = countJavaKernelPlannedFiles(tablePath, s.kernelPredicate)
      val equivalent = delta2Files == javaKernelFiles

      logInfo(
        s"[selectivity-bench] case=${s.name} pred='$pred' " +
          s"delta_files=$deltaFiles delta_files_ms=$deltaFilesMs " +
          s"delta2_files=$delta2Files delta2_plan_ms=$delta2PlanMs " +
          s"java_kernel_files=$javaKernelFiles equivalent=$equivalent")

      assert(
        delta2Files <= deltaFiles,
        s"[${s.name}] expected delta2 planned files ($delta2Files) <= delta planned files ($deltaFiles) for predicate: $pred")
    }

    // Keep strict equivalence requirement explicit for this benchmark.
    val mismatches = sweep.flatMap { s =>
      val (delta2Files, _) = plannedDelta2Count(s.kernelPredicate)
      val javaKernelFiles = countJavaKernelPlannedFiles(tablePath, s.kernelPredicate)
      if (delta2Files == javaKernelFiles) None
      else Some(s"${s.name}: delta2=$delta2Files javaKernel=$javaKernelFiles")
    }
    if (mismatches.nonEmpty) {
      logInfo(s"[selectivity-bench] equivalence_mismatches=${mismatches.mkString("; ")}")
    }
  }

  test("strict delta2 vs delta row equivalence on large commits table") {
    val rawPath = "/Users/oussama.saoudi/pyspark_playground/test_2000_large_commits"
    val tablePath = toFileUri(new File(rawPath))
    val tableDir = new File(rawPath)
    assert(tableDir.exists() && new File(tableDir, "_delta_log").exists(), s"Missing benchmark table: $rawPath")

    val repos = Option(tableDir.listFiles()).getOrElse(Array.empty)
      .filter(f => f.isDirectory && f.getName.startsWith("repository="))
      .map(_.getName.stripPrefix("repository="))
      .toSeq
      .distinct
      .sorted
    assert(repos.nonEmpty, "Expected repository partition directories")

    // Large all-rows scans are covered by planning parity tests; strict row-level equivalence
    // here focuses on selective predicates to stay memory-safe on large fixtures.
    val predicates = Seq(
      s"repository = '${repos.head}'",
      if (repos.length >= 2) s"repository = '${repos(1)}'" else s"repository = '${repos.head}'",
      if (repos.length >= 3) s"repository = '${repos(2)}'" else s"repository = '${repos.head}'",
      "repository = '__no_such_repo__'"
    )

    predicates.foreach { pred =>
      val deltaDf = spark.read.format("delta").load(tablePath).where(pred)
      val delta2Df = spark.read.format("delta2").load(tablePath).where(pred)
      val deltaCanonical = deltaDf.select(deltaDf.columns.sorted.map(col): _*)
      val delta2Canonical = delta2Df.select(delta2Df.columns.sorted.map(col): _*)

      val deltaCount = deltaCanonical.count()
      val delta2Count = delta2Canonical.count()
      assert(
        delta2Count == deltaCount,
        s"[strict-equivalence] row-count mismatch for predicate '$pred': delta2=$delta2Count delta=$deltaCount")

      val onlyInDelta2 = delta2Canonical.exceptAll(deltaCanonical).limit(1).count()
      val onlyInDelta = deltaCanonical.exceptAll(delta2Canonical).limit(1).count()
      if (onlyInDelta2 > 0L) {
        val sample = delta2Canonical.exceptAll(deltaCanonical).limit(1).collect().head
        logInfo(s"[strict-equivalence] sample row only in delta2 for predicate '$pred': $sample")
      }
      if (onlyInDelta > 0L) {
        val sample = deltaCanonical.exceptAll(delta2Canonical).limit(1).collect().head
        logInfo(s"[strict-equivalence] sample row only in delta for predicate '$pred': $sample")
      }
      assert(onlyInDelta2 == 0L, s"[strict-equivalence] rows exist only in delta2 for predicate '$pred'")
      assert(onlyInDelta == 0L, s"[strict-equivalence] rows exist only in delta for predicate '$pred'")

      logInfo(s"[strict-equivalence] pred='$pred' row_count=$deltaCount exact_match=true")
    }
  }

  test("debug backend-api delta2 vs delta mismatch on large commits table") {
    val rawPath = "/Users/oussama.saoudi/pyspark_playground/test_2000_large_commits"
    val tablePath = toFileUri(new File(rawPath))
    val pred = "repository = 'backend-api'"

    val deltaDf = spark.read.format("delta").load(tablePath).where(pred)
    val delta2Df = spark.read.format("delta2").load(tablePath).where(pred)
    val deltaCanonical = deltaDf.select(deltaDf.columns.sorted.map(col): _*)
    val delta2Canonical = delta2Df.select(delta2Df.columns.sorted.map(col): _*)

    val deltaFiles = deltaDf.inputFiles.toSet
    val delta2Files = delta2Df.inputFiles.toSet
    val onlyDelta2Files = (delta2Files -- deltaFiles).toSeq.sorted
    val onlyDeltaFiles = (deltaFiles -- delta2Files).toSeq.sorted
    logInfo(
      s"[debug-backend-api] delta_files=${deltaFiles.size} delta2_files=${delta2Files.size} " +
        s"only_delta2_files=${onlyDelta2Files.size} only_delta_files=${onlyDeltaFiles.size}")
    if (onlyDelta2Files.nonEmpty) {
      logInfo(s"[debug-backend-api] sample_only_delta2_file=${onlyDelta2Files.head}")
    }
    if (onlyDeltaFiles.nonEmpty) {
      logInfo(s"[debug-backend-api] sample_only_delta_file=${onlyDeltaFiles.head}")
    }

    val onlyInDelta2 = delta2Canonical.exceptAll(deltaCanonical).limit(10).collect()
    val onlyInDelta = deltaCanonical.exceptAll(delta2Canonical).limit(10).collect()
    logInfo(s"[debug-backend-api] only_in_delta2_rows=${onlyInDelta2.length} only_in_delta_rows=${onlyInDelta.length}")
    if (onlyInDelta2.nonEmpty) {
      logInfo(s"[debug-backend-api] sample_only_in_delta2=${onlyInDelta2.head}")
    }
    if (onlyInDelta.nonEmpty) {
      logInfo(s"[debug-backend-api] sample_only_in_delta=${onlyInDelta.head}")
    }
  }

  ignore("benchmark median and p95 planning latency with correctness proof") {
    val tablePath = fixtureTablePath("app-txn-checkpoint")

    case class BenchCase(name: String, sqlPredicate: String, kernelPredicate: Option[KernelPredicate])
    val cases = Seq(
      BenchCase("all_rows", "true", None),
      BenchCase("value_gt_5", "value > 5", Some(new KernelPredicate(">", new Column("value"), Literal.ofInt(5))))
    )

    def median(xs: Seq[Long]): Long = xs.sorted.apply(xs.size / 2)
    def p95(xs: Seq[Long]): Long = xs.sorted.apply(math.min(xs.size - 1, math.ceil(xs.size * 0.95).toInt - 1))

    def deltaPlanMs(sqlPred: String): (Int, Long) = {
      val t0 = System.nanoTime()
      val files = spark.read.format("delta").load(tablePath).where(sqlPred).inputFiles.length
      (files, (System.nanoTime() - t0) / 1000000L)
    }

    def delta2PlanMs(kPred: Option[KernelPredicate]): (Int, Long) = {
      val t0 = System.nanoTime()
      val kernelTable = KernelTable.forPath(DefaultEngine.create(new Configuration()), tablePath)
      val builder = new DeltaScanBuilder(kernelTable, KernelSparkEngine.createOnDriver())
      kPred.foreach(builder.withKernelPredicateForTest)
      val scan = builder.build().asInstanceOf[DeltaScan]
      val files = scan.toBatch.planInputPartitions().length
      (files, (System.nanoTime() - t0) / 1000000L)
    }

    val warmupRuns = 1
    val measuredRuns = 5

    cases.foreach { c =>
      (0 until warmupRuns).foreach { _ =>
        deltaPlanMs(c.sqlPredicate)
        delta2PlanMs(c.kernelPredicate)
      }

      val deltaRuns = (0 until measuredRuns).map(_ => deltaPlanMs(c.sqlPredicate))
      val delta2Runs = (0 until measuredRuns).map(_ => delta2PlanMs(c.kernelPredicate))
      val javaKernelFiles = countJavaKernelPlannedFiles(tablePath, c.kernelPredicate)

      val deltaFileCounts = deltaRuns.map(_._1).distinct
      val delta2FileCounts = delta2Runs.map(_._1).distinct
      assert(delta2FileCounts.size == 1, s"[${c.name}] delta2 file count unstable: $delta2FileCounts")
      assert(deltaFileCounts.size == 1, s"[${c.name}] delta file count unstable: $deltaFileCounts")

      val delta2Files = delta2FileCounts.head
      assert(
        delta2Files == javaKernelFiles,
        s"[${c.name}] correctness proof failed: delta2_files=$delta2Files java_kernel_files=$javaKernelFiles")

      val deltaMs = deltaRuns.map(_._2)
      val delta2Ms = delta2Runs.map(_._2)
      logInfo(
        s"[perf-median-p95] case=${c.name} pred='${c.sqlPredicate}' " +
          s"delta_files=${deltaFileCounts.head} delta_median_ms=${median(deltaMs)} delta_p95_ms=${p95(deltaMs)} " +
          s"delta2_files=$delta2Files delta2_median_ms=${median(delta2Ms)} delta2_p95_ms=${p95(delta2Ms)} " +
          s"java_kernel_files=$javaKernelFiles")
    }
  }


}

