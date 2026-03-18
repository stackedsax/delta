package io.delta.read

import io.delta.DeltaCatalog
import io.delta.engine.KernelSparkEngine
import io.delta.kernel.defaults.engine.DefaultEngine
import io.delta.kernel.expressions.{Column, Literal, Predicate => KernelPredicate}
import io.delta.kernel.{Table => KernelTable}
import org.apache.hadoop.conf.Configuration
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, count, lit, max, min, struct, sum, xxhash64}
import org.apache.spark.sql.internal.SQLConf
import org.scalatest.funsuite.AnyFunSuite

import java.io.File
import java.nio.file.Paths
import java.time.Duration
import jdk.jfr.Recording
import scala.util.Try

class Delta2PerformanceBenchmarkSuite extends AnyFunSuite {

  private case class PredicateCase(
      name: String,
      sqlPredicate: String,
      kernelPredicate: Option[KernelPredicate])

  test("benchmark delta vs delta2 planning by worker count") {
    val rawPath = conf("delta2.bench.tablePath", "DELTA2_BENCH_TABLE_PATH")
      .getOrElse("/Users/oussama.saoudi/pyspark_playground/test_2000_large_commits")
    val tablePath = s"file://${new File(rawPath).getAbsolutePath}"
    val tableDir = new File(rawPath)
    assert(tableDir.exists() && new File(tableDir, "_delta_log").exists(), s"Missing benchmark table: $rawPath")

    val repos = Option(tableDir.listFiles()).getOrElse(Array.empty)
      .filter(f => f.isDirectory && f.getName.startsWith("repository="))
      .map(_.getName.stripPrefix("repository="))
      .toSeq
      .distinct
      .sorted
    val predicates =
      if (repos.nonEmpty) {
        Seq(
          PredicateCase(
            "repo1_eq",
            s"repository = '${repos.head}'",
            Some(new KernelPredicate("=", new Column("repository"), Literal.ofString(repos.head)))),
          PredicateCase(
            "repo2_eq",
            if (repos.length >= 2) s"repository = '${repos(1)}'" else s"repository = '${repos.head}'",
            if (repos.length >= 2) Some(new KernelPredicate("=", new Column("repository"), Literal.ofString(repos(1))))
            else Some(new KernelPredicate("=", new Column("repository"), Literal.ofString(repos.head)))),
          PredicateCase(
            "repo3_eq",
            if (repos.length >= 3) s"repository = '${repos(2)}'" else s"repository = '${repos.head}'",
            if (repos.length >= 3) Some(new KernelPredicate("=", new Column("repository"), Literal.ofString(repos(2))))
            else Some(new KernelPredicate("=", new Column("repository"), Literal.ofString(repos.head)))),
          PredicateCase(
            "no_match_repo",
            "repository = '__no_such_repo__'",
            Some(new KernelPredicate("=", new Column("repository"), Literal.ofString("__no_such_repo__"))))
        )
      } else {
        Seq(PredicateCase("all_rows", "true", None))
      }

    val workers = parseWorkers(conf("delta2.bench.workers", "DELTA2_BENCH_WORKERS")).getOrElse(Seq(1, 2, 4, 8))
    val warmupRuns = conf("delta2.bench.warmup", "DELTA2_BENCH_WARMUP").flatMap(v => Try(v.toInt).toOption).getOrElse(1)
    val measureRuns = conf("delta2.bench.runs", "DELTA2_BENCH_RUNS").flatMap(v => Try(v.toInt).toOption).getOrElse(3)
    val printPlans = conf("delta2.bench.printPlans", "DELTA2_BENCH_PRINT_PLANS").forall(_.toBoolean)
    val planDumpWorker = conf("delta2.bench.planWorker", "DELTA2_BENCH_PLAN_WORKER").flatMap(v => Try(v.toInt).toOption).getOrElse(workers.head)
    val verifyRows = conf("delta2.bench.verifyRows", "DELTA2_BENCH_VERIFY_ROWS").exists(_.toBoolean)
    var jfrCaptured = false

    workers.foreach { workerCount =>
      val spark = SparkSession.builder()
        .master(s"local[$workerCount]")
        .appName(s"delta2-perf-$workerCount")
        .config(SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key, classOf[DeltaCatalog].getName)
        .config("spark.sql.catalog.delta_catalog", "io.delta.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", math.max(workerCount, 1).toString)
        .config("spark.default.parallelism", math.max(workerCount, 1).toString)
        .config("spark.delta2.log.plans", "false")
        .getOrCreate()
      try {
        val engine = KernelSparkEngine.createOnDriver()
        predicates.foreach { p =>
          (0 until warmupRuns).foreach { _ =>
            runDeltaPlan(spark, tablePath, p.sqlPredicate)
            runDelta2Plan(tablePath, p.kernelPredicate, engine)
          }

          val needDataframeCheck = verifyRows || (printPlans && workerCount == planDumpWorker)
          if (needDataframeCheck) {
            val deltaDfForCheck = spark.read.format("delta").load(tablePath).where(p.sqlPredicate)
            val delta2DfForCheck = spark.read.format("delta2").load(tablePath).where(p.sqlPredicate)
            if (verifyRows) {
              val deltaFingerprint = fingerprint(deltaDfForCheck)
              val delta2Fingerprint = fingerprint(delta2DfForCheck)
              assert(
                delta2Fingerprint == deltaFingerprint,
                s"delta2 result mismatch for case=${p.name}: delta2=$delta2Fingerprint delta=$deltaFingerprint")
              println(s"[equivalence] workers=$workerCount case=${p.name} delta=$deltaFingerprint delta2=$delta2Fingerprint")
            } else {
              println(s"[equivalence] workers=$workerCount case=${p.name} skipped_row_fingerprint=true")
            }
            if (printPlans && workerCount == planDumpWorker) {
              println(s"[spark-plan][delta] workers=$workerCount case=${p.name}\n${renderSparkPlans(deltaDfForCheck)}")
              println(s"[spark-plan][delta2] workers=$workerCount case=${p.name}\n${renderSparkPlans(delta2DfForCheck)}")
            }
          } else {
            println(s"[equivalence] workers=$workerCount case=${p.name} skipped_row_fingerprint=true")
          }

          val runs = (0 until measureRuns).map { runIdx =>
            val (deltaInputFiles, deltaMs) = runDeltaPlan(spark, tablePath, p.sqlPredicate)
            Delta2PerfStats.reset()
            val javaKernelFiles = runJavaKernelPlan(tablePath, p.kernelPredicate)

            val (delta2PlannedFiles, delta2Ms) =
              if (!jfrCaptured && workerCount == 4 && p.name == "repo2_eq" && runIdx == 0) {
                val recording = new Recording()
                recording.enable("jdk.ExecutionSample").withPeriod(Duration.ofMillis(1))
                recording.start()
                try {
                  runDelta2Plan(tablePath, p.kernelPredicate, engine)
                } finally {
                  recording.stop()
                  val jfrPath = Paths.get("target", s"delta2-perf-worker${workerCount}-${p.name}.jfr")
                  recording.dump(jfrPath)
                  recording.close()
                  println(s"[perf-jfr] path=${jfrPath.toAbsolutePath}")
                  jfrCaptured = true
                }
              } else {
                runDelta2Plan(tablePath, p.kernelPredicate, engine)
              }
            (
              deltaInputFiles,
              deltaMs,
              delta2PlannedFiles,
              delta2Ms,
              javaKernelFiles,
              Delta2PerfStats.snapshotMs)
          }

          val deltaMsValues = runs.map(_._2)
          val delta2MsValues = runs.map(_._4)
          val perfBreakdown = runs.last._6.toSeq.sortBy(_._1).map { case (k, v) => s"$k:$v" }.mkString(",")
          val equivalent = runs.last._3 == runs.last._5
          println(
            s"[perf-run] workers=$workerCount case=${p.name} " +
              s"delta_input_files=${runs.last._1} " +
              s"delta2_planned_files=${runs.last._3} java_kernel_files=${runs.last._5} " +
              s"delta_median_ms=${median(deltaMsValues)} delta_p95_ms=${p95(deltaMsValues)} " +
              s"delta2_median_ms=${median(delta2MsValues)} delta2_p95_ms=${p95(delta2MsValues)} " +
              s"equivalent_to_java_kernel=$equivalent " +
              s"delta2_breakdown_ms=$perfBreakdown")
        }
      } finally {
        spark.stop()
      }
    }
  }

  private def runDeltaPlan(spark: SparkSession, tablePath: String, sqlPredicate: String): (Int, Long) = {
    val t0 = System.nanoTime()
    val files = spark.read.format("delta").load(tablePath).where(sqlPredicate).inputFiles.length
    (files, (System.nanoTime() - t0) / 1000000L)
  }

  private def runDelta2Plan(
      tablePath: String,
      kernelPredicate: Option[KernelPredicate],
      engine: io.delta.kernel.engine.Engine): (Int, Long) = {
    val t0 = System.nanoTime()
    val kernelTable = KernelTable.forPath(DefaultEngine.create(new Configuration()), tablePath)
    val builder = new DeltaScanBuilder(kernelTable, engine)
    kernelPredicate.foreach(builder.withKernelPredicateForTest)
    val scan = builder.build().asInstanceOf[DeltaScan]
    val files = scan.toBatch.planInputPartitions().length
    (files, (System.nanoTime() - t0) / 1000000L)
  }

  private def runJavaKernelPlan(tablePath: String, kernelPredicate: Option[KernelPredicate]): Int = {
    val engine = DefaultEngine.create(new Configuration())
    val kernelTable = KernelTable.forPath(engine, tablePath)
    val snapshot = kernelTable.getLatestSnapshot(engine)
    var builder = snapshot.getScanBuilder(engine)
    kernelPredicate.foreach { p =>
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

  private def median(values: Seq[Long]): Long = values.sorted.apply(values.size / 2)

  private def p95(values: Seq[Long]): Long = {
    val sorted = values.sorted
    val idx = math.min(sorted.size - 1, math.ceil(sorted.size * 0.95).toInt - 1)
    sorted(idx)
  }

  private def parseWorkers(raw: Option[String]): Option[Seq[Int]] = {
    raw
      .map(_.split(",").toSeq.flatMap(s => Try(s.trim.toInt).toOption))
      .filter(_.nonEmpty)
  }

  private def conf(propKey: String, envKey: String): Option[String] = {
    sys.props.get(propKey).orElse(sys.env.get(envKey))
  }

  private def renderSparkPlans(df: DataFrame): String = {
    val qe = df.queryExecution
    s"""== Parsed Logical Plan ==
       |${qe.logical.treeString}
       |== Analyzed Logical Plan ==
       |${qe.analyzed.treeString}
       |== Optimized Logical Plan ==
       |${qe.optimizedPlan.treeString}
       |== Physical Plan ==
       |${qe.executedPlan.treeString}""".stripMargin
  }

  private def fingerprint(df: DataFrame): (Long, Long, Long, Long) = {
    val cols = df.columns.sorted.map(c => col(c))
    val h = xxhash64(struct(cols: _*))
    val row = df.agg(
      count(lit(1)).as("cnt"),
      sum(h).as("sum_hash"),
      min(h).as("min_hash"),
      max(h).as("max_hash")
    ).collect()(0)
    val cnt = row.getAs[Long]("cnt")
    val sumHash = Option(row.getAs[java.lang.Long]("sum_hash")).map(_.longValue()).getOrElse(0L)
    val minHash = Option(row.getAs[java.lang.Long]("min_hash")).map(_.longValue()).getOrElse(0L)
    val maxHash = Option(row.getAs[java.lang.Long]("max_hash")).map(_.longValue()).getOrElse(0L)
    (cnt, sumHash, minHash, maxHash)
  }
}
