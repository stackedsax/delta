package io.delta.read

import io.delta.DeltaCatalog
import io.delta.engine.KernelSparkEngine
import io.delta.kernel.defaults.engine.DefaultEngine
import io.delta.kernel.expressions.{Column, Literal, Predicate => KernelPredicate}
import io.delta.kernel.{Table => KernelTable}
import org.apache.hadoop.conf.Configuration
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.internal.SQLConf

import java.io.File
import scala.util.Try

object Delta2PerfBenchmark {
  private case class Config(
      tablePath: String,
      workers: Seq[Int],
      warmupRuns: Int,
      measureRuns: Int)

  private case class PredicateCase(
      name: String,
      sqlPredicate: String,
      kernelPredicate: Option[KernelPredicate])

  def main(args: Array[String]): Unit = {
    val config = parseArgs(args)
    val tableDir = new File(config.tablePath)
    require(tableDir.exists() && new File(tableDir, "_delta_log").exists(), s"Missing table at ${config.tablePath}")
    val tableUri = s"file://${tableDir.getAbsolutePath}"

    val repos = Option(tableDir.listFiles()).getOrElse(Array.empty)
      .filter(f => f.isDirectory && f.getName.startsWith("repository="))
      .map(_.getName.stripPrefix("repository="))
      .distinct
      .sorted
    require(repos.nonEmpty, "Expected repository=... partitions in benchmark table")

    val predicates = Seq(
      PredicateCase("repo1_eq", s"repository = '${repos.head}'",
        Some(new KernelPredicate("=", new Column("repository"), Literal.ofString(repos.head)))),
      PredicateCase("repo2_eq", s"repository = '${if (repos.length >= 2) repos(1) else repos.head}'",
        Some(new KernelPredicate("=", new Column("repository"),
          Literal.ofString(if (repos.length >= 2) repos(1) else repos.head)))),
      PredicateCase("repo3_eq", s"repository = '${if (repos.length >= 3) repos(2) else repos.head}'",
        Some(new KernelPredicate("=", new Column("repository"),
          Literal.ofString(if (repos.length >= 3) repos(2) else repos.head)))),
      PredicateCase("no_match_repo", "repository = '__no_such_repo__'",
        Some(new KernelPredicate("=", new Column("repository"), Literal.ofString("__no_such_repo__"))))
    )

    config.workers.foreach { workerCount =>
      val spark = SparkSession.builder()
        .master(s"local[$workerCount]")
        .appName(s"delta2-perf-benchmark-$workerCount")
        .config(SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key, classOf[DeltaCatalog].getName)
        .config("spark.sql.catalog.delta_catalog", "io.delta.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", math.max(workerCount, 1).toString)
        .config("spark.default.parallelism", math.max(workerCount, 1).toString)
        .config("spark.delta2.log.plans", "false")
        .getOrCreate()
      try {
        val engine = KernelSparkEngine.createOnDriver()
        predicates.foreach { pred =>
          (0 until config.warmupRuns).foreach { _ =>
            runDeltaPlan(spark, tableUri, pred.sqlPredicate)
            runDelta2Plan(tableUri, pred.kernelPredicate, engine)
          }

          val runs = (0 until config.measureRuns).map { _ =>
            val (deltaInputFiles, deltaMs) = runDeltaPlan(spark, tableUri, pred.sqlPredicate)
            Delta2PerfStats.reset()
            val (delta2Files, delta2Ms) = runDelta2Plan(tableUri, pred.kernelPredicate, engine)
            val javaKernelFiles = runJavaKernelPlan(tableUri, pred.kernelPredicate)
            val perf = Delta2PerfStats.snapshotMs
            (deltaInputFiles, deltaMs, delta2Files, delta2Ms, javaKernelFiles, perf)
          }

          val deltaMsValues = runs.map(_._2)
          val delta2MsValues = runs.map(_._4)
          val delta2Perf = runs.last._6

          val equivalent = runs.last._3 == runs.last._5
          println(
            s"[perf-run] workers=$workerCount case=${pred.name} " +
              s"delta_median_ms=${median(deltaMsValues)} delta_p95_ms=${p95(deltaMsValues)} " +
              s"delta2_median_ms=${median(delta2MsValues)} delta2_p95_ms=${p95(delta2MsValues)} " +
              s"delta_input_files=${runs.last._1} delta2_files=${runs.last._3} " +
              s"java_kernel_files=${runs.last._5} equivalent_to_java_kernel=$equivalent " +
              s"delta2_breakdown_ms=${delta2Perf.toSeq.sortBy(_._1).map { case (k, v) => s"$k:$v" }.mkString(",")}")
        }
      } finally {
        spark.stop()
      }
    }
  }

  private def runDeltaPlan(
      spark: SparkSession,
      tablePath: String,
      sqlPredicate: String): (Int, Long) = {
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

  private def runJavaKernelPlan(
      tablePath: String,
      kernelPredicate: Option[KernelPredicate]): Int = {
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

  private def parseArgs(args: Array[String]): Config = {
    def argValue(name: String): Option[String] = {
      val idx = args.indexOf(name)
      if (idx >= 0 && idx + 1 < args.length) Some(args(idx + 1)) else None
    }
    val tablePath = argValue("--table").getOrElse(
      "/Users/oussama.saoudi/pyspark_playground/test_2000_large_commits")
    val workers = argValue("--workers")
      .map(_.split(",").toSeq.flatMap(s => Try(s.trim.toInt).toOption))
      .filter(_.nonEmpty)
      .getOrElse(Seq(1, 2, 4, 8))
    val warmupRuns = argValue("--warmup").flatMap(v => Try(v.toInt).toOption).getOrElse(1)
    val measureRuns = argValue("--runs").flatMap(v => Try(v.toInt).toOption).getOrElse(3)
    Config(tablePath, workers, warmupRuns, measureRuns)
  }

  private def median(values: Seq[Long]): Long = values.sorted.apply(values.size / 2)

  private def p95(values: Seq[Long]): Long = {
    val sorted = values.sorted
    val idx = math.min(sorted.size - 1, math.ceil(sorted.size * 0.95).toInt - 1)
    sorted(idx)
  }
}
