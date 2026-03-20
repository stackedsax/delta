package io.delta.read

import io.delta.{ExpressionUtils, SchemaUtils}
import io.delta.kernel.{Table => KernelTable}
import io.delta.kernel.engine.{Engine => KernelEngine}
import io.delta.kernel.expressions.{And => KernelAnd, Predicate => KernelPredicate}
import kernel.oxidized_java.{KernelStringSlice, RustEngineBuilder, RustSnapshot}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.connector.read.{Scan, ScanBuilder, SupportsPushDownRequiredColumns, SupportsPushDownV2Filters}
import org.apache.spark.sql.types.StructType

import java.lang.foreign.{Arena, MemorySegment}

class DeltaScanBuilder(kernelTable: KernelTable, tableEngine: KernelEngine)
    extends ScanBuilder
    with SupportsPushDownRequiredColumns
    with SupportsPushDownV2Filters {
  import DeltaScanBuilder._

  ensureFfiLibraryPathConfigured()

  private case class SnapshotState(
      tableRoot: String,
      version: Long,
      schema: io.delta.kernel.types.StructType,
      handle: MemorySegment)

  private val tablePath = normalizeTablePath(kernelTable.getPath(tableEngine))
  private val snapshotState = {
    val snapshotArena = Arena.ofAuto()
    val rustEngine = new RustEngineBuilder(
      snapshotArena, new KernelStringSlice(snapshotArena, tablePath)).build()
    val rustSnapshot = new RustSnapshot(
      snapshotArena, rustEngine, new KernelStringSlice(snapshotArena, tablePath))
    val detached = MemorySegment.ofAddress(rustSnapshot.segment().address())
    val version = rustSnapshot.getVersion(tableEngine)
    val tableRoot = rustSnapshot.tableRoot()
    val schema = kernelTable.getLatestSnapshot(tableEngine).getSchema(tableEngine)
    SnapshotState(tableRoot, version, schema, detached)
  }

  private var kernelPredicate: Option[KernelPredicate] = None
  private val kernelLogicalSchema = {
    val schema = snapshotState.schema
    if (schema == null || schema.fields().isEmpty) {
      throw new IllegalStateException(
        s"State-machine snapshot returned empty schema for table: $tablePath")
    }
    schema
  }
  private var sparkSchema = SchemaUtils.convertKernelSchemaToSparkSchema(kernelLogicalSchema)
  private var pushedSparkPredicates = Array.empty[Predicate]

  override def pruneColumns(requiredSchema: StructType): Unit = {
    sparkSchema = requiredSchema
  }

  override def pushPredicates(predicates: Array[Predicate]): Array[Predicate] = {
    val convertedPredicates = predicates.flatMap { p =>
      ExpressionUtils.convertStoKPredicate(p).map(kp => p -> kp)
    }

    val kernelAndOpt = convertedPredicates.map(_._2)
      .reduceOption((left, right) => new KernelAnd(left, right))

    if (kernelAndOpt.nonEmpty) {
      kernelPredicate = kernelAndOpt
      pushedSparkPredicates = convertedPredicates.map(_._1)
      Array.empty
    } else {
      predicates
    }
  }

  override def pushedPredicates(): Array[Predicate] = pushedSparkPredicates

  private[read] def withKernelPredicateForTest(predicate: KernelPredicate): DeltaScanBuilder = {
    kernelPredicate = Option(predicate)
    this
  }

  override def build(): Scan = {
    new DeltaScan(
      tablePath,
      snapshotState.handle,
      kernelLogicalSchema,
      tableEngine,
      sparkSchema,
      kernelPredicate)
  }
}

object DeltaScanBuilder {
  private val ffiPathProperty = "delta.kernel.ffi.library.path"

  private def ensureFfiLibraryPathConfigured(): Unit = {
    if (System.getProperty(ffiPathProperty) != null) return

    val candidates = Seq(
      "oxidizedKernel/delta-kernel-rs/target/release/libdelta_kernel_ffi.dylib",
      "oxidizedKernel/delta-kernel-rs/target/debug/libdelta_kernel_ffi.dylib",
      "../oxidizedKernel/delta-kernel-rs/target/release/libdelta_kernel_ffi.dylib",
      "../oxidizedKernel/delta-kernel-rs/target/debug/libdelta_kernel_ffi.dylib",
      "delta-kernel-rs/target/release/libdelta_kernel_ffi.dylib",
      "delta-kernel-rs/target/debug/libdelta_kernel_ffi.dylib"
    ).map(new java.io.File(_))

    candidates.find(_.exists()).foreach { path =>
      System.setProperty(ffiPathProperty, path.getAbsolutePath)
    }
  }

  private def normalizeTablePath(raw: String): String =
    io.delta.PathUtils.normalizePath(raw, asUri = false)
}
