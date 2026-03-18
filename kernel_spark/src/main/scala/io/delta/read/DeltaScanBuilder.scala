package io.delta.read

import io.delta.{ExpressionUtils, SchemaUtils}
import io.delta.kernel.{Table => KernelTable}
import io.delta.kernel.engine.{Engine => KernelEngine}
import io.delta.kernel.expressions.{And => KernelAnd, Predicate => KernelPredicate}
import kernel.oxidized_java.{KernelStringSlice, ProtoPlanBridge, RustEngineBuilder, RustSnapshot, StateMachineFFI}
import kernel.proto.SchemaProtos
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.connector.read.{Scan, ScanBuilder, SupportsPushDownRequiredColumns, SupportsPushDownV2Filters}
import org.apache.spark.sql.types.StructType

import scala.collection.JavaConverters._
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

  // Get table path and create snapshot via Rust FFI (no Java plan executor)
  private val tablePath = normalizeTablePath(kernelTable.getPath(tableEngine))
  private val snapshotState = {
    val snapshotArena = Arena.ofAuto()
    val rustEngine = new RustEngineBuilder(snapshotArena, new KernelStringSlice(snapshotArena, tablePath)).build()
    val rustSnapshot = new RustSnapshot(snapshotArena, rustEngine, new KernelStringSlice(snapshotArena, tablePath))
    val detached = MemorySegment.ofAddress(rustSnapshot.segment().address())
    val version = rustSnapshot.getVersion(tableEngine)
    val tableRoot = rustSnapshot.tableRoot()
    val schema = {
      val schemaArena = Arena.ofConfined()
      try {
        val protoBytes = StateMachineFFI.getSnapshotSchema(detached, schemaArena)
        try {
          val bytes = protoBytes.toByteArray
          if (bytes.isEmpty) {
            throw new IllegalStateException(s"Rust snapshot returned empty schema bytes for table: $tablePath")
          }
          val proto = SchemaProtos.Schema.parseFrom(bytes)
          ProtoPlanBridge.convertSchema(proto)
        } finally {
          StateMachineFFI.freeProtoBytes(protoBytes)
        }
      } finally {
        schemaArena.close()
      }
    }
    SnapshotState(tableRoot, version, schema, detached)
  }
  
  private var kernelPredicate: Option[KernelPredicate] = Option.empty
  private var kernelLogicalSchema = {
    val smSchema = snapshotState.schema
    if (smSchema != null && smSchema.fields().size() > 0) {
      smSchema
    } else {
      throw new IllegalStateException(
        s"State-machine snapshot returned empty schema for table: $tablePath")
    }
  }
  private var sparkSchema = SchemaUtils.convertKernelSchemaToSparkSchema(kernelLogicalSchema)
  private var pushedSparkPredicates = Array.empty[Predicate]

  logger.info(
    s"Constructed DeltaScanBuilder for $tablePath at read " +
      s"version ${snapshotState.version}")

  /**
   * Data sources can implement this interface to push down required columns to the data source
   * and only read these columns during scan to reduce the size of the data to be read.
   *
   * Applies column pruning w.r.t. the given requiredSchema.
   */
  override def pruneColumns(requiredSchema: StructType): Unit = {
    // TODO: verify that requiredSchema is a subset of the table schema
    logger.info(s"Pruning columns for required schema: $requiredSchema")

    // TODO: State machine API doesn't support schema pruning yet
    // For now, just store the required schema for use in DeltaScan
    sparkSchema = requiredSchema
  }

  /**
   * Data sources can implement this interface to push down V2 Predicate to the data source and
   * reduce the size of the data to be read.
   *
   * Pushes down predicates, and returns predicates that need to be evaluated after scanning. Rows
   * should be returned from the data source if and only if all of the predicates match. That is,
   * predicates must be interpreted as ANDed together.
   */
  override def pushPredicates(predicates: Array[Predicate]): Array[Predicate] = {
    logger.info(s"pushPredicates(): predicates=${predicates.mkString("Array(", ", ", ")")}")
    predicates.foreach(p => logger.info(s"predicate $p, name: ${p.name()}"))

    val sparkToKernelPredicates =
      predicates.map(p => p -> ExpressionUtils.convertStoKPredicate(p)).collect {
        case (sparkPredicate, Some(kernelPredicate)) => sparkPredicate -> kernelPredicate
      }

    logger.info(s"input predicates size: ${predicates.size}")
    logger.info(s"converted predicates size: ${sparkToKernelPredicates.size}")

    if (predicates.length != sparkToKernelPredicates.length) {
      logger.warn("Some predicates could not be converted to kernel predicates")
    }

    logger.info(s"sparkToKernelPredicatesMap: ${sparkToKernelPredicates.mkString(", ")}")

    val kernelAndOpt = sparkToKernelPredicates
      .map(_._2)
      .reduceOption((left, right) => new KernelAnd(left, right))

    logger.info(s"Pushing down predicates: $kernelAndOpt")

    if (kernelAndOpt.nonEmpty) {
      kernelPredicate = kernelAndOpt
      
      // For now, assume all predicates are pushed (partition pruning + data skipping)
      // The state machine will handle this internally
      sparkToKernelPredicates.foreach { case (sparkPred, _) =>
        pushedSparkPredicates = pushedSparkPredicates :+ sparkPred
      }
      
      // Return empty array - all predicates are pushed
      Array.empty
    } else {
      logger.info("No pushable predicates found")
      predicates
    }
  }

  /**
   * Returns the predicates that are pushed to the data source via [[pushPredicates]].
   *
   * There are 3 kinds of predicates:
   *   - pushable predicates which don't need to be evaluated again after scanning.
   *   - pushable predicates which still need to be evaluated after scanning, e.g. parquet row
   *     group predicate.
   *   - non-pushable predicates.
   *
   * Both case 1 and 2 should be considered as pushed predicates and should be returned by this
   * method.
   *
   * It's possible that there is no predicates in the query and [[pushPredicates]] is never
   * called, empty array should be returned for this case.
   */
  override def pushedPredicates(): Array[Predicate] = {
    logger.info(s"pushedPredicates(): ${pushedSparkPredicates.mkString("Array(", ", ", ")")}")
    pushedSparkPredicates
  }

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
      kernelPredicate
    )
  }
}

object DeltaScanBuilder {
  private val logger = org.slf4j.LoggerFactory.getLogger(this.getClass)

  private val ffiPathProperty = "delta.kernel.ffi.library.path"

  private def ensureFfiLibraryPathConfigured(): Unit = {
    if (System.getProperty(ffiPathProperty) != null) {
      return
    }

    val candidates = Seq(
      "oxidizedKernel/delta-kernel-rs/target/release/libdelta_kernel_ffi.dylib",
      "oxidizedKernel/delta-kernel-rs/target/debug/libdelta_kernel_ffi.dylib",
      "../oxidizedKernel/delta-kernel-rs/target/release/libdelta_kernel_ffi.dylib",
      "../oxidizedKernel/delta-kernel-rs/target/debug/libdelta_kernel_ffi.dylib",
      "delta-kernel-rs/target/release/libdelta_kernel_ffi.dylib",
      "delta-kernel-rs/target/debug/libdelta_kernel_ffi.dylib"
    ).map(new java.io.File(_))

    candidates.find(_.exists()).foreach { path =>
      val absolute = path.getAbsolutePath
      System.setProperty(ffiPathProperty, absolute)
      logger.info(s"Configured $ffiPathProperty=$absolute")
    }
  }

  private def normalizeTablePath(raw: String): String = {
    try {
      val uri = new java.net.URI(raw)
      if (uri.getScheme == null) raw
      else if (uri.getScheme.equalsIgnoreCase("file")) {
        java.nio.file.Paths.get(uri.normalize()).toString
      } else {
        uri.normalize().toString
      }
    } catch {
      case _: Throwable => raw
    }
  }
}
