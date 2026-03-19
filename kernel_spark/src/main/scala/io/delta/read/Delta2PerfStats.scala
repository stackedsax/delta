package io.delta.read

import java.util.concurrent.atomic.LongAdder
import scala.collection.JavaConverters._

object Delta2PerfStats {
  private val phaseExecuteNs = new LongAdder()
  private val collectMetadataNs = new LongAdder()
  private val metadataActionNs = new LongAdder()
  private val metadataDriverProcessNs = new LongAdder()
  private val mergeStateNs = new LongAdder()
  private val advanceNs = new LongAdder()
  private val dataframeDrainNs = new LongAdder()
  private val partitionBuildNs = new LongAdder()
  private val scanFileSerializeNs = new LongAdder()
  private val kdfApplyNs = new LongAdder()
  private val kdfApplyAddRemoveNs = new LongAdder()
  private val kdfApplyCheckpointNs = new LongAdder()
  private val kdfApplyPartitionPruneNs = new LongAdder()
  private val kdfApplyUnknownNs = new LongAdder()
  private val kdfSerializeNs = new LongAdder()
  private val kdfCloneNs = new LongAdder()
  private val kdfDeserializeNs = new LongAdder()
  private val kdfMergeNs = new LongAdder()
  private val kdfApplyCalls = new LongAdder()
  private val kdfApplyRows = new LongAdder()
  private val kdfApplyBatchRowsAll = new java.util.concurrent.ConcurrentLinkedQueue[Int]()
  private val kdfApplyCallsAddRemove = new LongAdder()
  private val kdfApplyRowsAddRemove = new LongAdder()
  private val kdfApplyBatchRowsAddRemove = new java.util.concurrent.ConcurrentLinkedQueue[Int]()
  private val kdfApplyCallsCheckpoint = new LongAdder()
  private val kdfApplyRowsCheckpoint = new LongAdder()
  private val kdfApplyBatchRowsCheckpoint = new java.util.concurrent.ConcurrentLinkedQueue[Int]()
  private val kdfApplyCallsPartitionPrune = new LongAdder()
  private val kdfApplyRowsPartitionPrune = new LongAdder()
  private val kdfApplyBatchRowsPartitionPrune = new java.util.concurrent.ConcurrentLinkedQueue[Int]()
  private val kdfApplyCallsUnknown = new LongAdder()
  private val kdfApplyRowsUnknown = new LongAdder()
  private val kdfApplyBatchRowsUnknown = new java.util.concurrent.ConcurrentLinkedQueue[Int]()

  def reset(): Unit = {
    phaseExecuteNs.reset()
    collectMetadataNs.reset()
    metadataActionNs.reset()
    metadataDriverProcessNs.reset()
    mergeStateNs.reset()
    advanceNs.reset()
    dataframeDrainNs.reset()
    partitionBuildNs.reset()
    scanFileSerializeNs.reset()
    kdfApplyNs.reset()
    kdfApplyAddRemoveNs.reset()
    kdfApplyCheckpointNs.reset()
    kdfApplyPartitionPruneNs.reset()
    kdfApplyUnknownNs.reset()
    kdfSerializeNs.reset()
    kdfCloneNs.reset()
    kdfDeserializeNs.reset()
    kdfMergeNs.reset()
    kdfApplyCalls.reset()
    kdfApplyRows.reset()
    kdfApplyCallsAddRemove.reset()
    kdfApplyRowsAddRemove.reset()
    kdfApplyCallsCheckpoint.reset()
    kdfApplyRowsCheckpoint.reset()
    kdfApplyCallsPartitionPrune.reset()
    kdfApplyRowsPartitionPrune.reset()
    kdfApplyCallsUnknown.reset()
    kdfApplyRowsUnknown.reset()
    clearQueue(kdfApplyBatchRowsAll)
    clearQueue(kdfApplyBatchRowsAddRemove)
    clearQueue(kdfApplyBatchRowsCheckpoint)
    clearQueue(kdfApplyBatchRowsPartitionPrune)
    clearQueue(kdfApplyBatchRowsUnknown)
  }

  def addPhaseExecuteNs(value: Long): Unit = phaseExecuteNs.add(value)
  def addCollectMetadataNs(value: Long): Unit = collectMetadataNs.add(value)
  def addMetadataActionNs(value: Long): Unit = metadataActionNs.add(value)
  def addMetadataDriverProcessNs(value: Long): Unit = metadataDriverProcessNs.add(value)
  def addMergeStateNs(value: Long): Unit = mergeStateNs.add(value)
  def addAdvanceNs(value: Long): Unit = advanceNs.add(value)
  def addDataframeDrainNs(value: Long): Unit = dataframeDrainNs.add(value)
  def addPartitionBuildNs(value: Long): Unit = partitionBuildNs.add(value)
  def addScanFileSerializeNs(value: Long): Unit = scanFileSerializeNs.add(value)
  def addKdfApplyNs(value: Long): Unit = kdfApplyNs.add(value)
  def addKdfApplyByKindNs(kind: Int, value: Long): Unit = {
    kind match {
      case 0 => kdfApplyAddRemoveNs.add(value)
      case 1 => kdfApplyCheckpointNs.add(value)
      case 2 => kdfApplyPartitionPruneNs.add(value)
      case _ => kdfApplyUnknownNs.add(value)
    }
  }
  def addKdfSerializeNs(value: Long): Unit = kdfSerializeNs.add(value)
  def addKdfCloneNs(value: Long): Unit = kdfCloneNs.add(value)
  def addKdfDeserializeNs(value: Long): Unit = kdfDeserializeNs.add(value)
  def addKdfMergeNs(value: Long): Unit = kdfMergeNs.add(value)
  def recordKdfApplyBatchRows(kind: Int, rows: Int): Unit = {
    kdfApplyCalls.add(1L)
    kdfApplyRows.add(rows.toLong)
    kdfApplyBatchRowsAll.add(rows)
    kind match {
      case 0 =>
        kdfApplyCallsAddRemove.add(1L)
        kdfApplyRowsAddRemove.add(rows.toLong)
        kdfApplyBatchRowsAddRemove.add(rows)
      case 1 =>
        kdfApplyCallsCheckpoint.add(1L)
        kdfApplyRowsCheckpoint.add(rows.toLong)
        kdfApplyBatchRowsCheckpoint.add(rows)
      case 2 =>
        kdfApplyCallsPartitionPrune.add(1L)
        kdfApplyRowsPartitionPrune.add(rows.toLong)
        kdfApplyBatchRowsPartitionPrune.add(rows)
      case _ =>
        kdfApplyCallsUnknown.add(1L)
        kdfApplyRowsUnknown.add(rows.toLong)
        kdfApplyBatchRowsUnknown.add(rows)
    }
  }

  def snapshotMs: Map[String, Long] = {
    def toMs(nanos: Long): Long = nanos / 1000000L
    def avg(totalRows: Long, calls: Long): Long = if (calls == 0L) 0L else totalRows / calls
    def quantile(values: Array[Int], p: Double): Long = {
      if (values.isEmpty) 0L
      else {
        val sorted = values.sorted
        val idx = math.min(sorted.length - 1, math.ceil(sorted.length * p).toInt - 1)
        sorted(math.max(0, idx)).toLong
      }
    }
    val allRows = kdfApplyBatchRowsAll.iterator().asScala.map(_.toInt).toArray
    Map(
      "phase_execute_ms" -> toMs(phaseExecuteNs.sum()),
      "collect_metadata_ms" -> toMs(collectMetadataNs.sum()),
      "metadata_action_ms" -> toMs(metadataActionNs.sum()),
      "metadata_driver_process_ms" -> toMs(metadataDriverProcessNs.sum()),
      "merge_state_ms" -> toMs(mergeStateNs.sum()),
      "advance_ms" -> toMs(advanceNs.sum()),
      "dataframe_drain_ms" -> toMs(dataframeDrainNs.sum()),
      "partition_build_ms" -> toMs(partitionBuildNs.sum()),
      "scan_file_serialize_ms" -> toMs(scanFileSerializeNs.sum()),
      "kdf_apply_ms" -> toMs(kdfApplyNs.sum()),
      "kdf_apply_add_remove_ms" -> toMs(kdfApplyAddRemoveNs.sum()),
      "kdf_apply_checkpoint_ms" -> toMs(kdfApplyCheckpointNs.sum()),
      "kdf_apply_partition_prune_ms" -> toMs(kdfApplyPartitionPruneNs.sum()),
      "kdf_apply_unknown_ms" -> toMs(kdfApplyUnknownNs.sum()),
      "kdf_apply_calls" -> kdfApplyCalls.sum(),
      "kdf_apply_rows_total" -> kdfApplyRows.sum(),
      "kdf_apply_rows_avg" -> avg(kdfApplyRows.sum(), kdfApplyCalls.sum()),
      "kdf_apply_rows_p50" -> quantile(allRows, 0.50),
      "kdf_apply_rows_p95" -> quantile(allRows, 0.95),
      "kdf_apply_rows_max" -> (if (allRows.isEmpty) 0L else allRows.max.toLong),
      "kdf_apply_calls_add_remove" -> kdfApplyCallsAddRemove.sum(),
      "kdf_apply_rows_add_remove" -> kdfApplyRowsAddRemove.sum(),
      "kdf_apply_calls_checkpoint" -> kdfApplyCallsCheckpoint.sum(),
      "kdf_apply_rows_checkpoint" -> kdfApplyRowsCheckpoint.sum(),
      "kdf_apply_calls_partition_prune" -> kdfApplyCallsPartitionPrune.sum(),
      "kdf_apply_rows_partition_prune" -> kdfApplyRowsPartitionPrune.sum(),
      "kdf_apply_calls_unknown" -> kdfApplyCallsUnknown.sum(),
      "kdf_apply_rows_unknown" -> kdfApplyRowsUnknown.sum(),
      "kdf_serialize_ms" -> toMs(kdfSerializeNs.sum()),
      "kdf_clone_ms" -> toMs(kdfCloneNs.sum()),
      "kdf_deserialize_ms" -> toMs(kdfDeserializeNs.sum()),
      "kdf_merge_ms" -> toMs(kdfMergeNs.sum())
    )
  }

  private def clearQueue(q: java.util.concurrent.ConcurrentLinkedQueue[Int]): Unit = {
    while (q.poll() != null) {}
  }
}
