// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.datacommons.ingestion.pipeline.rollback;

import com.google.cloud.Timestamp;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.TimestampBound;
import com.google.common.collect.Lists;
import com.google.gson.JsonParser;
import java.io.Serializable;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.ListCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.gcp.spanner.SpannerIO;
import org.apache.beam.sdk.io.gcp.spanner.SpannerWriteResult;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.GroupIntoBatches;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reshuffle;
import org.apache.beam.sdk.transforms.Wait;
import org.apache.beam.sdk.transforms.join.CoGbkResult;
import org.apache.beam.sdk.transforms.join.CoGroupByKey;
import org.apache.beam.sdk.transforms.join.KeyedPCollectionTuple;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.datacommons.ingestion.data.ProvenanceUtils;
import org.datacommons.ingestion.pipeline.RollbackPipelineOptions;
import org.datacommons.ingestion.spanner.SpannerClient;
import org.datacommons.ingestion.spanner.model.EdgeRecord;
import org.datacommons.ingestion.spanner.model.KeyValueStoreRecord;
import org.datacommons.ingestion.spanner.model.LinkedEdgeRecord;
import org.datacommons.ingestion.spanner.model.NodeRecord;
import org.datacommons.ingestion.spanner.model.TimeSeriesRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Director orchestrating Cloud Spanner time-travel rollback for corrupted imports.
 *
 * <p>Decomposes the rollback workflow into four referentially-safe, concurrent phases:
 *
 * <ul>
 *   <li>Phase 1: Partitioned Deletions at HEAD
 *   <li>Phase 2: Parallel Historical Snapshot Reads at T_pre
 *   <li>Phase 3: Shared Table Reconciliation (Node & NodeEmbedding)
 *   <li>Phase 4: Parallel Multi-Track Referential Integrity Write DAG
 * </ul>
 */
public class SpannerRollbackPipeline implements Serializable {
  private static final Logger LOGGER = LoggerFactory.getLogger(SpannerRollbackPipeline.class);
  private static final long NODE_RECONCILE_BATCH_SIZE = 1000L;

  /** Parent TimeSeries keys looked up per Observation prefix read. */
  private static final long OBSERVATION_PARENT_KEY_BATCH_SIZE = 1000L;

  /** Shard count used to spread Observation parent-key batches across workers. */
  private static final int OBSERVATION_PARENT_KEY_SHARDS = 100;

  private static final String HISTORICAL_PROVENANCE_QUERY_TEMPLATE =
      "SELECT %s FROM %s WHERE provenance IN UNNEST(@provenances)";
  private static final String HISTORICAL_KV_QUERY_TEMPLATE =
      "SELECT %s FROM KeyValueStore WHERE type = 'ProvenanceSummary' AND provenance IN"
          + " UNNEST(@provenances)";
  private static final String MODIFIED_NODES_QUERY =
      "SELECT subject_id FROM Node WHERE last_update_timestamp >= @tPre";

  public static final String TABLE_NODE = "Node";
  public static final String TABLE_EDGE = "Edge";
  public static final String TABLE_LINKED_EDGE = "LinkedEdge";
  public static final String TABLE_TIMESERIES = "TimeSeries";
  public static final String TABLE_OBSERVATION = "Observation";
  public static final String TABLE_KEY_VALUE_STORE = "KeyValueStore";

  static final TupleTag<Mutation> LINKED_EDGE_RESTORE_TAG = new TupleTag<Mutation>() {};
  static final TupleTag<Mutation> LINKED_EDGE_DELETE_TAG = new TupleTag<Mutation>() {};
  static final TupleTag<Mutation> KV_RESTORE_TAG = new TupleTag<Mutation>() {};
  static final TupleTag<Mutation> KV_DELETE_TAG = new TupleTag<Mutation>() {};

  private static final TupleTag<LinkedEdgeRecord> PRE_LINKED_EDGE_TAG =
      new TupleTag<LinkedEdgeRecord>() {};
  private static final TupleTag<LinkedEdgeRecord> NOW_LINKED_EDGE_TAG =
      new TupleTag<LinkedEdgeRecord>() {};
  private static final TupleTag<KeyValueStoreRecord> PRE_KV_TAG =
      new TupleTag<KeyValueStoreRecord>() {};
  private static final TupleTag<KeyValueStoreRecord> NOW_KV_TAG =
      new TupleTag<KeyValueStoreRecord>() {};

  public static final TupleTag<Mutation> RESTORE_NODES_TAG = ReconcileNodesFn.RESTORE_NODES_TAG;
  public static final TupleTag<Mutation> DELETE_NODES_TAG = ReconcileNodesFn.DELETE_NODES_TAG;
  public static final TupleTag<List<String>> RESTORED_NODE_IDS_TAG =
      ReconcileNodesFn.RESTORED_NODE_IDS_TAG;

  public record DeletionSignals(
      PCollection<Void> delTsSignal,
      PCollection<Void> delEdgeSignal,
      Optional<PCollection<Void>> delLinkedEdgeSignal,
      PCollection<Void> delKvSignal) {}

  public record HistoricalSnapshots(
      PCollection<Mutation> timeSeriesMutations,
      PCollection<Mutation> observationMutations,
      PCollection<Mutation> edgeMutations,
      Optional<PCollection<Mutation>> linkedEdgeMutations,
      PCollection<Mutation> keyValueStoreMutations) {}

  public record NodeReconciliationResult(
      PCollection<Mutation> restoreNodeMutations,
      PCollection<Mutation> deleteNodeMutations,
      PCollection<Mutation> deleteEmbeddingMutations,
      PCollection<Mutation> restoreEmbeddingMutations) {}

  /** Builds the complete Beam execution graph for Spanner time-travel rollback. */
  public static void buildPipeline(
      Pipeline pipeline, RollbackPipelineOptions options, SpannerClient spannerClient) {
    String timestampStr = options.getRollbackTimestamp();
    if (timestampStr == null || timestampStr.trim().isEmpty()) {
      throw new IllegalArgumentException("--rollbackTimestamp must be specified for rollback.");
    }

    Timestamp tPre = Timestamp.parseTimestamp(timestampStr.trim());
    List<String> targetProvenances = resolveTargetProvenances(options);
    LOGGER.info("Starting Spanner Time-Travel Rollback to T_pre: {}", tPre);
    LOGGER.info("Target provenances for rollback: {}", targetProvenances);

    // LinkedEdge arrives through a separate schema migration, so a database may legitimately not
    // have it yet (or ever, if it never ran the aggregation that populates it). A missing table has
    // nothing to roll back, and the recovery path must not fail on it, so its steps are omitted.
    boolean includeLinkedEdge = spannerClient.tableExists(TABLE_LINKED_EDGE);
    if (!includeLinkedEdge) {
      LOGGER.warn(
          "Table {} does not exist in the target database; skipping its rollback steps. Apply the"
              + " LinkedEdge schema migration so future rollbacks cover it.",
          TABLE_LINKED_EDGE);
    }

    if (options.getIncrementalRollback()) {
      boolean useDataBoost = options.getUseDataBoost();
      LOGGER.info(
          "Running Incremental Data-Boost Rollback (useDataBoost={}) to T_pre: {}",
          useDataBoost,
          tPre);
      buildIncrementalPipeline(
          pipeline, tPre, targetProvenances, includeLinkedEdge, useDataBoost, spannerClient);
      return;
    }

    // Phase 1: Partitioned Deletions at HEAD
    DeletionSignals delSignals =
        applyHeadDeletions(pipeline, targetProvenances, includeLinkedEdge, spannerClient);

    // Phase 2: Parallel Historical Snapshot Reads at T_pre
    HistoricalSnapshots snapshots =
        readHistoricalSnapshots(
            pipeline, tPre, targetProvenances, includeLinkedEdge, spannerClient);

    // Phase 3: Shared Table Reconciliation (Node & NodeEmbedding)
    NodeReconciliationResult nodeReconciliation =
        reconcileSharedEntities(pipeline, tPre, spannerClient);

    // Phase 4: Parallel Multi-Track Referential Integrity Write DAG
    writeRestorationDags(pipeline, spannerClient, delSignals, snapshots, nodeReconciliation);
  }

  // ---------------------------------------------------------------------------
  // Incremental Data-Boost Rollback DAG (skips SpannerPartitionedDeleteFn)
  // ---------------------------------------------------------------------------
  private static void buildIncrementalPipeline(
      Pipeline pipeline,
      Timestamp tPre,
      List<String> targetProvenances,
      boolean includeLinkedEdge,
      boolean useDataBoost,
      SpannerClient spannerClient) {
    // Track 1: Incremental TimeSeries + Observation diff (T_pre vs NOW via Data Boost)
    IncrementalTimeSeriesRollbackDiff.apply(
        pipeline, spannerClient, tPre, targetProvenances, useDataBoost);

    // Track 2: Node + NodeEmbedding reconciliation + Incremental Edge diff (T_pre vs NOW)
    NodeReconciliationResult nodeReconciliation =
        reconcileSharedEntities(
            pipeline, tPre, spannerClient, useDataBoost, /* skipUnchangedNodes= */ true);
    PCollectionTuple edgeDiff =
        IncrementalEdgeRollbackDiff.readAndDiff(
            pipeline, spannerClient, tPre, targetProvenances, useDataBoost);

    SpannerWriteResult writtenNodes =
        spannerClient.writeMutations(
            pipeline, "WriteRestoredNodes", nodeReconciliation.restoreNodeMutations());
    SpannerWriteResult writtenEdgeDeletes =
        spannerClient.writeMutations(
            pipeline,
            "WriteDeletedEdges",
            edgeDiff.get(IncrementalEdgeRollbackDiff.EDGE_DELETE_TAG));
    PCollection<Mutation> edgeRestores =
        edgeDiff
            .get(IncrementalEdgeRollbackDiff.EDGE_RESTORE_TAG)
            .apply("WaitOnWrittenNodesForEdges", Wait.on(writtenNodes.getOutput()));
    spannerClient.writeMutations(pipeline, "WriteRestoredEdges", edgeRestores);

    SpannerWriteResult writtenEmbDeletes =
        spannerClient.writeMutations(
            pipeline, "WriteDeletedNodeEmbeddings", nodeReconciliation.deleteEmbeddingMutations());
    PCollection<Mutation> embRestores =
        nodeReconciliation
            .restoreEmbeddingMutations()
            .apply("WaitOnWrittenNodesForEmbeddings", Wait.on(writtenNodes.getOutput()))
            .apply("WaitOnDeletedEmbeddingsForRestore", Wait.on(writtenEmbDeletes.getOutput()));
    spannerClient.writeMutations(pipeline, "WriteRestoredNodeEmbeddings", embRestores);

    // Edge is interleaved in Node without ON DELETE CASCADE, so delete edges added after T_pre
    // before deleting newly added parent nodes.
    PCollection<Mutation> deleteNodes =
        nodeReconciliation
            .deleteNodeMutations()
            .apply("WaitOnDelEdgesForNodeDelete", Wait.on(writtenEdgeDeletes.getOutput()));
    spannerClient.writeMutations(pipeline, "WriteDeletedNodes", deleteNodes);

    // Track 3: Incremental LinkedEdge diff (when table exists)
    if (includeLinkedEdge) {
      applyIncrementalLinkedEdgeDiff(
          pipeline, spannerClient, tPre, targetProvenances, useDataBoost);
    }

    // Track 4: Incremental KeyValueStore diff
    applyIncrementalKeyValueStoreDiff(
        pipeline, spannerClient, tPre, targetProvenances, useDataBoost);
  }

  private static void applyIncrementalLinkedEdgeDiff(
      Pipeline pipeline,
      SpannerClient spannerClient,
      Timestamp tPre,
      List<String> targetProvenances,
      boolean useDataBoost) {
    String linkedEdgeColumns = String.join(", ", LinkedEdgeRecord.READ_COLUMNS);
    String query =
        spannerClient.formatPartitionQuery(
            HISTORICAL_PROVENANCE_QUERY_TEMPLATE, linkedEdgeColumns, TABLE_LINKED_EDGE);
    Statement stmt =
        Statement.newBuilder(query).bind("provenances").toStringArray(targetProvenances).build();
    SpannerIO.Read baseRead = spannerClient.getReadTransform(useDataBoost);

    PCollection<KV<String, LinkedEdgeRecord>> preRows =
        pipeline
            .apply(
                "ReadPreLinkedEdges",
                baseRead.withTimestampBound(TimestampBound.ofReadTimestamp(tPre)).withQuery(stmt))
            .apply("KeyPreLinkedEdges", ParDo.of(new StructToLinkedEdgeKvFn()));
    PCollection<KV<String, LinkedEdgeRecord>> nowRows =
        pipeline
            .apply(
                "ReadNowLinkedEdges",
                baseRead.withTimestampBound(TimestampBound.strong()).withQuery(stmt))
            .apply("KeyNowLinkedEdges", ParDo.of(new StructToLinkedEdgeKvFn()));

    PCollectionTuple diff = diffLinkedEdges(preRows, nowRows);
    spannerClient.writeMutations(
        pipeline, "WriteRestoredLinkedEdges", diff.get(LINKED_EDGE_RESTORE_TAG));
    spannerClient.writeMutations(
        pipeline, "WriteDeletedLinkedEdges", diff.get(LINKED_EDGE_DELETE_TAG));
  }

  /** Package-private for unit testing without Spanner I/O. */
  static PCollectionTuple diffLinkedEdges(
      PCollection<KV<String, LinkedEdgeRecord>> preRows,
      PCollection<KV<String, LinkedEdgeRecord>> nowRows) {
    return KeyedPCollectionTuple.of(PRE_LINKED_EDGE_TAG, preRows)
        .and(NOW_LINKED_EDGE_TAG, nowRows)
        .apply("CoGroupRollbackLinkedEdges", CoGroupByKey.create())
        .apply(
            "DiffRollbackLinkedEdges",
            ParDo.of(new DiffRollbackLinkedEdgesFn())
                .withOutputTags(LINKED_EDGE_RESTORE_TAG, TupleTagList.of(LINKED_EDGE_DELETE_TAG)));
  }

  static String linkedEdgeKey(LinkedEdgeRecord rec) {
    return String.join(
        "\u001f", rec.predicate(), rec.ancestor(), rec.childType(), rec.child(), rec.provenance());
  }

  private static final class StructToLinkedEdgeKvFn
      extends DoFn<Struct, KV<String, LinkedEdgeRecord>> {
    @ProcessElement
    public void processElement(
        @Element Struct row, OutputReceiver<KV<String, LinkedEdgeRecord>> out) {
      LinkedEdgeRecord rec = LinkedEdgeRecord.from(row);
      out.output(KV.of(linkedEdgeKey(rec), rec));
    }
  }

  private static final class DiffRollbackLinkedEdgesFn
      extends DoFn<KV<String, CoGbkResult>, Mutation> {
    private final Counter unchangedCounter =
        Metrics.counter(SpannerRollbackPipeline.class, "rollback_linked_edge_unchanged");
    private final Counter restoredCounter =
        Metrics.counter(SpannerRollbackPipeline.class, "rollback_linked_edge_restored");
    private final Counter deletedCounter =
        Metrics.counter(SpannerRollbackPipeline.class, "rollback_linked_edge_deleted");

    @ProcessElement
    public void processElement(@Element KV<String, CoGbkResult> kv, MultiOutputReceiver out) {
      CoGbkResult res = kv.getValue();
      LinkedEdgeRecord pre =
          IncrementalEdgeRollbackDiff.firstOrNull(res.getAll(PRE_LINKED_EDGE_TAG));
      LinkedEdgeRecord now =
          IncrementalEdgeRollbackDiff.firstOrNull(res.getAll(NOW_LINKED_EDGE_TAG));
      if (pre != null && now != null) {
        unchangedCounter.inc();
      } else if (pre != null) {
        restoredCounter.inc();
        out.get(LINKED_EDGE_RESTORE_TAG).output(pre.toMutation(TABLE_LINKED_EDGE));
      } else if (now != null) {
        deletedCounter.inc();
        com.google.cloud.spanner.Key pk =
            com.google.cloud.spanner.Key.of(
                now.predicate(), now.ancestor(), now.childType(), now.child(), now.provenance());
        out.get(LINKED_EDGE_DELETE_TAG).output(Mutation.delete(TABLE_LINKED_EDGE, pk));
      }
    }
  }

  private static void applyIncrementalKeyValueStoreDiff(
      Pipeline pipeline,
      SpannerClient spannerClient,
      Timestamp tPre,
      List<String> targetProvenances,
      boolean useDataBoost) {
    String kvColumns = String.join(", ", KeyValueStoreRecord.READ_COLUMNS);
    String query = spannerClient.formatPartitionQuery(HISTORICAL_KV_QUERY_TEMPLATE, kvColumns);
    Statement stmt =
        Statement.newBuilder(query).bind("provenances").toStringArray(targetProvenances).build();
    SpannerIO.Read baseRead = spannerClient.getReadTransform(useDataBoost);

    PCollection<KV<String, KeyValueStoreRecord>> preRows =
        pipeline
            .apply(
                "ReadPreKeyValueStore",
                baseRead.withTimestampBound(TimestampBound.ofReadTimestamp(tPre)).withQuery(stmt))
            .apply("KeyPreKeyValueStore", ParDo.of(new StructToKvStoreKvFn()));
    PCollection<KV<String, KeyValueStoreRecord>> nowRows =
        pipeline
            .apply(
                "ReadNowKeyValueStore",
                baseRead.withTimestampBound(TimestampBound.strong()).withQuery(stmt))
            .apply("KeyNowKeyValueStore", ParDo.of(new StructToKvStoreKvFn()));

    PCollectionTuple diff = diffKeyValueStore(preRows, nowRows);
    spannerClient.writeMutations(pipeline, "WriteRestoredKeyValueStore", diff.get(KV_RESTORE_TAG));
    spannerClient.writeMutations(pipeline, "WriteDeletedKeyValueStore", diff.get(KV_DELETE_TAG));
  }

  /** Package-private for unit testing without Spanner I/O. */
  static PCollectionTuple diffKeyValueStore(
      PCollection<KV<String, KeyValueStoreRecord>> preRows,
      PCollection<KV<String, KeyValueStoreRecord>> nowRows) {
    return KeyedPCollectionTuple.of(PRE_KV_TAG, preRows)
        .and(NOW_KV_TAG, nowRows)
        .apply("CoGroupRollbackKeyValueStore", CoGroupByKey.create())
        .apply(
            "DiffRollbackKeyValueStore",
            ParDo.of(new DiffRollbackKeyValueStoreFn())
                .withOutputTags(KV_RESTORE_TAG, TupleTagList.of(KV_DELETE_TAG)));
  }

  static String kvStoreKey(KeyValueStoreRecord rec) {
    return String.join("\u001f", rec.type(), rec.key(), rec.provenance());
  }

  private static final class StructToKvStoreKvFn
      extends DoFn<Struct, KV<String, KeyValueStoreRecord>> {
    @ProcessElement
    public void processElement(
        @Element Struct row, OutputReceiver<KV<String, KeyValueStoreRecord>> out) {
      KeyValueStoreRecord rec = KeyValueStoreRecord.from(row);
      out.output(KV.of(kvStoreKey(rec), rec));
    }
  }

  private static final class DiffRollbackKeyValueStoreFn
      extends DoFn<KV<String, CoGbkResult>, Mutation> {
    private final Counter unchangedCounter =
        Metrics.counter(SpannerRollbackPipeline.class, "rollback_kv_unchanged");
    private final Counter restoredCounter =
        Metrics.counter(SpannerRollbackPipeline.class, "rollback_kv_restored");
    private final Counter deletedCounter =
        Metrics.counter(SpannerRollbackPipeline.class, "rollback_kv_deleted");

    @ProcessElement
    public void processElement(@Element KV<String, CoGbkResult> kv, MultiOutputReceiver out) {
      CoGbkResult res = kv.getValue();
      KeyValueStoreRecord pre = IncrementalEdgeRollbackDiff.firstOrNull(res.getAll(PRE_KV_TAG));
      KeyValueStoreRecord now = IncrementalEdgeRollbackDiff.firstOrNull(res.getAll(NOW_KV_TAG));
      if (pre != null && Objects.equals(pre, now)) {
        unchangedCounter.inc();
      } else if (pre != null) {
        restoredCounter.inc();
        out.get(KV_RESTORE_TAG).output(pre.toMutation(TABLE_KEY_VALUE_STORE));
      } else if (now != null) {
        deletedCounter.inc();
        com.google.cloud.spanner.Key pk =
            com.google.cloud.spanner.Key.of(now.type(), now.key(), now.provenance());
        out.get(KV_DELETE_TAG).output(Mutation.delete(TABLE_KEY_VALUE_STORE, pk));
      }
    }
  }

  // ---------------------------------------------------------------------------
  // Phase 1: Partitioned Deletions at HEAD
  // ---------------------------------------------------------------------------
  public static DeletionSignals applyHeadDeletions(
      Pipeline pipeline,
      List<String> targetProvenances,
      boolean includeLinkedEdge,
      SpannerClient spannerClient) {
    PCollection<Void> delTsSignal =
        deleteDataForProvenances(pipeline, targetProvenances, TABLE_TIMESERIES, spannerClient);
    PCollection<Void> delEdgeSignal =
        deleteDataForProvenances(pipeline, targetProvenances, TABLE_EDGE, spannerClient);
    // LinkedEdge rows are written by the aggregation step under the import's generated
    // provenance, so the same provenance-scoped delete applies. The table has no index on
    // provenance (it is the last primary-key column), so this is a partitioned full-table scan.
    Optional<PCollection<Void>> delLinkedEdgeSignal =
        includeLinkedEdge
            ? Optional.of(
                deleteDataForProvenances(
                    pipeline, targetProvenances, TABLE_LINKED_EDGE, spannerClient))
            : Optional.empty();
    PCollection<Void> delKvSignal =
        deleteDataForProvenances(
            pipeline,
            targetProvenances,
            TABLE_KEY_VALUE_STORE,
            "type = 'ProvenanceSummary'",
            spannerClient);

    return new DeletionSignals(delTsSignal, delEdgeSignal, delLinkedEdgeSignal, delKvSignal);
  }

  // ---------------------------------------------------------------------------
  // Phase 2: Parallel Historical Snapshot Reads at T_pre
  // ---------------------------------------------------------------------------
  public static HistoricalSnapshots readHistoricalSnapshots(
      Pipeline pipeline,
      Timestamp tPre,
      List<String> targetProvenances,
      boolean includeLinkedEdge,
      SpannerClient spannerClient) {
    // Keep batching enabled so each read is partitioned across workers. Spanner only partitions
    // queries whose plan is rooted at a Distributed Union; the Edge, TimeSeries and KeyValueStore
    // reads qualify via their ByProvenance indexes, and the LinkedEdge read qualifies as a filtered
    // scan of a single table. Observation does not, and is read by key instead -- see
    // ReadHistoricalObservationsFn.
    SpannerIO.Read baseRead = spannerClient.getReadTransform();

    // Read once and fan out: the raw Structs feed both the TimeSeries restore mutations and the
    // parent keys used to look up interleaved Observation children.
    PCollection<Struct> historicalTimeSeriesRows =
        readHistoricalTimeSeriesRows(pipeline, baseRead, tPre, targetProvenances, spannerClient);

    // Materialize each snapshot before the Phase 4 Wait.on gates. Otherwise fusion makes the read
    // inherit the write's dependency on Phases 1 and 3, when these reads are at T_pre and depend
    // on nothing at HEAD. Not redundant shuffles.
    PCollection<Mutation> restoreTimeSeriesMutations =
        historicalTimeSeriesRows
            .apply(
                "MapHistoricalTimeSeriesToMutations",
                MapElements.into(TypeDescriptor.of(Mutation.class))
                    .via(struct -> TimeSeriesRecord.from(struct).toMutation(TABLE_TIMESERIES)))
            .apply("MaterializeHistoricalTimeSeries", Reshuffle.viaRandomKey());
    PCollection<Mutation> restoreObservationMutations =
        readHistoricalObservations(historicalTimeSeriesRows, tPre, spannerClient);
    PCollection<Mutation> restoreEdgeMutations =
        readHistoricalEdges(pipeline, baseRead, tPre, targetProvenances, spannerClient);
    Optional<PCollection<Mutation>> restoreLinkedEdgeMutations =
        includeLinkedEdge
            ? Optional.of(
                readHistoricalLinkedEdges(
                    pipeline, baseRead, tPre, targetProvenances, spannerClient))
            : Optional.empty();
    PCollection<Mutation> restoreKvMutations =
        readHistoricalKeyValueStore(pipeline, baseRead, tPre, targetProvenances, spannerClient);

    return new HistoricalSnapshots(
        restoreTimeSeriesMutations,
        restoreObservationMutations,
        restoreEdgeMutations,
        restoreLinkedEdgeMutations,
        restoreKvMutations);
  }

  /**
   * Reads the historical TimeSeries rows at T_pre.
   *
   * <p>Selects {@code entity1} in addition to {@link TimeSeriesRecord#READ_COLUMNS}. It is a
   * generated column and therefore not writable, but it is the second component of the TimeSeries
   * primary key and so is required to address interleaved Observation children.
   */
  private static PCollection<Struct> readHistoricalTimeSeriesRows(
      Pipeline pipeline,
      SpannerIO.Read baseRead,
      Timestamp tPre,
      List<String> targetProvenances,
      SpannerClient spannerClient) {
    String tsColumns =
        Stream.concat(
                TimeSeriesRecord.READ_COLUMNS.stream(), Stream.of(TimeSeriesRecord.COL_ENTITY1))
            .collect(Collectors.joining(", "));
    String tsQuery =
        spannerClient.formatPartitionQuery(
            HISTORICAL_PROVENANCE_QUERY_TEMPLATE, tsColumns, TABLE_TIMESERIES);
    return pipeline.apply(
        "ReadHistoricalTimeSeries",
        baseRead
            .withTimestamp(tPre)
            .withQuery(
                Statement.newBuilder(tsQuery)
                    .bind("provenances")
                    .toStringArray(targetProvenances)
                    .build()));
  }

  /**
   * Reads historical Observation rows at T_pre via keyed prefix lookups on their parent TimeSeries
   * rows.
   *
   * <p>Observation is interleaved in TimeSeries, so a prefix read over the parent keys returns the
   * same rows a join would while parallelising over the upstream TimeSeries PCollection instead of
   * over query partitions. See {@link ReadHistoricalObservationsFn} for why the join form is
   * unsuitable here.
   */
  private static PCollection<Mutation> readHistoricalObservations(
      PCollection<Struct> historicalTimeSeriesRows, Timestamp tPre, SpannerClient spannerClient) {
    return historicalTimeSeriesRows
        .apply(
            "MapToObservationParentKeys",
            MapElements.into(
                    TypeDescriptors.kvs(
                        TypeDescriptors.integers(),
                        TypeDescriptors.lists(TypeDescriptors.strings())))
                .via(SpannerRollbackPipeline::toKeyedObservationParentKey))
        .apply(
            "GroupObservationParentKeyBatches",
            GroupIntoBatches.ofSize(OBSERVATION_PARENT_KEY_BATCH_SIZE))
        .apply(
            "ExtractObservationParentKeyBatch",
            MapElements.into(
                    TypeDescriptors.lists(TypeDescriptors.lists(TypeDescriptors.strings())))
                .via(kv -> Lists.newArrayList(kv.getValue())))
        .apply(
            "ReadHistoricalObservations",
            ParDo.of(new ReadHistoricalObservationsFn(spannerClient, tPre, TABLE_OBSERVATION)))
        .apply("MaterializeHistoricalObservations", Reshuffle.viaRandomKey());
  }

  /**
   * Projects a historical TimeSeries Struct onto its primary key, sharded by a deterministic hash
   * so that {@link GroupIntoBatches} distributes batches across workers reproducibly.
   */
  private static KV<Integer, List<String>> toKeyedObservationParentKey(Struct struct) {
    List<String> parentKey =
        List.of(
            struct.getString(TimeSeriesRecord.COL_VARIABLE_MEASURED),
            struct.getString(TimeSeriesRecord.COL_ENTITY1),
            struct.getString(TimeSeriesRecord.COL_EXTRA_ENTITIES_ID),
            struct.getString(TimeSeriesRecord.COL_FACET_ID));
    return KV.of(Math.floorMod(parentKey.hashCode(), OBSERVATION_PARENT_KEY_SHARDS), parentKey);
  }

  private static PCollection<Mutation> readHistoricalEdges(
      Pipeline pipeline,
      SpannerIO.Read baseRead,
      Timestamp tPre,
      List<String> targetProvenances,
      SpannerClient spannerClient) {
    String edgeColumns = String.join(", ", EdgeRecord.READ_COLUMNS);
    String edgeQuery =
        spannerClient.formatPartitionQuery(
            HISTORICAL_PROVENANCE_QUERY_TEMPLATE, edgeColumns, TABLE_EDGE);
    return pipeline
        .apply(
            "ReadHistoricalEdges",
            baseRead
                .withTimestamp(tPre)
                .withQuery(
                    Statement.newBuilder(edgeQuery)
                        .bind("provenances")
                        .toStringArray(targetProvenances)
                        .build()))
        .apply(
            "MapHistoricalEdgesToMutations",
            MapElements.into(TypeDescriptor.of(Mutation.class))
                .via(struct -> EdgeRecord.from(struct).toMutation(TABLE_EDGE)))
        .apply("MaterializeHistoricalEdges", Reshuffle.viaRandomKey());
  }

  /**
   * Reads the historical LinkedEdge rows at T_pre for the target provenances.
   *
   * <p>LinkedEdge has no secondary index on {@code provenance}, so unlike the Edge read this is a
   * filtered scan of the whole table. It is still rooted at a Distributed Union and therefore
   * partitionable across workers.
   *
   * <p>Expected size on base DC: ~280M rows / ~37 GB, 95% of them under {@code
   * dc/base/generated/Place}. Measured on a prod-sized copy, one provenance-filtered pass over the
   * whole table costs ~75 CPU-s on the row store (what the Partitioned DML delete uses) and ~12 s
   * on the columnar engine, once per rollback -- small next to deleting and restoring the Place
   * rows themselves. A {@code ByProvenance} index would roughly double the table's footprint, add
   * an index write to every row of each 265M-row regeneration, and have a four-valued key, so it is
   * deliberately omitted; {@code CREATE INDEX} is online if these timings ever matter.
   */
  private static PCollection<Mutation> readHistoricalLinkedEdges(
      Pipeline pipeline,
      SpannerIO.Read baseRead,
      Timestamp tPre,
      List<String> targetProvenances,
      SpannerClient spannerClient) {
    String linkedEdgeColumns = String.join(", ", LinkedEdgeRecord.READ_COLUMNS);
    String linkedEdgeQuery =
        spannerClient.formatPartitionQuery(
            HISTORICAL_PROVENANCE_QUERY_TEMPLATE, linkedEdgeColumns, TABLE_LINKED_EDGE);
    return pipeline
        .apply(
            "ReadHistoricalLinkedEdges",
            baseRead
                .withTimestamp(tPre)
                .withQuery(
                    Statement.newBuilder(linkedEdgeQuery)
                        .bind("provenances")
                        .toStringArray(targetProvenances)
                        .build()))
        .apply(
            "MapHistoricalLinkedEdgesToMutations",
            MapElements.into(TypeDescriptor.of(Mutation.class))
                .via(struct -> LinkedEdgeRecord.from(struct).toMutation(TABLE_LINKED_EDGE)))
        .apply("MaterializeHistoricalLinkedEdges", Reshuffle.viaRandomKey());
  }

  private static PCollection<Mutation> readHistoricalKeyValueStore(
      Pipeline pipeline,
      SpannerIO.Read baseRead,
      Timestamp tPre,
      List<String> targetProvenances,
      SpannerClient spannerClient) {
    String kvColumns = String.join(", ", KeyValueStoreRecord.READ_COLUMNS);
    String kvQuery = spannerClient.formatPartitionQuery(HISTORICAL_KV_QUERY_TEMPLATE, kvColumns);
    return pipeline
        .apply(
            "ReadHistoricalKeyValueStore",
            baseRead
                .withTimestamp(tPre)
                .withQuery(
                    Statement.newBuilder(kvQuery)
                        .bind("provenances")
                        .toStringArray(targetProvenances)
                        .build()))
        .apply(
            "MapHistoricalKeyValueStoreToMutations",
            MapElements.into(TypeDescriptor.of(Mutation.class))
                .via(struct -> KeyValueStoreRecord.from(struct).toMutation(TABLE_KEY_VALUE_STORE)))
        .apply("MaterializeHistoricalKeyValueStore", Reshuffle.viaRandomKey());
  }

  // ---------------------------------------------------------------------------
  // Phase 3: Shared Table Reconciliation (Node & NodeEmbedding)
  // ---------------------------------------------------------------------------
  public static NodeReconciliationResult reconcileSharedEntities(
      Pipeline pipeline, Timestamp tPre, SpannerClient spannerClient) {
    return reconcileSharedEntities(
        pipeline, tPre, spannerClient, /* useDataBoost= */ false, /* skipUnchangedNodes= */ false);
  }

  public static NodeReconciliationResult reconcileSharedEntities(
      Pipeline pipeline,
      Timestamp tPre,
      SpannerClient spannerClient,
      boolean useDataBoost,
      boolean skipUnchangedNodes) {
    SpannerIO.Read baseRead = spannerClient.getReadTransform(useDataBoost);

    // TODO: Optimize node reconciliation for very large Node tables.
    // Querying Node by last_update_timestamp >= @tPre scans the Node table. As a future
    // scalability optimization, candidate subject_ids can be extracted directly from the
    // failed import's Edge and TimeSeries tables at HEAD prior to deletion, avoiding a
    // table scan over unmodified nodes.
    String modifiedNodesQuery = spannerClient.formatPartitionQuery(MODIFIED_NODES_QUERY);
    PCollection<String> modifiedSubjectIds =
        pipeline
            .apply(
                "ReadModifiedSubjectIdsAtHead",
                baseRead.withQuery(
                    Statement.newBuilder(modifiedNodesQuery).bind("tPre").to(tPre).build()))
            .apply(
                "ExtractSubjectId",
                MapElements.into(TypeDescriptors.strings())
                    .via(struct -> struct.getString(NodeRecord.COL_SUBJECT_ID)));

    PCollectionTuple nodeReconcileTuple =
        modifiedSubjectIds
            .apply(
                "MapToKeyedSubjectId",
                MapElements.into(
                        TypeDescriptors.kvs(TypeDescriptors.integers(), TypeDescriptors.strings()))
                    .via(
                        id ->
                            KV.of(
                                java.util.concurrent.ThreadLocalRandom.current().nextInt(100), id)))
            .apply("GroupNodeBatches", GroupIntoBatches.ofSize(NODE_RECONCILE_BATCH_SIZE))
            .apply(
                "ExtractBatchElements",
                MapElements.into(TypeDescriptors.lists(TypeDescriptors.strings()))
                    .via(kv -> Lists.newArrayList(kv.getValue())))
            .apply(
                "ReconcileNodeBatches",
                ParDo.of(new ReconcileNodesFn(spannerClient, tPre, skipUnchangedNodes))
                    .withOutputTags(
                        RESTORE_NODES_TAG,
                        TupleTagList.of(DELETE_NODES_TAG).and(RESTORED_NODE_IDS_TAG)));

    PCollection<Mutation> restoreNodeMutations = nodeReconcileTuple.get(RESTORE_NODES_TAG);
    PCollection<Mutation> deleteNodeMutations = nodeReconcileTuple.get(DELETE_NODES_TAG);

    PCollectionTuple embTuple =
        nodeReconcileTuple
            .get(RESTORED_NODE_IDS_TAG)
            .apply(
                "ReconcileNodeEmbeddingBatches",
                ParDo.of(new ReconcileNodeEmbeddingsFn(spannerClient, tPre))
                    .withOutputTags(
                        ReconcileNodeEmbeddingsFn.RESTORE_EMBEDDINGS_TAG,
                        TupleTagList.of(ReconcileNodeEmbeddingsFn.DELETE_EMBEDDINGS_TAG)));

    PCollection<Mutation> deleteEmbeddingMutations =
        embTuple.get(ReconcileNodeEmbeddingsFn.DELETE_EMBEDDINGS_TAG);
    PCollection<Mutation> restoreEmbeddingMutations =
        embTuple.get(ReconcileNodeEmbeddingsFn.RESTORE_EMBEDDINGS_TAG);

    return new NodeReconciliationResult(
        restoreNodeMutations,
        deleteNodeMutations,
        deleteEmbeddingMutations,
        restoreEmbeddingMutations);
  }

  // ---------------------------------------------------------------------------
  // Phase 4: Parallel Multi-Track Referential Integrity Write DAG
  // ---------------------------------------------------------------------------
  public static void writeRestorationDags(
      Pipeline pipeline,
      SpannerClient spannerClient,
      DeletionSignals delSignals,
      HistoricalSnapshots snapshots,
      NodeReconciliationResult nodeReconciliation) {
    writeGraphTrack(pipeline, spannerClient, delSignals, snapshots, nodeReconciliation);
    writeLinkedEdgeTrack(pipeline, spannerClient, delSignals, snapshots);
    writeTimeSeriesTrack(pipeline, spannerClient, delSignals, snapshots);
    writeKeyValueStoreTrack(pipeline, spannerClient, delSignals, snapshots);
  }

  private static void writeGraphTrack(
      Pipeline pipeline,
      SpannerClient spannerClient,
      DeletionSignals delSignals,
      HistoricalSnapshots snapshots,
      NodeReconciliationResult nodeReconciliation) {
    // 1A. Write Restored Nodes
    SpannerWriteResult writtenNodes =
        spannerClient.writeMutations(
            pipeline, "WriteRestoredNodes", nodeReconciliation.restoreNodeMutations());

    // 1B. Write Restored Edges (Interleaved in Node -> waits on both writtenNodes and
    // delEdgeSignal)
    PCollection<Mutation> edgeMutationsToWrite =
        snapshots
            .edgeMutations()
            .apply("WaitOnDelEdges", Wait.on(delSignals.delEdgeSignal()))
            .apply("WaitOnWrittenNodesForEdges", Wait.on(writtenNodes.getOutput()));
    spannerClient.writeMutations(pipeline, "WriteRestoredEdges", edgeMutationsToWrite);

    // 1C. Reconcile NodeEmbeddings (Interleaved in Node -> prefix deletes applied before restores)
    PCollection<Mutation> embDeletesToWrite = nodeReconciliation.deleteEmbeddingMutations();
    SpannerWriteResult writtenEmbDeletes =
        spannerClient.writeMutations(pipeline, "WriteDeletedNodeEmbeddings", embDeletesToWrite);

    PCollection<Mutation> embRestoresToWrite =
        nodeReconciliation
            .restoreEmbeddingMutations()
            .apply("WaitOnWrittenNodesForEmbeddings", Wait.on(writtenNodes.getOutput()))
            .apply("WaitOnDeletedEmbeddingsForRestore", Wait.on(writtenEmbDeletes.getOutput()));
    spannerClient.writeMutations(pipeline, "WriteRestoredNodeEmbeddings", embRestoresToWrite);

    // 1D. Delete Newly Added Nodes (Edge is interleaved in Node without cascade -> waits on
    // delEdgeSignal)
    PCollection<Mutation> deleteNodeMutations =
        nodeReconciliation
            .deleteNodeMutations()
            .apply("WaitOnDelEdgesForNodeDelete", Wait.on(delSignals.delEdgeSignal()));
    spannerClient.writeMutations(pipeline, "WriteDeletedNodes", deleteNodeMutations);
  }

  private static void writeLinkedEdgeTrack(
      Pipeline pipeline,
      SpannerClient spannerClient,
      DeletionSignals delSignals,
      HistoricalSnapshots snapshots) {
    if (snapshots.linkedEdgeMutations().isEmpty()) {
      return; // Table absent from this database; see buildPipeline.
    }
    // LinkedEdge is a standalone table (not interleaved, no foreign keys), so its restore only has
    // to wait for its own Phase 1 delete and is independent of the Node/Edge track.
    PCollection<Mutation> linkedEdgeMutationsToWrite =
        snapshots
            .linkedEdgeMutations()
            .get()
            .apply("WaitOnDelLinkedEdges", Wait.on(delSignals.delLinkedEdgeSignal().orElseThrow()));
    spannerClient.writeMutations(pipeline, "WriteRestoredLinkedEdges", linkedEdgeMutationsToWrite);
  }

  private static void writeTimeSeriesTrack(
      Pipeline pipeline,
      SpannerClient spannerClient,
      DeletionSignals delSignals,
      HistoricalSnapshots snapshots) {
    // 2A. Write Restored TimeSeries (Waits on TimeSeries delete)
    PCollection<Mutation> tsMutationsToWrite =
        snapshots.timeSeriesMutations().apply("WaitOnDelTS", Wait.on(delSignals.delTsSignal()));
    SpannerWriteResult writtenTS =
        spannerClient.writeMutations(pipeline, "WriteRestoredTimeSeries", tsMutationsToWrite);

    // 2B. Write Restored Observations (Interleaved in TimeSeries -> waits on written TimeSeries)
    PCollection<Mutation> obsMutationsToWrite =
        snapshots.observationMutations().apply("WaitOnWrittenTS", Wait.on(writtenTS.getOutput()));
    spannerClient.writeMutations(pipeline, "WriteRestoredObservations", obsMutationsToWrite);
  }

  private static void writeKeyValueStoreTrack(
      Pipeline pipeline,
      SpannerClient spannerClient,
      DeletionSignals delSignals,
      HistoricalSnapshots snapshots) {
    PCollection<Mutation> kvMutationsToWrite =
        snapshots.keyValueStoreMutations().apply("WaitOnDelKV", Wait.on(delSignals.delKvSignal()));
    spannerClient.writeMutations(pipeline, "WriteRestoredKeyValueStore", kvMutationsToWrite);
  }

  // ---------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------
  public static List<String> resolveTargetProvenances(RollbackPipelineOptions options) {
    String importList = options.getImportList();
    if (importList == null || importList.trim().isEmpty()) {
      throw new IllegalArgumentException(
          "--importList must be specified for rollback to resolve target provenances.");
    }

    Set<String> importNames = parseImportNames(importList.trim());
    if (importNames.isEmpty()) {
      throw new IllegalArgumentException(
          "Could not parse any valid import names from --importList: " + importList);
    }

    boolean isBaseDc = options.getIsBaseDc();
    return importNames.stream()
        .flatMap(
            name ->
                Stream.of(
                    ProvenanceUtils.getProvenanceDcid(name, isBaseDc),
                    ProvenanceUtils.getProvenanceDcid("generated/" + name, isBaseDc)))
        .toList();
  }

  private static Set<String> parseImportNames(String rawInput) {
    try {
      return StreamSupport.stream(
              JsonParser.parseString(rawInput).getAsJsonArray().spliterator(), false)
          .map(e -> e.getAsJsonObject().get("importName").getAsString().trim())
          .filter(name -> !name.isEmpty())
          .collect(Collectors.toCollection(LinkedHashSet::new));
    } catch (Exception e) {
      throw new IllegalArgumentException(
          "Failed to parse --importList as JSON array: " + rawInput, e);
    }
  }

  public static PCollection<Void> deleteDataForProvenances(
      Pipeline pipeline,
      List<String> targetProvenances,
      String tableName,
      SpannerClient spannerClient) {
    return deleteDataForProvenances(pipeline, targetProvenances, tableName, null, spannerClient);
  }

  public static PCollection<Void> deleteDataForProvenances(
      Pipeline pipeline,
      List<String> targetProvenances,
      String tableName,
      String additionalPredicate,
      SpannerClient spannerClient) {
    return pipeline
        .apply(
            "CreateTargetProvs-" + tableName,
            Create.of(List.of(targetProvenances)).withCoder(ListCoder.of(StringUtf8Coder.of())))
        .apply(
            "ExecuteDeleteProvs-" + tableName,
            ParDo.of(
                new SpannerPartitionedDeleteFn(
                    spannerClient, tableName, "provenance", additionalPredicate)));
  }
}
