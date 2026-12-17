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
import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.KeyRange;
import com.google.cloud.spanner.KeySet;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.SpannerException;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.TimestampBound;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Stream;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.spanner.SpannerIO;
import org.apache.beam.sdk.io.gcp.spanner.SpannerWriteResult;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.BatchElements;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Wait;
import org.apache.beam.sdk.transforms.join.CoGbkResult;
import org.apache.beam.sdk.transforms.join.CoGroupByKey;
import org.apache.beam.sdk.transforms.join.KeyedPCollectionTuple;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.datacommons.ingestion.pipeline.incremental.ExistingTimeSeriesMeta;
import org.datacommons.ingestion.spanner.SpannerClient;
import org.datacommons.ingestion.spanner.model.ObservationRecord;
import org.datacommons.ingestion.spanner.model.TimeSeriesRecord;

/**
 * Incremental Data-Boost rollback for {@code TimeSeries} + {@code Observation}.
 *
 * <p>Compares {@code (PK, content_hash, max_date)} from {@code TimeSeriesByProvenanceWithHash} at
 * {@code T_pre} vs {@code NOW} via Spanner Data Boost, and reconciles only changed series:
 *
 * <ol>
 *   <li>Unchanged ({@code pre.hash == now.hash}, both non-null): 0 Observation reads, 0 mutations.
 *   <li>Added after {@code T_pre} ({@code pre == null, now != null}): 1 {@code TimeSeries} delete
 *       ({@code ON DELETE CASCADE} removes child {@code Observation} rows).
 *   <li>Deleted after {@code T_pre} ({@code pre != null, now == null}): batched PK read on {@code
 *       TimeSeries} + {@code KeyRange.prefix} read on {@code Observation} at {@code T_pre} to
 *       restore the full series.
 *   <li>Modified after {@code T_pre} ({@code pre != null, now != null, pre.hash != now.hash}):
 *       batched PK read on {@code TimeSeries} at {@code T_pre} + {@code KeyRange.prefix} read on
 *       {@code Observation} at {@code T_pre} and {@code NOW}, emitting exact per-date
 *       inserts/updates/deletes plus the restored {@code TimeSeries} row.
 * </ol>
 *
 * <p>Write ordering for crash/retry safety: {@code TimeSeries} rows are first written with {@code
 * content_hash = NULL} and {@code max_date = NULL} before {@code Observation} writes/deletes run,
 * and the historical {@code content_hash}/{@code max_date} columns are finalized only after all
 * child {@code Observation} mutations succeed. If the pipeline fails mid-flight, {@code
 * content_hash} remains {@code NULL} so both rollback retries and subsequent incremental ingestion
 * runs reconcile the series rather than treating it as unchanged.
 */
public final class IncrementalTimeSeriesRollbackDiff {
  private static final int SERIES_READ_BATCH_SIZE = 200;

  private static final List<String> FULL_TS_READ_COLUMNS =
      Stream.concat(
              TimeSeriesRecord.READ_COLUMNS.stream(),
              Stream.of(
                  TimeSeriesRecord.COL_ENTITY1,
                  TimeSeriesRecord.COL_CONTENT_HASH,
                  TimeSeriesRecord.COL_MAX_DATE))
          .toList();

  private static final TupleTag<ExistingTimeSeriesMeta> PRE_META_TAG =
      new TupleTag<ExistingTimeSeriesMeta>() {};
  private static final TupleTag<ExistingTimeSeriesMeta> NOW_META_TAG =
      new TupleTag<ExistingTimeSeriesMeta>() {};

  public static final TupleTag<Mutation> TS_WRITE_TAG = new TupleTag<Mutation>() {};
  public static final TupleTag<Mutation> TS_FINALIZE_HASH_TAG = new TupleTag<Mutation>() {};
  public static final TupleTag<Mutation> TS_DELETE_TAG = new TupleTag<Mutation>() {};
  public static final TupleTag<Mutation> OBS_WRITE_TAG = new TupleTag<Mutation>() {};
  public static final TupleTag<Mutation> OBS_DELETE_TAG = new TupleTag<Mutation>() {};
  public static final TupleTag<ExistingTimeSeriesMeta> DELETED_SERIES_TAG =
      new TupleTag<ExistingTimeSeriesMeta>() {};
  public static final TupleTag<ExistingTimeSeriesMeta> MODIFIED_SERIES_TAG =
      new TupleTag<ExistingTimeSeriesMeta>() {};

  private IncrementalTimeSeriesRollbackDiff() {}

  /** Snapshot of a historical {@code TimeSeries} row with its incremental hash metadata. */
  record TimeSeriesSnapshot(TimeSeriesRecord record, byte[] contentHash, String maxDate) {}

  /**
   * Attaches the incremental Data Boost {@code TimeSeries} + {@code Observation} rollback diff and
   * referentially ordered writes to {@code pipeline}.
   */
  public static void apply(
      Pipeline pipeline,
      SpannerClient spannerClient,
      Timestamp tPre,
      List<String> targetProvenances,
      boolean useDataBoost) {
    if (targetProvenances == null || targetProvenances.isEmpty()) {
      throw new IllegalArgumentException(
          "targetProvenances must be non-empty for incremental TimeSeries rollback.");
    }
    String sql =
        spannerClient.formatPartitionQuery(
            "SELECT %s, %s, %s, %s, %s, %s FROM %s WHERE %s IN UNNEST(@provenances)",
            TimeSeriesRecord.COL_VARIABLE_MEASURED,
            TimeSeriesRecord.COL_ENTITY1,
            TimeSeriesRecord.COL_EXTRA_ENTITIES_ID,
            TimeSeriesRecord.COL_FACET_ID,
            TimeSeriesRecord.COL_CONTENT_HASH,
            TimeSeriesRecord.COL_MAX_DATE,
            spannerClient.getTimeSeriesTableName(),
            TimeSeriesRecord.COL_PROVENANCE);
    Statement stmt =
        Statement.newBuilder(sql).bind("provenances").toStringArray(targetProvenances).build();

    SpannerIO.Read baseRead = spannerClient.getReadTransform(useDataBoost);

    PCollection<KV<String, ExistingTimeSeriesMeta>> preMeta =
        pipeline
            .apply(
                "ReadPreTimeSeriesMeta",
                baseRead.withTimestampBound(TimestampBound.ofReadTimestamp(tPre)).withQuery(stmt))
            .apply("KeyPreTimeSeriesMeta", ParDo.of(new StructToMetaFn()));

    PCollection<KV<String, ExistingTimeSeriesMeta>> nowMeta =
        pipeline
            .apply(
                "ReadNowTimeSeriesMeta",
                baseRead.withTimestampBound(TimestampBound.strong()).withQuery(stmt))
            .apply("KeyNowTimeSeriesMeta", ParDo.of(new StructToMetaFn()));

    PCollectionTuple classified = classifyTimeSeries(spannerClient, preMeta, nowMeta);

    BatchElements.BatchConfig batchConfig =
        BatchElements.BatchConfig.builder()
            .withMinBatchSize(1)
            .withMaxBatchSize(SERIES_READ_BATCH_SIZE)
            .build();

    PCollectionTuple restoredDeleted =
        classified
            .get(DELETED_SERIES_TAG)
            .apply("BatchDeletedSeriesForRestore", BatchElements.withConfig(batchConfig))
            .apply(
                "RestoreDeletedSeries",
                ParDo.of(new RestoreDeletedSeriesFn(spannerClient, tPre))
                    .withOutputTags(
                        TS_WRITE_TAG, TupleTagList.of(OBS_WRITE_TAG).and(TS_FINALIZE_HASH_TAG)));

    PCollectionTuple reconciledModified =
        classified
            .get(MODIFIED_SERIES_TAG)
            .apply("BatchModifiedSeriesForReconcile", BatchElements.withConfig(batchConfig))
            .apply(
                "ReconcileModifiedSeries",
                ParDo.of(new ReconcileModifiedSeriesFn(spannerClient, tPre))
                    .withOutputTags(
                        TS_WRITE_TAG,
                        TupleTagList.of(OBS_WRITE_TAG)
                            .and(OBS_DELETE_TAG)
                            .and(TS_FINALIZE_HASH_TAG)));

    PCollection<Mutation> allTsWrites =
        PCollectionList.of(restoredDeleted.get(TS_WRITE_TAG))
            .and(reconciledModified.get(TS_WRITE_TAG))
            .apply("FlattenRollbackTsWrites", Flatten.pCollections());
    PCollection<Mutation> allObsWrites =
        PCollectionList.of(restoredDeleted.get(OBS_WRITE_TAG))
            .and(reconciledModified.get(OBS_WRITE_TAG))
            .apply("FlattenRollbackObsWrites", Flatten.pCollections());
    PCollection<Mutation> allTsFinalizeWrites =
        PCollectionList.of(restoredDeleted.get(TS_FINALIZE_HASH_TAG))
            .and(reconciledModified.get(TS_FINALIZE_HASH_TAG))
            .apply("FlattenRollbackTsFinalizeWrites", Flatten.pCollections());

    // Step 1: Write parent TimeSeries rows with NULL content_hash/max_date so interleaved
    // Observation children have a parent and mid-flight failures always re-reconcile on retry.
    SpannerWriteResult writtenTs =
        spannerClient.writeMutations(pipeline, "WriteIncrementalRollbackTimeSeries", allTsWrites);

    // Step 2: Write/delete child Observations once parent TimeSeries rows/hash-clears commit.
    PCollection<Mutation> waitingObsWrites =
        allObsWrites.apply("RollbackObsWaitOnTs", Wait.on(writtenTs.getOutput()));
    SpannerWriteResult writtenObsWrites =
        spannerClient.writeMutations(
            pipeline, "WriteIncrementalRollbackObservations", waitingObsWrites);

    PCollection<Mutation> waitingObsDeletes =
        reconciledModified
            .get(OBS_DELETE_TAG)
            .apply("RollbackObsDeletesWaitOnTs", Wait.on(writtenTs.getOutput()));
    SpannerWriteResult writtenObsDeletes =
        spannerClient.writeMutations(
            pipeline, "DeleteIncrementalRollbackObservations", waitingObsDeletes);

    // Step 3: Defer restoring content_hash/max_date until all Observation writes & deletes commit.
    PCollection<Mutation> waitingTsFinalize =
        allTsFinalizeWrites
            .apply("WaitOnObsWritesForTsFinalize", Wait.on(writtenObsWrites.getOutput()))
            .apply("WaitOnObsDeletesForTsFinalize", Wait.on(writtenObsDeletes.getOutput()));
    spannerClient.writeMutations(
        pipeline, "FinalizeIncrementalRollbackTimeSeriesHash", waitingTsFinalize);

    // Post-T_pre TimeSeries deletions operate on disjoint series and cascade to Observations.
    spannerClient.writeMutations(
        pipeline, "DeleteIncrementalRollbackTimeSeries", classified.get(TS_DELETE_TAG));
  }

  /** Package-private for unit testing the 4-case classifier without Spanner I/O. */
  static PCollectionTuple classifyTimeSeries(
      SpannerClient spannerClient,
      PCollection<KV<String, ExistingTimeSeriesMeta>> preMeta,
      PCollection<KV<String, ExistingTimeSeriesMeta>> nowMeta) {
    return KeyedPCollectionTuple.of(PRE_META_TAG, preMeta)
        .and(NOW_META_TAG, nowMeta)
        .apply("CoGroupRollbackTimeSeries", CoGroupByKey.create())
        .apply(
            "ClassifyRollbackTimeSeries",
            ParDo.of(new ClassifyRollbackTimeSeriesFn(spannerClient))
                .withOutputTags(
                    TS_DELETE_TAG, TupleTagList.of(DELETED_SERIES_TAG).and(MODIFIED_SERIES_TAG)));
  }

  private static final class StructToMetaFn
      extends DoFn<Struct, KV<String, ExistingTimeSeriesMeta>> {
    @ProcessElement
    public void processElement(
        @Element Struct row, OutputReceiver<KV<String, ExistingTimeSeriesMeta>> out) {
      byte[] hash =
          row.isNull(TimeSeriesRecord.COL_CONTENT_HASH)
              ? null
              : row.getBytes(TimeSeriesRecord.COL_CONTENT_HASH).toByteArray();
      String maxDate =
          row.isNull(TimeSeriesRecord.COL_MAX_DATE)
              ? null
              : row.getString(TimeSeriesRecord.COL_MAX_DATE);
      ExistingTimeSeriesMeta meta =
          new ExistingTimeSeriesMeta(
              row.getString(TimeSeriesRecord.COL_VARIABLE_MEASURED),
              row.getString(TimeSeriesRecord.COL_ENTITY1),
              row.getString(TimeSeriesRecord.COL_EXTRA_ENTITIES_ID),
              row.getString(TimeSeriesRecord.COL_FACET_ID),
              hash,
              maxDate);
      out.output(KV.of(meta.compositeKey(), meta));
    }
  }

  private static final class ClassifyRollbackTimeSeriesFn
      extends DoFn<KV<String, CoGbkResult>, Mutation> {
    private final SpannerClient spannerClient;
    private final Counter unchangedCounter =
        Metrics.counter(IncrementalTimeSeriesRollbackDiff.class, "rollback_ts_unchanged");
    private final Counter deletedCounter =
        Metrics.counter(IncrementalTimeSeriesRollbackDiff.class, "rollback_ts_deleted");

    ClassifyRollbackTimeSeriesFn(SpannerClient spannerClient) {
      this.spannerClient = spannerClient;
    }

    @ProcessElement
    public void processElement(@Element KV<String, CoGbkResult> kv, MultiOutputReceiver out) {
      CoGbkResult res = kv.getValue();
      ExistingTimeSeriesMeta pre =
          IncrementalEdgeRollbackDiff.firstOrNull(res.getAll(PRE_META_TAG));
      ExistingTimeSeriesMeta now =
          IncrementalEdgeRollbackDiff.firstOrNull(res.getAll(NOW_META_TAG));

      // Case 2: Added after T_pre -> delete TimeSeries (ON DELETE CASCADE drops Observations)
      if (pre == null) {
        if (now != null) {
          deletedCounter.inc();
          com.google.cloud.spanner.Key pk =
              com.google.cloud.spanner.Key.of(
                  now.getVariableMeasured(),
                  now.getEntity1(),
                  now.getExtraEntitiesId(),
                  now.getFacetId());
          out.get(TS_DELETE_TAG)
              .output(Mutation.delete(spannerClient.getTimeSeriesTableName(), pk));
        }
        return;
      }

      // Case 3: Deleted after T_pre -> restore full TimeSeries + Observations from T_pre
      if (now == null) {
        out.get(DELETED_SERIES_TAG).output(pre);
        return;
      }

      // Case 1: Unchanged (both hashes non-null and equal) -> 0 reads, 0 mutations
      byte[] preHash = pre.getContentHash();
      byte[] nowHash = now.getContentHash();
      if (preHash != null && nowHash != null && Arrays.equals(preHash, nowHash)) {
        unchangedCounter.inc();
        return;
      }

      // Case 4: Modified after T_pre (or null hash) -> reconcile TimeSeries + per-date Observations
      out.get(MODIFIED_SERIES_TAG).output(pre);
    }
  }

  /**
   * Restores {@code TimeSeries} rows and all interleaved {@code Observation} rows that existed at
   * {@code T_pre} but were deleted before {@code NOW}.
   */
  static final class RestoreDeletedSeriesFn extends DoFn<List<ExistingTimeSeriesMeta>, Mutation> {
    private final SpannerClient spannerClient;
    private final com.google.cloud.Timestamp tPre;
    private final Counter restoredCounter =
        Metrics.counter(IncrementalTimeSeriesRollbackDiff.class, "rollback_ts_restored");
    private final Counter obsWrittenCounter =
        Metrics.counter(IncrementalTimeSeriesRollbackDiff.class, "rollback_obs_written");
    private transient Spanner spanner;
    private transient DatabaseClient dbClient;

    RestoreDeletedSeriesFn(SpannerClient spannerClient, com.google.cloud.Timestamp tPre) {
      this.spannerClient = spannerClient;
      this.tPre = tPre;
    }

    @Setup
    public void setup() {
      this.spanner = spannerClient.createSpanner();
      this.dbClient = spannerClient.getDatabaseClient(this.spanner);
    }

    @Teardown
    public void teardown() {
      if (this.spanner != null) {
        this.spanner.close();
      }
    }

    @ProcessElement
    public void processElement(
        @Element List<ExistingTimeSeriesMeta> batch, MultiOutputReceiver out) {
      if (batch == null || batch.isEmpty()) {
        return;
      }

      String tsTable = spannerClient.getTimeSeriesTableName();
      String obsTable = spannerClient.getObservationTableName();
      TimestampBound preBound = TimestampBound.ofReadTimestamp(tPre);

      Map<String, TimeSeriesSnapshot> preSeries =
          readTimeSeriesSnapshots(dbClient, tsTable, toTimeSeriesKeySet(batch), preBound, tPre);
      for (ExistingTimeSeriesMeta meta : batch) {
        TimeSeriesSnapshot snap = requireSnapshot(preSeries, meta, tsTable, tPre);
        restoredCounter.inc();
        emitDeferredHashTimeSeriesWrites(snap, tsTable, out);
      }

      try (ResultSet rs =
          dbClient
              .singleUse(preBound)
              .read(
                  obsTable,
                  toObservationPrefixKeySet(batch),
                  ObservationRecord.READ_COLUMNS,
                  SpannerClient.LOW_PRIORITY)) {
        while (rs.next()) {
          obsWrittenCounter.inc();
          out.get(OBS_WRITE_TAG)
              .output(ObservationRecord.from(rs.getCurrentRowAsStruct()).toMutation(obsTable));
        }
      } catch (SpannerException e) {
        throw historicalReadException(obsTable, preBound, tPre, e);
      }
    }
  }

  /**
   * Reconciles {@code TimeSeries} rows modified after {@code T_pre} by reading {@code TimeSeries}
   * at {@code T_pre} and {@code Observation} at both {@code T_pre} and {@code NOW}, emitting exact
   * per-date inserts/updates/deletes plus the restored {@code TimeSeries} row.
   */
  static final class ReconcileModifiedSeriesFn
      extends DoFn<List<ExistingTimeSeriesMeta>, Mutation> {
    private final SpannerClient spannerClient;
    private final com.google.cloud.Timestamp tPre;
    private final Counter reconciledCounter =
        Metrics.counter(IncrementalTimeSeriesRollbackDiff.class, "rollback_ts_reconciled");
    private final Counter obsWrittenCounter =
        Metrics.counter(IncrementalTimeSeriesRollbackDiff.class, "rollback_obs_written");
    private final Counter obsDeletedCounter =
        Metrics.counter(IncrementalTimeSeriesRollbackDiff.class, "rollback_obs_deleted");
    private transient Spanner spanner;
    private transient DatabaseClient dbClient;

    ReconcileModifiedSeriesFn(SpannerClient spannerClient, com.google.cloud.Timestamp tPre) {
      this.spannerClient = spannerClient;
      this.tPre = tPre;
    }

    @Setup
    public void setup() {
      this.spanner = spannerClient.createSpanner();
      this.dbClient = spannerClient.getDatabaseClient(this.spanner);
    }

    @Teardown
    public void teardown() {
      if (this.spanner != null) {
        this.spanner.close();
      }
    }

    @ProcessElement
    public void processElement(
        @Element List<ExistingTimeSeriesMeta> batch, MultiOutputReceiver out) {
      if (batch == null || batch.isEmpty()) {
        return;
      }

      String tsTable = spannerClient.getTimeSeriesTableName();
      String obsTable = spannerClient.getObservationTableName();
      TimestampBound preBound = TimestampBound.ofReadTimestamp(tPre);
      KeySet obsPrefixKeys = toObservationPrefixKeySet(batch);

      Map<String, TimeSeriesSnapshot> preSeries =
          readTimeSeriesSnapshots(dbClient, tsTable, toTimeSeriesKeySet(batch), preBound, tPre);
      Map<String, Map<String, String>> preObsBySeries =
          readObservationsBySeries(dbClient, obsTable, obsPrefixKeys, preBound, tPre);
      Map<String, Map<String, String>> nowObsBySeries =
          readObservationsBySeries(
              dbClient, obsTable, obsPrefixKeys, TimestampBound.strong(), tPre);

      for (ExistingTimeSeriesMeta meta : batch) {
        String key = meta.compositeKey();
        TimeSeriesSnapshot snap = requireSnapshot(preSeries, meta, tsTable, tPre);
        reconciledCounter.inc();
        emitDeferredHashTimeSeriesWrites(snap, tsTable, out);

        Map<String, String> preDates = preObsBySeries.getOrDefault(key, Map.of());
        Map<String, String> nowDates = nowObsBySeries.getOrDefault(key, Map.of());

        for (Map.Entry<String, String> entry : preDates.entrySet()) {
          String date = entry.getKey();
          String preVal = entry.getValue();
          String nowVal = nowDates.get(date);
          if (!nowDates.containsKey(date) || !Objects.equals(nowVal, preVal)) {
            obsWrittenCounter.inc();
            out.get(OBS_WRITE_TAG)
                .output(
                    new ObservationRecord(
                            meta.getVariableMeasured(),
                            meta.getEntity1(),
                            meta.getExtraEntitiesId(),
                            meta.getFacetId(),
                            date,
                            preVal)
                        .toMutation(obsTable));
          }
        }

        for (String nowDate : nowDates.keySet()) {
          if (!preDates.containsKey(nowDate)) {
            obsDeletedCounter.inc();
            com.google.cloud.spanner.Key obsPk =
                com.google.cloud.spanner.Key.of(
                    meta.getVariableMeasured(),
                    meta.getEntity1(),
                    meta.getExtraEntitiesId(),
                    meta.getFacetId(),
                    nowDate);
            out.get(OBS_DELETE_TAG).output(Mutation.delete(obsTable, obsPk));
          }
        }
      }
    }
  }

  private static TimeSeriesSnapshot requireSnapshot(
      Map<String, TimeSeriesSnapshot> preSeries,
      ExistingTimeSeriesMeta meta,
      String tsTable,
      Timestamp tPre) {
    TimeSeriesSnapshot snap = preSeries.get(meta.compositeKey());
    if (snap == null) {
      throw new IllegalStateException(
          String.format(
              "Missing historical '%s' snapshot at T_pre (%s) for series key '%s'.",
              tsTable, tPre, meta.compositeKey()));
    }
    return snap;
  }

  private static void emitDeferredHashTimeSeriesWrites(
      TimeSeriesSnapshot snap, String tsTable, DoFn.MultiOutputReceiver out) {
    out.get(TS_WRITE_TAG).output(snap.record().toMutationWithHash(tsTable, null, null));
    if (snap.contentHash() != null || snap.maxDate() != null) {
      out.get(TS_FINALIZE_HASH_TAG)
          .output(snap.record().toMutationWithHash(tsTable, snap.contentHash(), snap.maxDate()));
    }
  }

  private static IllegalStateException historicalReadException(
      String table, TimestampBound bound, Timestamp tPre, SpannerException e) {
    return new IllegalStateException(
        String.format(
            "Failed read on '%s' (bound=%s, T_pre=%s). "
                + "Verify that T_pre is within Spanner's version retention period.",
            table, bound, tPre),
        e);
  }

  private static Map<String, TimeSeriesSnapshot> readTimeSeriesSnapshots(
      DatabaseClient dbClient, String tsTable, KeySet keys, TimestampBound bound, Timestamp tPre) {
    Map<String, TimeSeriesSnapshot> result = new HashMap<>();
    try (ResultSet rs =
        dbClient
            .singleUse(bound)
            .read(tsTable, keys, FULL_TS_READ_COLUMNS, SpannerClient.LOW_PRIORITY)) {
      while (rs.next()) {
        Struct row = rs.getCurrentRowAsStruct();
        TimeSeriesRecord rec = TimeSeriesRecord.from(row);
        String key =
            TimeSeriesRecord.compositeKey(
                rec.variableMeasured(),
                row.getString(TimeSeriesRecord.COL_ENTITY1),
                rec.extraEntitiesId(),
                rec.facetId());
        byte[] hash =
            row.isNull(TimeSeriesRecord.COL_CONTENT_HASH)
                ? null
                : row.getBytes(TimeSeriesRecord.COL_CONTENT_HASH).toByteArray();
        String maxDate =
            row.isNull(TimeSeriesRecord.COL_MAX_DATE)
                ? null
                : row.getString(TimeSeriesRecord.COL_MAX_DATE);
        result.put(key, new TimeSeriesSnapshot(rec, hash, maxDate));
      }
    } catch (SpannerException e) {
      throw historicalReadException(tsTable, bound, tPre, e);
    }
    return result;
  }

  private static Map<String, Map<String, String>> readObservationsBySeries(
      DatabaseClient dbClient,
      String obsTable,
      KeySet prefixKeys,
      TimestampBound bound,
      Timestamp tPre) {
    Map<String, Map<String, String>> bySeries = new HashMap<>();
    try (ResultSet rs =
        dbClient
            .singleUse(bound)
            .read(
                obsTable, prefixKeys, ObservationRecord.READ_COLUMNS, SpannerClient.LOW_PRIORITY)) {
      while (rs.next()) {
        String sk =
            TimeSeriesRecord.compositeKey(
                rs.getString(ObservationRecord.COL_VARIABLE_MEASURED),
                rs.getString(ObservationRecord.COL_ENTITY1),
                rs.getString(ObservationRecord.COL_EXTRA_ENTITIES_ID),
                rs.getString(ObservationRecord.COL_FACET_ID));
        String val =
            rs.isNull(ObservationRecord.COL_VALUE)
                ? null
                : rs.getString(ObservationRecord.COL_VALUE);
        bySeries
            .computeIfAbsent(sk, k -> new HashMap<>())
            .put(rs.getString(ObservationRecord.COL_DATE), val);
      }
    } catch (SpannerException e) {
      throw historicalReadException(obsTable, bound, tPre, e);
    }
    return bySeries;
  }

  private static KeySet toTimeSeriesKeySet(List<ExistingTimeSeriesMeta> batch) {
    KeySet.Builder builder = KeySet.newBuilder();
    for (ExistingTimeSeriesMeta m : batch) {
      builder.addKey(
          com.google.cloud.spanner.Key.of(
              m.getVariableMeasured(), m.getEntity1(), m.getExtraEntitiesId(), m.getFacetId()));
    }
    return builder.build();
  }

  private static KeySet toObservationPrefixKeySet(List<ExistingTimeSeriesMeta> batch) {
    KeySet.Builder builder = KeySet.newBuilder();
    for (ExistingTimeSeriesMeta m : batch) {
      builder.addRange(
          KeyRange.prefix(
              com.google.cloud.spanner.Key.of(
                  m.getVariableMeasured(),
                  m.getEntity1(),
                  m.getExtraEntitiesId(),
                  m.getFacetId())));
    }
    return builder.build();
  }
}
