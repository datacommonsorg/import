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

package org.datacommons.ingestion.pipeline.incremental;

import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.KeyRange;
import com.google.cloud.spanner.KeySet;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.ReadOnlyTransaction;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.Struct;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.spanner.MutationGroup;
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
import org.datacommons.ingestion.data.DateValue;
import org.datacommons.ingestion.data.Observation;
import org.datacommons.ingestion.data.TimeSeries;
import org.datacommons.ingestion.data.TimeSeriesKey;
import org.datacommons.ingestion.spanner.SpannerClient;
import org.datacommons.ingestion.spanner.model.ObservationRecord;
import org.datacommons.ingestion.spanner.model.TimeSeriesRecord;

/**
 * Dataflow-backed incremental diff for {@code TimeSeries} + {@code Observation} using a Spanner
 * Data Boost covering-index read on {@code TimeSeriesByProvenanceWithHash}.
 *
 * <p>Implements the 5-case reconciliation using co-located parent+child {@link MutationGroup}s so
 * {@code TimeSeries} and interleaved {@code Observation} rows commit atomically in a single Spanner
 * transaction without a pipeline-wide {@code Wait.on} barrier:
 *
 * <ol>
 *   <li>Unchanged ({@code newHash == oldHash}): 0 reads, 0 writes.
 *   <li>Append-only ({@code newMaxDate > oldMaxDate} and prefix hash matches {@code oldHash}): 0
 *       Observation reads, writes {@code [tsUpdate, tailObs...]} in one {@code MutationGroup}.
 *   <li>Revised / backfill: batched {@code KeyRange.prefix} read on {@code Observation}, diffs
 *       dates, writes {@code [tsUpdate, obsUpserts..., obsDeletes...]} in one {@code
 *       MutationGroup}.
 *   <li>New series: writes {@code [tsInsert, allObs...]} in one {@code MutationGroup} (if a single
 *       new series exceeds {@link #MAX_OBS_PER_MUTATION_GROUP}, overflow chunks wait on the main
 *       write so the parent row is guaranteed committed first).
 *   <li>Deleted series: deletes {@code TimeSeries} by PK ({@code ON DELETE CASCADE} drops child
 *       {@code Observation}s).
 * </ol>
 */
public final class IncrementalTimeSeriesDiff {
  private static final int REVISED_OBS_READ_BATCH_SIZE = 200;
  static final int MAX_OBS_PER_MUTATION_GROUP = 500;

  private static final TupleTag<TimeSeries> SERIES_INPUT_TAG = new TupleTag<TimeSeries>() {};
  private static final TupleTag<Observation> OBS_INPUT_TAG = new TupleTag<Observation>() {};

  private static final TupleTag<NewTimeSeriesBundle> NEW_BUNDLE_TAG =
      new TupleTag<NewTimeSeriesBundle>() {};
  private static final TupleTag<ExistingTimeSeriesMeta> OLD_META_TAG =
      new TupleTag<ExistingTimeSeriesMeta>() {};

  public static final TupleTag<KV<String, MutationGroup>> MUTATION_GROUP_TAG =
      new TupleTag<KV<String, MutationGroup>>() {};
  public static final TupleTag<KV<String, MutationGroup>> OVERFLOW_OBS_TAG =
      new TupleTag<KV<String, MutationGroup>>() {};
  public static final TupleTag<NewTimeSeriesBundle> REVISED_SERIES_TAG =
      new TupleTag<NewTimeSeriesBundle>() {};

  private IncrementalTimeSeriesDiff() {}

  /** Groups separate {@link TimeSeries} and {@link Observation} PCollections into bundles. */
  public static PCollection<KV<String, NewTimeSeriesBundle>> buildBundles(
      String importName,
      PCollection<TimeSeries> uniqueSeries,
      PCollection<Observation> obsDataPoints) {
    PCollection<KV<String, TimeSeries>> keyedSeries =
        uniqueSeries.apply(
            "KeyNewTimeSeries-" + importName,
            ParDo.of(
                new DoFn<TimeSeries, KV<String, TimeSeries>>() {
                  @ProcessElement
                  public void processElement(
                      @Element TimeSeries ts, OutputReceiver<KV<String, TimeSeries>> out) {
                    String k =
                        TimeSeriesRecord.compositeKey(
                            ts.getVariableMeasured(),
                            ts.getEntity1(),
                            ts.getExtraEntitiesId(),
                            ts.getFacetId());
                    out.output(KV.of(k, ts));
                  }
                }));

    PCollection<KV<String, Observation>> keyedObs =
        obsDataPoints.apply(
            "KeyNewObservations-" + importName,
            ParDo.of(
                new DoFn<Observation, KV<String, Observation>>() {
                  @ProcessElement
                  public void processElement(
                      @Element Observation obs, OutputReceiver<KV<String, Observation>> out) {
                    TimeSeriesKey tk = obs.getSeriesKey();
                    if (tk == null) {
                      return;
                    }
                    String k =
                        TimeSeriesRecord.compositeKey(
                            tk.getVariableMeasured(),
                            tk.getEntity1(),
                            tk.getExtraEntitiesId(),
                            tk.getFacetId());
                    out.output(KV.of(k, obs));
                  }
                }));

    return KeyedPCollectionTuple.of(SERIES_INPUT_TAG, keyedSeries)
        .and(OBS_INPUT_TAG, keyedObs)
        .apply("GroupSeriesAndObs-" + importName, CoGroupByKey.create())
        .apply(
            "BuildNewSeriesBundles-" + importName,
            ParDo.of(
                new DoFn<KV<String, CoGbkResult>, KV<String, NewTimeSeriesBundle>>() {
                  @ProcessElement
                  public void processElement(
                      @Element KV<String, CoGbkResult> kv,
                      OutputReceiver<KV<String, NewTimeSeriesBundle>> out) {
                    TimeSeries ts = null;
                    for (TimeSeries s : kv.getValue().getAll(SERIES_INPUT_TAG)) {
                      ts = s;
                      break;
                    }
                    if (ts == null) {
                      return;
                    }
                    List<DateValue> dvs = new ArrayList<>();
                    for (Observation obs : kv.getValue().getAll(OBS_INPUT_TAG)) {
                      dvs.add(new DateValue(obs.getDate(), obs.getValue()));
                    }
                    NewTimeSeriesBundle bundle =
                        new NewTimeSeriesBundle(TimeSeriesRecord.from(ts), ts.getEntity1(), dvs);
                    out.output(KV.of(kv.getKey(), bundle));
                  }
                }));
  }

  /** Attaches the full Data Boost read, 5-case diff, and unified Spanner MutationGroup writes. */
  public static void apply(
      Pipeline pipeline,
      SpannerClient spannerClient,
      String importName,
      String provenance,
      PCollection<TimeSeries> uniqueSeries,
      PCollection<Observation> obsDataPoints,
      boolean useDataBoost) {
    PCollection<KV<String, NewTimeSeriesBundle>> newBundles =
        buildBundles(importName, uniqueSeries, obsDataPoints);

    String sql =
        spannerClient.formatPartitionQuery(
            "SELECT %s, %s, %s, %s, %s, %s FROM %s WHERE %s = @provenance",
            TimeSeriesRecord.COL_VARIABLE_MEASURED,
            TimeSeriesRecord.COL_ENTITY1,
            TimeSeriesRecord.COL_EXTRA_ENTITIES_ID,
            TimeSeriesRecord.COL_FACET_ID,
            TimeSeriesRecord.COL_CONTENT_HASH,
            TimeSeriesRecord.COL_MAX_DATE,
            spannerClient.getTimeSeriesTableName(),
            TimeSeriesRecord.COL_PROVENANCE);
    Statement stmt = Statement.newBuilder(sql).bind("provenance").to(provenance).build();

    PCollection<KV<String, ExistingTimeSeriesMeta>> oldMeta =
        pipeline
            .apply(
                "ReadExistingTimeSeriesMeta-" + importName,
                spannerClient.getReadTransform(useDataBoost).withQuery(stmt))
            .apply(
                "KeyExistingTimeSeriesMeta-" + importName,
                ParDo.of(
                    new DoFn<Struct, KV<String, ExistingTimeSeriesMeta>>() {
                      @ProcessElement
                      public void processElement(
                          @Element Struct row,
                          OutputReceiver<KV<String, ExistingTimeSeriesMeta>> out) {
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
                    }));

    PCollectionTuple classified = classifySeries(importName, spannerClient, newBundles, oldMeta);

    // Case 3: batched keyed prefix read on Observation + per-date diff -> co-located MutationGroups
    BatchElements.BatchConfig batchConfig =
        BatchElements.BatchConfig.builder()
            .withMinBatchSize(1)
            .withMaxBatchSize(REVISED_OBS_READ_BATCH_SIZE)
            .build();
    PCollection<KV<String, MutationGroup>> revisedMutationGroups =
        classified
            .get(REVISED_SERIES_TAG)
            .apply("BatchRevisedSeries-" + importName, BatchElements.withConfig(batchConfig))
            .apply(
                "DiffRevisedObservations-" + importName,
                ParDo.of(new DiffRevisedSeriesFn(importName, spannerClient)));

    // Unified MutationGroup stream for NEW, APPEND_ONLY, REVISED, and DELETED series.
    // Partition by contiguous Spanner PK range buckets and sort each bucket in PK order so
    // SpannerIO's GatherSortCreateBatches packs 2,000-row / 1 MiB single-split commits.
    PCollection<MutationGroup> allMutationGroups =
        PCollectionList.of(classified.get(MUTATION_GROUP_TAG))
            .and(revisedMutationGroups)
            .apply("FlattenTimeSeriesMutationGroups-" + importName, Flatten.pCollections())
            .apply(
                "PartitionTimeSeriesWrites-" + importName,
                SpannerKeyRangePartition.forTimeSeries());

    SpannerWriteResult writtenAll =
        spannerClient.writeMutationGroups(
            pipeline, "WriteIncrementalTimeSeries-" + importName, allMutationGroups);

    // Rare overflow path: only populated if a single brand-new series has > 500 observations.
    PCollection<MutationGroup> overflowObsGroups =
        classified
            .get(OVERFLOW_OBS_TAG)
            .apply("OverflowObsWaitOnTs-" + importName, Wait.on(writtenAll.getOutput()))
            .apply(
                "PartitionOverflowObsWrites-" + importName,
                SpannerKeyRangePartition.forTimeSeries());
    spannerClient.writeMutationGroups(
        pipeline, "WriteOverflowObservations-" + importName, overflowObsGroups);
  }

  /** Package-private for unit testing the 5-case classifier without Spanner I/O. */
  static PCollectionTuple classifySeries(
      String importName,
      SpannerClient spannerClient,
      PCollection<KV<String, NewTimeSeriesBundle>> newBundles,
      PCollection<KV<String, ExistingTimeSeriesMeta>> oldMeta) {
    return KeyedPCollectionTuple.of(NEW_BUNDLE_TAG, newBundles)
        .and(OLD_META_TAG, oldMeta)
        .apply("CoGroupTimeSeries-" + importName, CoGroupByKey.create())
        .apply(
            "ClassifyTimeSeries-" + importName,
            ParDo.of(new ClassifyTimeSeriesFn(importName, spannerClient))
                .withOutputTags(
                    MUTATION_GROUP_TAG,
                    TupleTagList.of(OVERFLOW_OBS_TAG).and(REVISED_SERIES_TAG)));
  }

  static Mutation buildObsMutation(
      String obsTable, TimeSeriesRecord tsRec, String entity1, DateValue dv) {
    return new ObservationRecord(
            tsRec.variableMeasured(),
            entity1,
            tsRec.extraEntitiesId(),
            tsRec.facetId(),
            dv.getDate(),
            dv.getValue())
        .toMutation(obsTable);
  }

  /**
   * Builds co-located {@link MutationGroup}(s) for a revised/backfill series whose parent {@code
   * TimeSeries} already exists in Spanner. Package-private for unit testing.
   */
  static List<MutationGroup> buildRevisedMutationGroups(
      String tsTable,
      String obsTable,
      NewTimeSeriesBundle bundle,
      Map<String, String> oldDates,
      Counter obsWrittenCounter,
      Counter obsDeletedCounter) {
    TimeSeriesRecord rec = bundle.getRecord();
    Mutation tsMutation =
        rec.toMutationWithHash(tsTable, bundle.getContentHash(), bundle.getMaxDate());

    List<Mutation> obsMutations = new ArrayList<>();
    Map<String, String> newDates = new HashMap<>();
    for (DateValue dv : bundle.getSortedObservations()) {
      newDates.put(dv.getDate(), dv.getValue());
      String prev = oldDates.get(dv.getDate());
      if (prev == null || !prev.equals(dv.getValue())) {
        if (obsWrittenCounter != null) {
          obsWrittenCounter.inc();
        }
        obsMutations.add(buildObsMutation(obsTable, rec, bundle.getEntity1(), dv));
      }
    }
    for (String oldDate : oldDates.keySet()) {
      if (!newDates.containsKey(oldDate)) {
        if (obsDeletedCounter != null) {
          obsDeletedCounter.inc();
        }
        Key obsPk =
            Key.of(
                rec.variableMeasured(),
                bundle.getEntity1(),
                rec.extraEntitiesId(),
                rec.facetId(),
                oldDate);
        obsMutations.add(Mutation.delete(obsTable, obsPk));
      }
    }

    List<MutationGroup> groups = new ArrayList<>();
    if (obsMutations.isEmpty()) {
      groups.add(MutationGroup.create(tsMutation));
    } else if (obsMutations.size() <= MAX_OBS_PER_MUTATION_GROUP) {
      groups.add(MutationGroup.create(tsMutation, obsMutations));
    } else {
      groups.add(
          MutationGroup.create(tsMutation, obsMutations.subList(0, MAX_OBS_PER_MUTATION_GROUP)));
      for (int start = MAX_OBS_PER_MUTATION_GROUP;
          start < obsMutations.size();
          start += MAX_OBS_PER_MUTATION_GROUP) {
        int end = Math.min(start + MAX_OBS_PER_MUTATION_GROUP, obsMutations.size());
        groups.add(
            MutationGroup.create(obsMutations.get(start), obsMutations.subList(start + 1, end)));
      }
    }
    return groups;
  }

  private static final class ClassifyTimeSeriesFn
      extends DoFn<KV<String, CoGbkResult>, KV<String, MutationGroup>> {
    private final SpannerClient spannerClient;
    private final Counter unchangedCounter;
    private final Counter appendOnlyCounter;
    private final Counter revisedCounter;
    private final Counter newCounter;
    private final Counter deletedCounter;
    private final Counter obsWrittenCounter;

    ClassifyTimeSeriesFn(String importName, SpannerClient spannerClient) {
      this.spannerClient = spannerClient;
      this.unchangedCounter =
          Metrics.counter(IncrementalTimeSeriesDiff.class, "inc_ts_unchanged:" + importName);
      this.appendOnlyCounter =
          Metrics.counter(IncrementalTimeSeriesDiff.class, "inc_ts_append_only:" + importName);
      this.revisedCounter =
          Metrics.counter(IncrementalTimeSeriesDiff.class, "inc_ts_revised:" + importName);
      this.newCounter =
          Metrics.counter(IncrementalTimeSeriesDiff.class, "inc_ts_new:" + importName);
      this.deletedCounter =
          Metrics.counter(IncrementalTimeSeriesDiff.class, "inc_ts_deleted:" + importName);
      this.obsWrittenCounter =
          Metrics.counter(IncrementalTimeSeriesDiff.class, "inc_obs_written:" + importName);
    }

    @ProcessElement
    public void processElement(@Element KV<String, CoGbkResult> kv, MultiOutputReceiver out) {
      CoGbkResult res = kv.getValue();
      NewTimeSeriesBundle incoming = null;
      for (NewTimeSeriesBundle b : res.getAll(NEW_BUNDLE_TAG)) {
        incoming = b;
        break;
      }
      ExistingTimeSeriesMeta existing = null;
      for (ExistingTimeSeriesMeta m : res.getAll(OLD_META_TAG)) {
        existing = m;
        break;
      }

      String tsTable = spannerClient.getTimeSeriesTableName();
      String obsTable = spannerClient.getObservationTableName();

      // Case 5: Deleted series (ON DELETE CASCADE removes interleaved Observation rows)
      if (incoming == null) {
        if (existing != null) {
          deletedCounter.inc();
          com.google.cloud.spanner.Key pk =
              com.google.cloud.spanner.Key.of(
                  existing.getVariableMeasured(),
                  existing.getEntity1(),
                  existing.getExtraEntitiesId(),
                  existing.getFacetId());
          String pkStr =
              SpannerKeyRangePartition.timeSeriesPk(
                  existing.getVariableMeasured(),
                  existing.getEntity1(),
                  existing.getExtraEntitiesId(),
                  existing.getFacetId());
          out.get(MUTATION_GROUP_TAG)
              .output(KV.of(pkStr, MutationGroup.create(Mutation.delete(tsTable, pk))));
        }
        return;
      }

      TimeSeriesRecord rec = incoming.getRecord();
      List<DateValue> sortedObs = incoming.getSortedObservations();
      String pkStr =
          SpannerKeyRangePartition.timeSeriesPk(
              rec.variableMeasured(), incoming.getEntity1(), rec.extraEntitiesId(), rec.facetId());

      // Case 4: Brand-new series — co-locate parent TimeSeries + interleaved Observations
      if (existing == null) {
        newCounter.inc();
        Mutation tsMutation =
            rec.toMutationWithHash(tsTable, incoming.getContentHash(), incoming.getMaxDate());
        List<Mutation> obsMutations = new ArrayList<>(sortedObs.size());
        for (DateValue dv : sortedObs) {
          obsWrittenCounter.inc();
          obsMutations.add(buildObsMutation(obsTable, rec, incoming.getEntity1(), dv));
        }
        if (obsMutations.isEmpty()) {
          out.get(MUTATION_GROUP_TAG).output(KV.of(pkStr, MutationGroup.create(tsMutation)));
        } else if (obsMutations.size() <= MAX_OBS_PER_MUTATION_GROUP) {
          out.get(MUTATION_GROUP_TAG)
              .output(KV.of(pkStr, MutationGroup.create(tsMutation, obsMutations)));
        } else {
          out.get(MUTATION_GROUP_TAG)
              .output(
                  KV.of(
                      pkStr,
                      MutationGroup.create(
                          tsMutation, obsMutations.subList(0, MAX_OBS_PER_MUTATION_GROUP))));
          for (int start = MAX_OBS_PER_MUTATION_GROUP;
              start < obsMutations.size();
              start += MAX_OBS_PER_MUTATION_GROUP) {
            int end = Math.min(start + MAX_OBS_PER_MUTATION_GROUP, obsMutations.size());
            out.get(OVERFLOW_OBS_TAG)
                .output(
                    KV.of(
                        pkStr,
                        MutationGroup.create(
                            obsMutations.get(start), obsMutations.subList(start + 1, end))));
          }
        }
        return;
      }

      // Case 1: Completely unchanged
      byte[] oldHash = existing.getContentHash();
      if (oldHash != null && Arrays.equals(incoming.getContentHash(), oldHash)) {
        unchangedCounter.inc();
        return;
      }

      // Case 2: Append-only fast path (zero Observation reads, parent already exists in Spanner)
      if (TimeSeriesContentHash.isAppendOnlyMatch(
          rec.entities(), rec.facet(), sortedObs, oldHash, existing.getMaxDate())) {
        appendOnlyCounter.inc();
        Mutation tsMutation =
            rec.toMutationWithHash(tsTable, incoming.getContentHash(), incoming.getMaxDate());
        List<DateValue> tailObs =
            TimeSeriesContentHash.tailAfter(sortedObs, existing.getMaxDate());
        List<Mutation> obsMutations = new ArrayList<>(tailObs.size());
        for (DateValue dv : tailObs) {
          obsWrittenCounter.inc();
          obsMutations.add(buildObsMutation(obsTable, rec, incoming.getEntity1(), dv));
        }
        if (obsMutations.isEmpty()) {
          out.get(MUTATION_GROUP_TAG).output(KV.of(pkStr, MutationGroup.create(tsMutation)));
        } else if (obsMutations.size() <= MAX_OBS_PER_MUTATION_GROUP) {
          out.get(MUTATION_GROUP_TAG)
              .output(KV.of(pkStr, MutationGroup.create(tsMutation, obsMutations)));
        } else {
          out.get(MUTATION_GROUP_TAG)
              .output(
                  KV.of(
                      pkStr,
                      MutationGroup.create(
                          tsMutation, obsMutations.subList(0, MAX_OBS_PER_MUTATION_GROUP))));
          for (int start = MAX_OBS_PER_MUTATION_GROUP;
              start < obsMutations.size();
              start += MAX_OBS_PER_MUTATION_GROUP) {
            int end = Math.min(start + MAX_OBS_PER_MUTATION_GROUP, obsMutations.size());
            out.get(MUTATION_GROUP_TAG)
                .output(
                    KV.of(
                        pkStr,
                        MutationGroup.create(
                            obsMutations.get(start), obsMutations.subList(start + 1, end))));
          }
        }
        return;
      }

      // Case 3: Historical revision, deletion of dates, or legacy backfill (oldHash == null)
      revisedCounter.inc();
      out.get(REVISED_SERIES_TAG).output(incoming);
    }
  }

  /**
   * Batches Case 3 (revised/backfill) series, reads their existing {@code Observation} rows via a
   * single {@link KeySet} prefix read per batch, and emits co-located {@link MutationGroup}s with
   * only changed/added/removed dates.
   */
  private static final class DiffRevisedSeriesFn
      extends DoFn<List<NewTimeSeriesBundle>, KV<String, MutationGroup>> {
    private final SpannerClient spannerClient;
    private final Counter prefixReadBatchesCounter;
    private final Counter obsWrittenCounter;
    private final Counter obsDeletedCounter;
    private transient Spanner spanner;
    private transient DatabaseClient dbClient;

    DiffRevisedSeriesFn(String importName, SpannerClient spannerClient) {
      this.spannerClient = spannerClient;
      this.prefixReadBatchesCounter =
          Metrics.counter(
              IncrementalTimeSeriesDiff.class, "inc_obs_prefix_read_batches:" + importName);
      this.obsWrittenCounter =
          Metrics.counter(IncrementalTimeSeriesDiff.class, "inc_obs_written:" + importName);
      this.obsDeletedCounter =
          Metrics.counter(IncrementalTimeSeriesDiff.class, "inc_obs_deleted:" + importName);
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
        @Element List<NewTimeSeriesBundle> batch,
        OutputReceiver<KV<String, MutationGroup>> out) {
      List<NewTimeSeriesBundle> bundles = new ArrayList<>();
      KeySet.Builder keySetBuilder = KeySet.newBuilder();
      for (NewTimeSeriesBundle b : batch) {
        bundles.add(b);
        TimeSeriesRecord r = b.getRecord();
        keySetBuilder.addRange(
            KeyRange.prefix(
                com.google.cloud.spanner.Key.of(
                    r.variableMeasured(), b.getEntity1(), r.extraEntitiesId(), r.facetId())));
      }
      if (bundles.isEmpty()) {
        return;
      }

      prefixReadBatchesCounter.inc();
      String obsTable = spannerClient.getObservationTableName();
      String tsTable = spannerClient.getTimeSeriesTableName();

      Map<String, Map<String, String>> existingBySeries = new HashMap<>();
      try (ReadOnlyTransaction tx = dbClient.singleUseReadOnlyTransaction();
          ResultSet rs =
              tx.read(
                  obsTable,
                  keySetBuilder.build(),
                  ObservationRecord.READ_COLUMNS,
                  SpannerClient.LOW_PRIORITY)) {
        while (rs.next()) {
          String sk =
              TimeSeriesRecord.compositeKey(
                  rs.getString(ObservationRecord.COL_VARIABLE_MEASURED),
                  rs.getString(ObservationRecord.COL_ENTITY1),
                  rs.getString(ObservationRecord.COL_EXTRA_ENTITIES_ID),
                  rs.getString(ObservationRecord.COL_FACET_ID));
          existingBySeries
              .computeIfAbsent(sk, k -> new HashMap<>())
              .put(
                  rs.getString(ObservationRecord.COL_DATE),
                  rs.getString(ObservationRecord.COL_VALUE));
        }
      }

      for (NewTimeSeriesBundle b : bundles) {
        TimeSeriesRecord r = b.getRecord();
        String pkStr =
            SpannerKeyRangePartition.timeSeriesPk(
                r.variableMeasured(), b.getEntity1(), r.extraEntitiesId(), r.facetId());
        Map<String, String> oldDates = existingBySeries.getOrDefault(b.compositeKey(), Map.of());
        for (MutationGroup group :
            buildRevisedMutationGroups(
                tsTable, obsTable, b, oldDates, obsWrittenCounter, obsDeletedCounter)) {
          out.output(KV.of(pkStr, group));
        }
      }
    }
  }
}
