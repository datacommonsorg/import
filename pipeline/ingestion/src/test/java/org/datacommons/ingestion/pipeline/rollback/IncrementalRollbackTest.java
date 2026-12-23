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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.ByteArray;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.KeySet;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.ReadContext;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.ResultSets;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.TimestampBound;
import com.google.cloud.spanner.Type;
import com.google.cloud.spanner.Value;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.runners.TransformHierarchy;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn.MultiOutputReceiver;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.OutputBuilder;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.datacommons.ingestion.pipeline.RollbackPipelineOptions;
import org.datacommons.ingestion.pipeline.incremental.ExistingTimeSeriesMeta;
import org.datacommons.ingestion.spanner.SpannerClient;
import org.datacommons.ingestion.spanner.model.EdgeRecord;
import org.datacommons.ingestion.spanner.model.KeyValueStoreRecord;
import org.datacommons.ingestion.spanner.model.LinkedEdgeRecord;
import org.datacommons.ingestion.spanner.model.NodeRecord;
import org.datacommons.ingestion.spanner.model.ObservationRecord;
import org.datacommons.ingestion.spanner.model.TimeSeriesRecord;
import org.joda.time.Instant;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for Incremental Data-Boost Rollback ({@code --incrementalRollback=true}). */
@RunWith(JUnit4.class)
public class IncrementalRollbackTest {
  private static final Timestamp T_PRE = Timestamp.parseTimestamp("2026-01-01T00:00:00Z");

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  private static SpannerClient testSpannerClient() {
    return SpannerClient.builder()
        .gcpProjectId("test-project")
        .spannerInstanceId("test-instance")
        .spannerDatabaseId("test-db")
        .build();
  }

  private static long counterValue(PipelineResult result, Class<?> namespace, String name) {
    long total = 0;
    for (MetricResult<Long> metric :
        result
            .metrics()
            .queryMetrics(
                MetricsFilter.builder()
                    .addNameFilter(MetricNameFilter.named(namespace, name))
                    .build())
            .getCounters()) {
      total += metric.getAttempted();
    }
    return total;
  }

  @Test
  public void classifyTimeSeries_handlesAllFourCases() {
    SpannerClient spanner = testSpannerClient();
    byte[] hashSame = new byte[] {1, 2, 3, 4};
    byte[] hashPre = new byte[] {10, 20, 30, 40};
    byte[] hashNow = new byte[] {99, 98, 97, 96};

    // Case 1: Unchanged (same non-null content_hash at T_pre and NOW) -> 0 reads, 0 mutations
    ExistingTimeSeriesMeta unchangedPre =
        new ExistingTimeSeriesMeta("V_UNCHANGED", "geoId/06", "", "f1", hashSame, "2021");
    ExistingTimeSeriesMeta unchangedNow =
        new ExistingTimeSeriesMeta("V_UNCHANGED", "geoId/06", "", "f1", hashSame, "2021");

    // Case 2: Added after T_pre (pre == null, now != null) -> 1 TimeSeries delete
    ExistingTimeSeriesMeta addedNow =
        new ExistingTimeSeriesMeta("V_ADDED", "geoId/06", "", "f1", hashNow, "2022");

    // Case 3: Deleted after T_pre (pre != null, now == null) -> DELETED_SERIES_TAG
    ExistingTimeSeriesMeta deletedPre =
        new ExistingTimeSeriesMeta("V_DELETED", "geoId/06", "", "f1", hashPre, "2020");

    // Case 4a: Modified after T_pre (different hashes) -> MODIFIED_SERIES_TAG
    ExistingTimeSeriesMeta modifiedPre =
        new ExistingTimeSeriesMeta("V_MODIFIED", "geoId/06", "", "f1", hashPre, "2021");
    ExistingTimeSeriesMeta modifiedNow =
        new ExistingTimeSeriesMeta("V_MODIFIED", "geoId/06", "", "f1", hashNow, "2022");

    // Case 4b: Legacy null hash at T_pre or NOW -> conservatively routed to MODIFIED_SERIES_TAG
    ExistingTimeSeriesMeta nullHashPre =
        new ExistingTimeSeriesMeta("V_NULL_HASH", "geoId/06", "", "f1", null, null);
    ExistingTimeSeriesMeta nullHashNow =
        new ExistingTimeSeriesMeta("V_NULL_HASH", "geoId/06", "", "f1", null, null);

    KvCoder<String, ExistingTimeSeriesMeta> coder =
        KvCoder.of(StringUtf8Coder.of(), SerializableCoder.of(ExistingTimeSeriesMeta.class));

    PCollection<KV<String, ExistingTimeSeriesMeta>> prePColl =
        pipeline.apply(
            "PreMeta",
            Create.of(
                    KV.of(unchangedPre.compositeKey(), unchangedPre),
                    KV.of(deletedPre.compositeKey(), deletedPre),
                    KV.of(modifiedPre.compositeKey(), modifiedPre),
                    KV.of(nullHashPre.compositeKey(), nullHashPre))
                .withCoder(coder));

    PCollection<KV<String, ExistingTimeSeriesMeta>> nowPColl =
        pipeline.apply(
            "NowMeta",
            Create.of(
                    KV.of(unchangedNow.compositeKey(), unchangedNow),
                    KV.of(addedNow.compositeKey(), addedNow),
                    KV.of(modifiedNow.compositeKey(), modifiedNow),
                    KV.of(nullHashNow.compositeKey(), nullHashNow))
                .withCoder(coder));

    PCollectionTuple result =
        IncrementalTimeSeriesRollbackDiff.classifyTimeSeries(spanner, prePColl, nowPColl);

    // Only V_ADDED gets a TimeSeries delete mutation (V_UNCHANGED emits 0 mutations)
    PAssert.that(result.get(IncrementalTimeSeriesRollbackDiff.TS_DELETE_TAG))
        .satisfies(
            muts -> {
              List<Mutation> list = new ArrayList<>();
              muts.forEach(list::add);
              assertEquals(1, list.size());
              Mutation m = list.get(0);
              assertEquals(Mutation.Op.DELETE, m.getOperation());
              assertEquals("TimeSeries", m.getTable());
              assertEquals(
                  KeySet.singleKey(Key.of("V_ADDED", "geoId/06", "", "f1")), m.getKeySet());
              return null;
            });

    // Only V_DELETED routed to DELETED_SERIES_TAG
    PAssert.that(result.get(IncrementalTimeSeriesRollbackDiff.DELETED_SERIES_TAG))
        .containsInAnyOrder(deletedPre);

    // V_MODIFIED and V_NULL_HASH routed to MODIFIED_SERIES_TAG (V_UNCHANGED is NOT routed)
    PAssert.that(result.get(IncrementalTimeSeriesRollbackDiff.MODIFIED_SERIES_TAG))
        .containsInAnyOrder(modifiedPre, nullHashPre);

    PipelineResult runResult = pipeline.run();
    runResult.waitUntilFinish();

    assertEquals(
        1L,
        counterValue(runResult, IncrementalTimeSeriesRollbackDiff.class, "rollback_ts_unchanged"));
    assertEquals(
        1L,
        counterValue(runResult, IncrementalTimeSeriesRollbackDiff.class, "rollback_ts_deleted"));
  }

  @Test
  public void restoreDeletedSeries_restoresTimeSeriesWithHashAndObservations() {
    byte[] preHash = new byte[] {7, 8, 9};
    DatabaseClient dbClient = mock(DatabaseClient.class);
    ReadContext preReadCtx = mock(ReadContext.class);
    when(dbClient.singleUse(TimestampBound.ofReadTimestamp(T_PRE))).thenReturn(preReadCtx);

    Struct tsRow =
        tsStruct(
            "V_DEL",
            "geoId/06",
            "",
            "f1",
            "{\"entity1\":\"geoId/06\"}",
            "{\"p\":1}",
            preHash,
            "2021");
    Struct obs2020 = obsStruct("V_DEL", "geoId/06", "", "f1", "2020", "10");
    Struct obs2021 = obsStruct("V_DEL", "geoId/06", "", "f1", "2021", "20");

    when(preReadCtx.read(
            eq("TimeSeries"), any(KeySet.class), any(), eq(SpannerClient.LOW_PRIORITY)))
        .thenReturn(ResultSets.forRows(tsStructType(), List.of(tsRow)));
    when(preReadCtx.read(
            eq("Observation"), any(KeySet.class), any(), eq(SpannerClient.LOW_PRIORITY)))
        .thenReturn(ResultSets.forRows(obsStructType(), List.of(obs2020, obs2021)));

    FakeSpannerClient spanner = new FakeSpannerClient(dbClient);
    IncrementalTimeSeriesRollbackDiff.RestoreDeletedSeriesFn fn =
        new IncrementalTimeSeriesRollbackDiff.RestoreDeletedSeriesFn(spanner, T_PRE);
    fn.setup();

    CapturingMultiOutputReceiver out = new CapturingMultiOutputReceiver();
    ExistingTimeSeriesMeta deletedMeta =
        new ExistingTimeSeriesMeta("V_DEL", "geoId/06", "", "f1", preHash, "2021");
    fn.processElement(List.of(deletedMeta), out);

    // Step 1: Parent TimeSeries written with NULL content_hash/max_date before Observations.
    List<Mutation> tsWrites = out.getOutputs(IncrementalTimeSeriesRollbackDiff.TS_WRITE_TAG);
    assertEquals(1, tsWrites.size());
    Mutation tsMut = tsWrites.get(0);
    assertEquals(Mutation.Op.INSERT_OR_UPDATE, tsMut.getOperation());
    assertEquals("TimeSeries", tsMut.getTable());
    assertTrue(tsMut.asMap().get(TimeSeriesRecord.COL_CONTENT_HASH).isNull());
    assertTrue(tsMut.asMap().get(TimeSeriesRecord.COL_MAX_DATE).isNull());

    // Step 3 (deferred): content_hash and max_date restored after Observation writes commit.
    List<Mutation> tsFinalizes =
        out.getOutputs(IncrementalTimeSeriesRollbackDiff.TS_FINALIZE_HASH_TAG);
    assertEquals(1, tsFinalizes.size());
    Mutation finalizeMut = tsFinalizes.get(0);
    assertEquals(
        ByteArray.copyFrom(preHash),
        finalizeMut.asMap().get(TimeSeriesRecord.COL_CONTENT_HASH).getBytes());
    assertEquals("2021", finalizeMut.asMap().get(TimeSeriesRecord.COL_MAX_DATE).getString());

    List<Mutation> obsWrites = out.getOutputs(IncrementalTimeSeriesRollbackDiff.OBS_WRITE_TAG);
    assertEquals(2, obsWrites.size());
    Map<String, String> restoredDates = new HashMap<>();
    for (Mutation m : obsWrites) {
      assertEquals(Mutation.Op.INSERT_OR_UPDATE, m.getOperation());
      assertEquals("Observation", m.getTable());
      restoredDates.put(
          m.asMap().get(ObservationRecord.COL_DATE).getString(),
          m.asMap().get(ObservationRecord.COL_VALUE).getString());
    }
    assertEquals(Map.of("2020", "10", "2021", "20"), restoredDates);
  }

  @Test
  public void restoreDeletedSeries_legacyNullHash_skipsFinalizeMutation() {
    DatabaseClient dbClient = mock(DatabaseClient.class);
    ReadContext preReadCtx = mock(ReadContext.class);
    when(dbClient.singleUse(TimestampBound.ofReadTimestamp(T_PRE))).thenReturn(preReadCtx);

    Struct tsRow =
        tsStruct(
            "V_LEG", "geoId/06", "", "f1", "{\"entity1\":\"geoId/06\"}", "{\"p\":1}", null, null);
    when(preReadCtx.read(
            eq("TimeSeries"), any(KeySet.class), any(), eq(SpannerClient.LOW_PRIORITY)))
        .thenReturn(ResultSets.forRows(tsStructType(), List.of(tsRow)));
    when(preReadCtx.read(
            eq("Observation"), any(KeySet.class), any(), eq(SpannerClient.LOW_PRIORITY)))
        .thenReturn(
            ResultSets.forRows(
                obsStructType(), List.of(obsStruct("V_LEG", "geoId/06", "", "f1", "2020", "10"))));

    FakeSpannerClient spanner = new FakeSpannerClient(dbClient);
    IncrementalTimeSeriesRollbackDiff.RestoreDeletedSeriesFn fn =
        new IncrementalTimeSeriesRollbackDiff.RestoreDeletedSeriesFn(spanner, T_PRE);
    fn.setup();

    CapturingMultiOutputReceiver out = new CapturingMultiOutputReceiver();
    fn.processElement(
        List.of(new ExistingTimeSeriesMeta("V_LEG", "geoId/06", "", "f1", null, null)), out);

    assertEquals(1, out.getOutputs(IncrementalTimeSeriesRollbackDiff.TS_WRITE_TAG).size());
    assertEquals(1, out.getOutputs(IncrementalTimeSeriesRollbackDiff.OBS_WRITE_TAG).size());
    assertTrue(out.getOutputs(IncrementalTimeSeriesRollbackDiff.TS_FINALIZE_HASH_TAG).isEmpty());
  }

  @Test
  public void restoreDeletedSeries_missingSnapshot_throwsIllegalState() {
    DatabaseClient dbClient = mock(DatabaseClient.class);
    ReadContext preReadCtx = mock(ReadContext.class);
    when(dbClient.singleUse(TimestampBound.ofReadTimestamp(T_PRE))).thenReturn(preReadCtx);
    when(preReadCtx.read(
            eq("TimeSeries"), any(KeySet.class), any(), eq(SpannerClient.LOW_PRIORITY)))
        .thenReturn(ResultSets.forRows(tsStructType(), List.of()));

    FakeSpannerClient spanner = new FakeSpannerClient(dbClient);
    IncrementalTimeSeriesRollbackDiff.RestoreDeletedSeriesFn fn =
        new IncrementalTimeSeriesRollbackDiff.RestoreDeletedSeriesFn(spanner, T_PRE);
    fn.setup();

    CapturingMultiOutputReceiver out = new CapturingMultiOutputReceiver();
    ExistingTimeSeriesMeta missing =
        new ExistingTimeSeriesMeta("V_MISSING", "geoId/06", "", "f1", null, null);
    assertThrows(IllegalStateException.class, () -> fn.processElement(List.of(missing), out));
    assertTrue(out.getOutputs(IncrementalTimeSeriesRollbackDiff.OBS_WRITE_TAG).isEmpty());
  }

  @Test
  public void reconcileModifiedSeries_emitsExactPerDateDiffAndRestoresTimeSeries() {
    byte[] preHash = new byte[] {11, 22, 33};
    DatabaseClient dbClient = mock(DatabaseClient.class);
    ReadContext preReadCtx = mock(ReadContext.class);
    ReadContext nowReadCtx = mock(ReadContext.class);
    when(dbClient.singleUse(TimestampBound.ofReadTimestamp(T_PRE))).thenReturn(preReadCtx);
    when(dbClient.singleUse(TimestampBound.strong())).thenReturn(nowReadCtx);

    Struct tsRow =
        tsStruct(
            "V_MOD",
            "geoId/06",
            "",
            "f1",
            "{\"entity1\":\"geoId/06\"}",
            "{\"p\":1}",
            preHash,
            "2021");
    // T_pre had 2019=5 (deleted at NOW), 2020=10 (unchanged), 2021=20 (corrupted to 99 at NOW)
    ResultSet preObsRs =
        ResultSets.forRows(
            obsStructType(),
            List.of(
                obsStruct("V_MOD", "geoId/06", "", "f1", "2019", "5"),
                obsStruct("V_MOD", "geoId/06", "", "f1", "2020", "10"),
                obsStruct("V_MOD", "geoId/06", "", "f1", "2021", "20")));
    // NOW has 2020=10 (unchanged), 2021=99 (corrupted), 2022=30 (added after T_pre)
    ResultSet nowObsRs =
        ResultSets.forRows(
            obsStructType(),
            List.of(
                obsStruct("V_MOD", "geoId/06", "", "f1", "2020", "10"),
                obsStruct("V_MOD", "geoId/06", "", "f1", "2021", "99"),
                obsStruct("V_MOD", "geoId/06", "", "f1", "2022", "30")));

    when(preReadCtx.read(
            eq("TimeSeries"), any(KeySet.class), any(), eq(SpannerClient.LOW_PRIORITY)))
        .thenReturn(ResultSets.forRows(tsStructType(), List.of(tsRow)));
    when(preReadCtx.read(
            eq("Observation"), any(KeySet.class), any(), eq(SpannerClient.LOW_PRIORITY)))
        .thenReturn(preObsRs);
    when(nowReadCtx.read(
            eq("Observation"), any(KeySet.class), any(), eq(SpannerClient.LOW_PRIORITY)))
        .thenReturn(nowObsRs);

    FakeSpannerClient spanner = new FakeSpannerClient(dbClient);
    IncrementalTimeSeriesRollbackDiff.ReconcileModifiedSeriesFn fn =
        new IncrementalTimeSeriesRollbackDiff.ReconcileModifiedSeriesFn(spanner, T_PRE);
    fn.setup();

    CapturingMultiOutputReceiver out = new CapturingMultiOutputReceiver();
    ExistingTimeSeriesMeta modMeta =
        new ExistingTimeSeriesMeta("V_MOD", "geoId/06", "", "f1", preHash, "2021");
    fn.processElement(List.of(modMeta), out);

    // Step 1: TimeSeries written with NULL content_hash/max_date before Observations reconcile.
    List<Mutation> tsWrites = out.getOutputs(IncrementalTimeSeriesRollbackDiff.TS_WRITE_TAG);
    assertEquals(1, tsWrites.size());
    assertTrue(tsWrites.get(0).asMap().get(TimeSeriesRecord.COL_CONTENT_HASH).isNull());
    assertTrue(tsWrites.get(0).asMap().get(TimeSeriesRecord.COL_MAX_DATE).isNull());

    // Step 3 (deferred): T_pre content_hash and max_date restored after Observation diff commits.
    List<Mutation> tsFinalizes =
        out.getOutputs(IncrementalTimeSeriesRollbackDiff.TS_FINALIZE_HASH_TAG);
    assertEquals(1, tsFinalizes.size());
    assertEquals(
        ByteArray.copyFrom(preHash),
        tsFinalizes.get(0).asMap().get(TimeSeriesRecord.COL_CONTENT_HASH).getBytes());
    assertEquals("2021", tsFinalizes.get(0).asMap().get(TimeSeriesRecord.COL_MAX_DATE).getString());

    // Exactly 2 Observation writes (2019=5 restored, 2021=20 reverted); 2020=10 untouched!
    List<Mutation> obsWrites = out.getOutputs(IncrementalTimeSeriesRollbackDiff.OBS_WRITE_TAG);
    assertEquals(2, obsWrites.size());
    Map<String, String> writtenDates = new HashMap<>();
    for (Mutation m : obsWrites) {
      assertEquals(Mutation.Op.INSERT_OR_UPDATE, m.getOperation());
      writtenDates.put(
          m.asMap().get(ObservationRecord.COL_DATE).getString(),
          m.asMap().get(ObservationRecord.COL_VALUE).getString());
    }
    assertEquals(Map.of("2019", "5", "2021", "20"), writtenDates);

    // Exactly 1 Observation delete (2022 added after T_pre)
    List<Mutation> obsDeletes = out.getOutputs(IncrementalTimeSeriesRollbackDiff.OBS_DELETE_TAG);
    assertEquals(1, obsDeletes.size());
    assertEquals(Mutation.Op.DELETE, obsDeletes.get(0).getOperation());
    assertEquals(
        KeySet.singleKey(Key.of("V_MOD", "geoId/06", "", "f1", "2022")),
        obsDeletes.get(0).getKeySet());
  }

  @Test
  public void reconcileModifiedSeries_identicalObservations_emitsZeroObservationMutations() {
    DatabaseClient dbClient = mock(DatabaseClient.class);
    ReadContext preReadCtx = mock(ReadContext.class);
    ReadContext nowReadCtx = mock(ReadContext.class);
    when(dbClient.singleUse(TimestampBound.ofReadTimestamp(T_PRE))).thenReturn(preReadCtx);
    when(dbClient.singleUse(TimestampBound.strong())).thenReturn(nowReadCtx);

    Struct tsRow =
        tsStruct(
            "V_LEG", "geoId/06", "", "f1", "{\"entity1\":\"geoId/06\"}", "{\"p\":1}", null, null);
    when(preReadCtx.read(
            eq("TimeSeries"), any(KeySet.class), any(), eq(SpannerClient.LOW_PRIORITY)))
        .thenReturn(ResultSets.forRows(tsStructType(), List.of(tsRow)));
    when(preReadCtx.read(
            eq("Observation"), any(KeySet.class), any(), eq(SpannerClient.LOW_PRIORITY)))
        .thenReturn(
            ResultSets.forRows(
                obsStructType(), List.of(obsStruct("V_LEG", "geoId/06", "", "f1", "2020", "10"))));
    when(nowReadCtx.read(
            eq("Observation"), any(KeySet.class), any(), eq(SpannerClient.LOW_PRIORITY)))
        .thenReturn(
            ResultSets.forRows(
                obsStructType(), List.of(obsStruct("V_LEG", "geoId/06", "", "f1", "2020", "10"))));

    FakeSpannerClient spanner = new FakeSpannerClient(dbClient);
    IncrementalTimeSeriesRollbackDiff.ReconcileModifiedSeriesFn fn =
        new IncrementalTimeSeriesRollbackDiff.ReconcileModifiedSeriesFn(spanner, T_PRE);
    fn.setup();

    CapturingMultiOutputReceiver out = new CapturingMultiOutputReceiver();
    fn.processElement(
        List.of(new ExistingTimeSeriesMeta("V_LEG", "geoId/06", "", "f1", null, null)), out);

    assertEquals(1, out.getOutputs(IncrementalTimeSeriesRollbackDiff.TS_WRITE_TAG).size());
    assertTrue(out.getOutputs(IncrementalTimeSeriesRollbackDiff.OBS_WRITE_TAG).isEmpty());
    assertTrue(out.getOutputs(IncrementalTimeSeriesRollbackDiff.OBS_DELETE_TAG).isEmpty());
    assertTrue(out.getOutputs(IncrementalTimeSeriesRollbackDiff.TS_FINALIZE_HASH_TAG).isEmpty());
  }

  @Test
  public void reconcileModifiedSeries_missingSnapshot_throwsIllegalState() {
    DatabaseClient dbClient = mock(DatabaseClient.class);
    ReadContext preReadCtx = mock(ReadContext.class);
    ReadContext nowReadCtx = mock(ReadContext.class);
    when(dbClient.singleUse(TimestampBound.ofReadTimestamp(T_PRE))).thenReturn(preReadCtx);
    when(dbClient.singleUse(TimestampBound.strong())).thenReturn(nowReadCtx);
    when(preReadCtx.read(
            eq("TimeSeries"), any(KeySet.class), any(), eq(SpannerClient.LOW_PRIORITY)))
        .thenReturn(ResultSets.forRows(tsStructType(), List.of()));
    when(preReadCtx.read(
            eq("Observation"), any(KeySet.class), any(), eq(SpannerClient.LOW_PRIORITY)))
        .thenReturn(ResultSets.forRows(obsStructType(), List.of()));
    when(nowReadCtx.read(
            eq("Observation"), any(KeySet.class), any(), eq(SpannerClient.LOW_PRIORITY)))
        .thenReturn(ResultSets.forRows(obsStructType(), List.of()));

    FakeSpannerClient spanner = new FakeSpannerClient(dbClient);
    IncrementalTimeSeriesRollbackDiff.ReconcileModifiedSeriesFn fn =
        new IncrementalTimeSeriesRollbackDiff.ReconcileModifiedSeriesFn(spanner, T_PRE);
    fn.setup();

    CapturingMultiOutputReceiver out = new CapturingMultiOutputReceiver();
    ExistingTimeSeriesMeta missing =
        new ExistingTimeSeriesMeta("V_MISSING", "geoId/06", "", "f1", null, null);
    assertThrows(IllegalStateException.class, () -> fn.processElement(List.of(missing), out));
  }

  @Test
  public void diffEdges_handlesAllThreeCases() {
    SpannerClient spanner = testSpannerClient();

    EdgeRecord unchanged = new EdgeRecord("s1", "typeOf", "Place", "dc/base/Test");
    EdgeRecord deletedAfterTPre = new EdgeRecord("s2", "typeOf", "State", "dc/base/Test");
    EdgeRecord addedAfterTPre = new EdgeRecord("s3", "typeOf", "Dirty", "dc/base/Test");

    KvCoder<String, EdgeRecord> coder =
        KvCoder.of(StringUtf8Coder.of(), SerializableCoder.of(EdgeRecord.class));

    PCollection<KV<String, EdgeRecord>> preEdges =
        pipeline.apply(
            "PreEdges",
            Create.of(
                    KV.of(IncrementalEdgeRollbackDiff.edgeKey(unchanged), unchanged),
                    KV.of(IncrementalEdgeRollbackDiff.edgeKey(deletedAfterTPre), deletedAfterTPre))
                .withCoder(coder));

    PCollection<KV<String, EdgeRecord>> nowEdges =
        pipeline.apply(
            "NowEdges",
            Create.of(
                    KV.of(IncrementalEdgeRollbackDiff.edgeKey(unchanged), unchanged),
                    KV.of(IncrementalEdgeRollbackDiff.edgeKey(addedAfterTPre), addedAfterTPre))
                .withCoder(coder));

    PCollectionTuple diff = IncrementalEdgeRollbackDiff.diffEdges(spanner, preEdges, nowEdges);

    // Unchanged edge produces 0 mutations; only deletedAfterTPre is restored
    PAssert.that(diff.get(IncrementalEdgeRollbackDiff.EDGE_RESTORE_TAG))
        .containsInAnyOrder(deletedAfterTPre.toMutation("Edge"));

    // Only addedAfterTPre is deleted
    PAssert.that(diff.get(IncrementalEdgeRollbackDiff.EDGE_DELETE_TAG))
        .satisfies(
            muts -> {
              List<Mutation> list = new ArrayList<>();
              muts.forEach(list::add);
              assertEquals(1, list.size());
              Mutation m = list.get(0);
              assertEquals(Mutation.Op.DELETE, m.getOperation());
              assertEquals("Edge", m.getTable());
              assertEquals(
                  KeySet.singleKey(Key.of("s3", "typeOf", "Dirty", "dc/base/Test")),
                  m.getKeySet());
              return null;
            });

    PipelineResult runResult = pipeline.run();
    runResult.waitUntilFinish();

    assertEquals(
        1L, counterValue(runResult, IncrementalEdgeRollbackDiff.class, "rollback_edge_unchanged"));
    assertEquals(
        1L, counterValue(runResult, IncrementalEdgeRollbackDiff.class, "rollback_edge_restored"));
    assertEquals(
        1L, counterValue(runResult, IncrementalEdgeRollbackDiff.class, "rollback_edge_deleted"));
  }

  @Test
  public void reconcileNodes_skipsUnchangedAndReconcilesModifiedAndDeleted() {
    DatabaseClient dbClient = mock(DatabaseClient.class);
    ReadContext preReadCtx = mock(ReadContext.class);
    ReadContext nowReadCtx = mock(ReadContext.class);
    when(dbClient.singleUse(TimestampBound.ofReadTimestamp(T_PRE))).thenReturn(preReadCtx);
    when(dbClient.singleUse(TimestampBound.strong())).thenReturn(nowReadCtx);

    Struct unchangedPre = nodeStruct("n_same", "California", List.of("State"), null, null);
    Struct unchangedNow = nodeStruct("n_same", "California", List.of("State"), null, null);
    Struct modifiedPre = nodeStruct("n_mod", "Texas", List.of("State"), null, null);
    Struct modifiedNow = nodeStruct("n_mod", "Corrupted Texas", List.of("Bad"), null, null);
    Struct addedNow = nodeStruct("n_new", "Dirty Node", List.of("Place"), null, null);

    when(preReadCtx.read(eq("Node"), any(KeySet.class), any(), eq(SpannerClient.LOW_PRIORITY)))
        .thenReturn(ResultSets.forRows(nodeStructType(), List.of(unchangedPre, modifiedPre)));
    when(nowReadCtx.read(eq("Node"), any(KeySet.class), any(), eq(SpannerClient.LOW_PRIORITY)))
        .thenReturn(
            ResultSets.forRows(nodeStructType(), List.of(unchangedNow, modifiedNow, addedNow)));

    FakeSpannerClient spanner = new FakeSpannerClient(dbClient);
    ReconcileNodesFn fn = new ReconcileNodesFn(spanner, T_PRE, /* skipUnchanged= */ true);
    fn.setup();

    CapturingMultiOutputReceiver out = new CapturingMultiOutputReceiver();
    fn.processElement(List.of("n_same", "n_mod", "n_new"), out);

    // n_same skipped; only n_mod restored
    List<Mutation> restores = out.getOutputs(ReconcileNodesFn.RESTORE_NODES_TAG);
    assertEquals(1, restores.size());
    assertEquals("n_mod", restores.get(0).asMap().get(NodeRecord.COL_SUBJECT_ID).getString());
    assertEquals("Texas", restores.get(0).asMap().get(NodeRecord.COL_NAME).getString());

    // Only n_mod forwarded to embedding reconciliation
    List<List<String>> restoredIdBatches = out.getOutputs(ReconcileNodesFn.RESTORED_NODE_IDS_TAG);
    assertEquals(1, restoredIdBatches.size());
    assertEquals(List.of("n_mod"), restoredIdBatches.get(0));

    // Only n_new deleted
    List<Mutation> deletes = out.getOutputs(ReconcileNodesFn.DELETE_NODES_TAG);
    assertEquals(1, deletes.size());
    assertEquals(Mutation.Op.DELETE, deletes.get(0).getOperation());
    assertEquals(KeySet.singleKey(Key.of("n_new")), deletes.get(0).getKeySet());
  }

  @Test
  public void reconcileNodes_missingAtNowAndLegacyMode_restoresNodes() {
    DatabaseClient dbClient = mock(DatabaseClient.class);
    ReadContext preReadCtx = mock(ReadContext.class);
    ReadContext nowReadCtx = mock(ReadContext.class);
    when(dbClient.singleUse(TimestampBound.ofReadTimestamp(T_PRE))).thenReturn(preReadCtx);
    when(dbClient.singleUse(TimestampBound.strong())).thenReturn(nowReadCtx);

    Struct preNode = nodeStruct("n_1", "Oregon", List.of("State"), null, null);
    when(preReadCtx.read(eq("Node"), any(KeySet.class), any(), eq(SpannerClient.LOW_PRIORITY)))
        .thenReturn(ResultSets.forRows(nodeStructType(), List.of(preNode)));
    // Missing at NOW -> preNode.equals(null) is false, so it is restored even with
    // skipUnchanged=true
    when(nowReadCtx.read(eq("Node"), any(KeySet.class), any(), eq(SpannerClient.LOW_PRIORITY)))
        .thenReturn(ResultSets.forRows(nodeStructType(), List.of()));

    FakeSpannerClient spanner = new FakeSpannerClient(dbClient);
    ReconcileNodesFn skipFn = new ReconcileNodesFn(spanner, T_PRE, /* skipUnchanged= */ true);
    skipFn.setup();
    CapturingMultiOutputReceiver skipOut = new CapturingMultiOutputReceiver();
    skipFn.processElement(List.of("n_1"), skipOut);
    assertEquals(1, skipOut.getOutputs(ReconcileNodesFn.RESTORE_NODES_TAG).size());

    // Legacy mode (skipUnchanged=false) restores even when NOW matches T_pre
    when(preReadCtx.read(eq("Node"), any(KeySet.class), any(), eq(SpannerClient.LOW_PRIORITY)))
        .thenReturn(ResultSets.forRows(nodeStructType(), List.of(preNode)));
    ReconcileNodesFn legacyFn = new ReconcileNodesFn(spanner, T_PRE, /* skipUnchanged= */ false);
    legacyFn.setup();
    CapturingMultiOutputReceiver legacyOut = new CapturingMultiOutputReceiver();
    legacyFn.processElement(List.of("n_1"), legacyOut);
    assertEquals(1, legacyOut.getOutputs(ReconcileNodesFn.RESTORE_NODES_TAG).size());
  }

  @Test
  public void diffLinkedEdges_handlesAllThreeCases() {
    LinkedEdgeRecord unchanged =
        new LinkedEdgeRecord("containedInPlace", "country/USA", "State", "geoId/06", "dc/base/P");
    LinkedEdgeRecord deletedAfterTPre =
        new LinkedEdgeRecord("containedInPlace", "country/USA", "State", "geoId/48", "dc/base/P");
    LinkedEdgeRecord addedAfterTPre =
        new LinkedEdgeRecord("containedInPlace", "country/USA", "State", "geoId/99", "dc/base/P");

    KvCoder<String, LinkedEdgeRecord> coder =
        KvCoder.of(StringUtf8Coder.of(), SerializableCoder.of(LinkedEdgeRecord.class));

    PCollection<KV<String, LinkedEdgeRecord>> preRows =
        pipeline.apply(
            "PreLinkedEdges",
            Create.of(
                    KV.of(SpannerRollbackPipeline.linkedEdgeKey(unchanged), unchanged),
                    KV.of(
                        SpannerRollbackPipeline.linkedEdgeKey(deletedAfterTPre), deletedAfterTPre))
                .withCoder(coder));

    PCollection<KV<String, LinkedEdgeRecord>> nowRows =
        pipeline.apply(
            "NowLinkedEdges",
            Create.of(
                    KV.of(SpannerRollbackPipeline.linkedEdgeKey(unchanged), unchanged),
                    KV.of(SpannerRollbackPipeline.linkedEdgeKey(addedAfterTPre), addedAfterTPre))
                .withCoder(coder));

    PCollectionTuple diff = SpannerRollbackPipeline.diffLinkedEdges(preRows, nowRows);

    PAssert.that(diff.get(SpannerRollbackPipeline.LINKED_EDGE_RESTORE_TAG))
        .containsInAnyOrder(deletedAfterTPre.toMutation("LinkedEdge"));

    PAssert.that(diff.get(SpannerRollbackPipeline.LINKED_EDGE_DELETE_TAG))
        .satisfies(
            muts -> {
              List<Mutation> list = new ArrayList<>();
              muts.forEach(list::add);
              assertEquals(1, list.size());
              Mutation m = list.get(0);
              assertEquals(Mutation.Op.DELETE, m.getOperation());
              assertEquals("LinkedEdge", m.getTable());
              assertEquals(
                  KeySet.singleKey(
                      Key.of("containedInPlace", "country/USA", "State", "geoId/99", "dc/base/P")),
                  m.getKeySet());
              return null;
            });

    PipelineResult runResult = pipeline.run();
    runResult.waitUntilFinish();

    assertEquals(
        1L,
        counterValue(runResult, SpannerRollbackPipeline.class, "rollback_linked_edge_unchanged"));
    assertEquals(
        1L,
        counterValue(runResult, SpannerRollbackPipeline.class, "rollback_linked_edge_restored"));
    assertEquals(
        1L, counterValue(runResult, SpannerRollbackPipeline.class, "rollback_linked_edge_deleted"));
  }

  @Test
  public void diffKeyValueStore_handlesAllFourCases() {
    KeyValueStoreRecord unchanged =
        new KeyValueStoreRecord("ProvenanceSummary", "k_same", "dc/base/P", "{\"n\":1}");
    KeyValueStoreRecord modifiedPre =
        new KeyValueStoreRecord("ProvenanceSummary", "k_mod", "dc/base/P", "{\"n\":10}");
    KeyValueStoreRecord modifiedNow =
        new KeyValueStoreRecord("ProvenanceSummary", "k_mod", "dc/base/P", "{\"n\":999}");
    KeyValueStoreRecord deletedPre =
        new KeyValueStoreRecord("ProvenanceSummary", "k_del", "dc/base/P", "{\"n\":2}");
    KeyValueStoreRecord addedNow =
        new KeyValueStoreRecord("ProvenanceSummary", "k_add", "dc/base/P", "{\"n\":3}");

    KvCoder<String, KeyValueStoreRecord> coder =
        KvCoder.of(StringUtf8Coder.of(), SerializableCoder.of(KeyValueStoreRecord.class));

    PCollection<KV<String, KeyValueStoreRecord>> preRows =
        pipeline.apply(
            "PreKv",
            Create.of(
                    KV.of(SpannerRollbackPipeline.kvStoreKey(unchanged), unchanged),
                    KV.of(SpannerRollbackPipeline.kvStoreKey(modifiedPre), modifiedPre),
                    KV.of(SpannerRollbackPipeline.kvStoreKey(deletedPre), deletedPre))
                .withCoder(coder));

    PCollection<KV<String, KeyValueStoreRecord>> nowRows =
        pipeline.apply(
            "NowKv",
            Create.of(
                    KV.of(SpannerRollbackPipeline.kvStoreKey(unchanged), unchanged),
                    KV.of(SpannerRollbackPipeline.kvStoreKey(modifiedNow), modifiedNow),
                    KV.of(SpannerRollbackPipeline.kvStoreKey(addedNow), addedNow))
                .withCoder(coder));

    PCollectionTuple diff = SpannerRollbackPipeline.diffKeyValueStore(preRows, nowRows);

    PAssert.that(diff.get(SpannerRollbackPipeline.KV_RESTORE_TAG))
        .containsInAnyOrder(
            modifiedPre.toMutation("KeyValueStore"), deletedPre.toMutation("KeyValueStore"));

    PAssert.that(diff.get(SpannerRollbackPipeline.KV_DELETE_TAG))
        .satisfies(
            muts -> {
              List<Mutation> list = new ArrayList<>();
              muts.forEach(list::add);
              assertEquals(1, list.size());
              Mutation m = list.get(0);
              assertEquals(Mutation.Op.DELETE, m.getOperation());
              assertEquals("KeyValueStore", m.getTable());
              assertEquals(
                  KeySet.singleKey(Key.of("ProvenanceSummary", "k_add", "dc/base/P")),
                  m.getKeySet());
              return null;
            });

    PipelineResult runResult = pipeline.run();
    runResult.waitUntilFinish();

    assertEquals(
        1L, counterValue(runResult, SpannerRollbackPipeline.class, "rollback_kv_unchanged"));
    assertEquals(
        2L, counterValue(runResult, SpannerRollbackPipeline.class, "rollback_kv_restored"));
    assertEquals(1L, counterValue(runResult, SpannerRollbackPipeline.class, "rollback_kv_deleted"));
  }

  @Test
  public void buildPipeline_incrementalMode_skipsPartitionedDeleteAndBuildsDiffDag() {
    Set<String> transformNames = runIncrementalDag(/* includeLinkedEdge= */ true);

    // Must NOT contain any SpannerPartitionedDeleteFn steps
    for (String name : transformNames) {
      assertFalse(
          "Incremental rollback must skip SpannerPartitionedDeleteFn, found: " + name,
          name.contains("ExecuteDeleteProvs-"));
    }

    // Must contain incremental TimeSeries (with deferred hash finalize), Edge, LinkedEdge, KV, and
    // Node reconciliation stages
    for (String expected :
        List.of(
            "ReadPreTimeSeriesMeta",
            "ReadNowTimeSeriesMeta",
            "ClassifyRollbackTimeSeries",
            "RestoreDeletedSeries",
            "ReconcileModifiedSeries",
            "WaitOnObsWritesForTsFinalize",
            "WaitOnObsDeletesForTsFinalize",
            "FinalizeIncrementalRollbackTimeSeriesHash",
            "ReadPreEdges",
            "ReadNowEdges",
            "DiffRollbackEdges",
            "DiffRollbackLinkedEdges",
            "DiffRollbackKeyValueStore",
            "ReadModifiedSubjectIdsAtHead",
            "ReconcileNodeBatches")) {
      assertTrue(
          "Expected transform '" + expected + "' in incremental rollback DAG",
          transformNames.stream().anyMatch(n -> n.contains(expected)));
    }
  }

  @Test
  public void buildPipeline_incrementalMode_withoutLinkedEdge_omitsLinkedEdgeTransforms() {
    Set<String> transformNames = runIncrementalDag(/* includeLinkedEdge= */ false);

    assertFalse(transformNames.stream().anyMatch(n -> n.contains("LinkedEdge")));
    assertTrue(transformNames.stream().anyMatch(n -> n.contains("DiffRollbackKeyValueStore")));
    assertTrue(
        transformNames.stream()
            .anyMatch(n -> n.contains("FinalizeIncrementalRollbackTimeSeriesHash")));
  }

  private static Set<String> runIncrementalDag(boolean includeLinkedEdge) {
    RollbackPipelineOptions options = PipelineOptionsFactory.as(RollbackPipelineOptions.class);
    options.setRollbackTimestamp("2026-01-01T00:00:00Z");
    options.setImportList("[{\"importName\": \"CensusACS5YearSurvey\"}]");
    options.setIsBaseDc(true);
    options.setIncrementalRollback(true);
    options.setUseDataBoost(true);

    SpannerClient stubClient =
        new SpannerClient(
            SpannerClient.builder()
                .gcpProjectId("test-project")
                .spannerInstanceId("test-instance")
                .spannerDatabaseId("test-db")) {
          @Override
          public boolean tableExists(String tableName) {
            return includeLinkedEdge;
          }
        };

    Pipeline dagPipeline = Pipeline.create(options);
    SpannerRollbackPipeline.buildPipeline(dagPipeline, options, stubClient);

    Set<String> transformNames = new HashSet<>();
    dagPipeline.traverseTopologically(
        new Pipeline.PipelineVisitor.Defaults() {
          @Override
          public CompositeBehavior enterCompositeTransform(TransformHierarchy.Node node) {
            if (node.getFullName() != null) {
              transformNames.add(node.getFullName());
            }
            return CompositeBehavior.ENTER_TRANSFORM;
          }

          @Override
          public void visitPrimitiveTransform(TransformHierarchy.Node node) {
            if (node.getFullName() != null) {
              transformNames.add(node.getFullName());
            }
          }
        });
    return transformNames;
  }

  private static Type tsStructType() {
    return Type.struct(
        Type.StructField.of(TimeSeriesRecord.COL_VARIABLE_MEASURED, Type.string()),
        Type.StructField.of(TimeSeriesRecord.COL_ENTITY1, Type.string()),
        Type.StructField.of(TimeSeriesRecord.COL_EXTRA_ENTITIES_ID, Type.string()),
        Type.StructField.of(TimeSeriesRecord.COL_FACET_ID, Type.string()),
        Type.StructField.of(TimeSeriesRecord.COL_ENTITIES, Type.json()),
        Type.StructField.of(TimeSeriesRecord.COL_FACET, Type.json()),
        Type.StructField.of(TimeSeriesRecord.COL_CONTENT_HASH, Type.bytes()),
        Type.StructField.of(TimeSeriesRecord.COL_MAX_DATE, Type.string()));
  }

  private static Struct tsStruct(
      String var,
      String entity1,
      String extra,
      String facetId,
      String entitiesJson,
      String facetJson,
      byte[] contentHash,
      String maxDate) {
    return Struct.newBuilder()
        .set(TimeSeriesRecord.COL_VARIABLE_MEASURED)
        .to(var)
        .set(TimeSeriesRecord.COL_ENTITY1)
        .to(entity1)
        .set(TimeSeriesRecord.COL_EXTRA_ENTITIES_ID)
        .to(extra)
        .set(TimeSeriesRecord.COL_FACET_ID)
        .to(facetId)
        .set(TimeSeriesRecord.COL_ENTITIES)
        .to(Value.json(entitiesJson))
        .set(TimeSeriesRecord.COL_FACET)
        .to(Value.json(facetJson))
        .set(TimeSeriesRecord.COL_CONTENT_HASH)
        .to(contentHash != null ? ByteArray.copyFrom(contentHash) : null)
        .set(TimeSeriesRecord.COL_MAX_DATE)
        .to(maxDate)
        .build();
  }

  private static Type obsStructType() {
    return Type.struct(
        Type.StructField.of(ObservationRecord.COL_VARIABLE_MEASURED, Type.string()),
        Type.StructField.of(ObservationRecord.COL_ENTITY1, Type.string()),
        Type.StructField.of(ObservationRecord.COL_EXTRA_ENTITIES_ID, Type.string()),
        Type.StructField.of(ObservationRecord.COL_FACET_ID, Type.string()),
        Type.StructField.of(ObservationRecord.COL_DATE, Type.string()),
        Type.StructField.of(ObservationRecord.COL_VALUE, Type.string()));
  }

  private static Struct obsStruct(
      String var, String entity1, String extra, String facetId, String date, String value) {
    return Struct.newBuilder()
        .set(ObservationRecord.COL_VARIABLE_MEASURED)
        .to(var)
        .set(ObservationRecord.COL_ENTITY1)
        .to(entity1)
        .set(ObservationRecord.COL_EXTRA_ENTITIES_ID)
        .to(extra)
        .set(ObservationRecord.COL_FACET_ID)
        .to(facetId)
        .set(ObservationRecord.COL_DATE)
        .to(date)
        .set(ObservationRecord.COL_VALUE)
        .to(value)
        .build();
  }

  private static Type nodeStructType() {
    return Type.struct(
        Type.StructField.of(NodeRecord.COL_SUBJECT_ID, Type.string()),
        Type.StructField.of(NodeRecord.COL_NAME, Type.string()),
        Type.StructField.of(NodeRecord.COL_TYPES, Type.array(Type.string())),
        Type.StructField.of(NodeRecord.COL_VALUE, Type.string()),
        Type.StructField.of(NodeRecord.COL_BYTES, Type.bytes()));
  }

  private static Struct nodeStruct(
      String subjectId, String name, List<String> types, String value, ByteArray bytes) {
    return Struct.newBuilder()
        .set(NodeRecord.COL_SUBJECT_ID)
        .to(subjectId)
        .set(NodeRecord.COL_NAME)
        .to(name)
        .set(NodeRecord.COL_TYPES)
        .toStringArray(types)
        .set(NodeRecord.COL_VALUE)
        .to(value)
        .set(NodeRecord.COL_BYTES)
        .to(bytes)
        .build();
  }

  private static final class CapturingMultiOutputReceiver implements MultiOutputReceiver {
    private final Map<TupleTag<?>, List<Object>> outputs = new HashMap<>();

    @Override
    @SuppressWarnings("unchecked")
    public <T> OutputReceiver<T> get(TupleTag<T> tag) {
      return new OutputReceiver<T>() {
        @Override
        public OutputBuilder<T> builder(T value) {
          throw new UnsupportedOperationException();
        }

        @Override
        public void output(T output) {
          outputs.computeIfAbsent(tag, k -> new ArrayList<>()).add(output);
        }

        @Override
        public void outputWithTimestamp(T output, Instant timestamp) {
          output(output);
        }
      };
    }

    @Override
    public <T> OutputReceiver<Row> getRowReceiver(TupleTag<T> tag) {
      throw new UnsupportedOperationException();
    }

    @SuppressWarnings("unchecked")
    <T> List<T> getOutputs(TupleTag<T> tag) {
      return (List<T>) outputs.getOrDefault(tag, List.of());
    }
  }

  private static final class FakeSpannerClient extends SpannerClient {
    private final transient DatabaseClient dbClient;

    FakeSpannerClient(DatabaseClient dbClient) {
      super(
          SpannerClient.builder()
              .gcpProjectId("test-project")
              .spannerInstanceId("test-instance")
              .spannerDatabaseId("test-db"));
      this.dbClient = dbClient;
    }

    @Override
    public Spanner createSpanner() {
      return mock(Spanner.class);
    }

    @Override
    public DatabaseClient getDatabaseClient(Spanner spanner) {
      return dbClient;
    }
  }
}
