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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.google.cloud.spanner.Mutation;
import java.util.List;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.datacommons.ingestion.data.DateValue;
import org.datacommons.ingestion.data.Edge;
import org.datacommons.ingestion.spanner.SpannerClient;
import org.datacommons.ingestion.spanner.model.EdgeRecord;
import org.datacommons.ingestion.spanner.model.TimeSeriesRecord;
import org.junit.Rule;
import org.junit.Test;

public class IncrementalDiffTest {
  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  private static SpannerClient testSpannerClient() {
    return SpannerClient.builder()
        .gcpProjectId("test-project")
        .spannerInstanceId("test-instance")
        .spannerDatabaseId("test-db")
        .build();
  }

  private static TimeSeriesRecord tsRecord(String var, String extra, String facetId) {
    return new TimeSeriesRecord(
        var, extra, facetId, "{\"entity1\":\"geoId/06\"}", "{\"provenance\":\"p1\"}");
  }

  @Test
  public void contentHash_isOrderIndependentAndDeterministic() {
    List<DateValue> a =
        TimeSeriesContentHash.sortAndDedupe(
            List.of(new DateValue("2022", "30"), new DateValue("2020", "10"), new DateValue("2021", "20")));
    List<DateValue> b =
        TimeSeriesContentHash.sortAndDedupe(
            List.of(new DateValue("2020", "10"), new DateValue("2021", "20"), new DateValue("2022", "30")));
    assertArrayEquals(
        TimeSeriesContentHash.computeHash("{\"entity1\":\"e1\"}", "{\"provenance\":\"p\"}", a),
        TimeSeriesContentHash.computeHash("{\"entity1\":\"e1\"}", "{\"provenance\":\"p\"}", b));
    assertEquals("2022", TimeSeriesContentHash.computeMaxDate(a));
  }

  @Test
  public void appendOnlyMatch_detectsPureAppendAndRejectsHistoricalEdit() {
    String entities = "{\"entity1\":\"geoId/06\"}";
    String facet = "{\"provenance\":\"p1\"}";
    List<DateValue> oldObs =
        TimeSeriesContentHash.sortAndDedupe(
            List.of(new DateValue("2020", "10"), new DateValue("2021", "20")));
    byte[] oldHash = TimeSeriesContentHash.computeHash(entities, facet, oldObs);
    String oldMaxDate = TimeSeriesContentHash.computeMaxDate(oldObs);

    // Pure append of 2022
    List<DateValue> appended =
        TimeSeriesContentHash.sortAndDedupe(
            List.of(
                new DateValue("2020", "10"),
                new DateValue("2021", "20"),
                new DateValue("2022", "30")));
    assertTrue(
        TimeSeriesContentHash.isAppendOnlyMatch(entities, facet, appended, oldHash, oldMaxDate));
    assertEquals(
        List.of(new DateValue("2022", "30")),
        TimeSeriesContentHash.tailAfter(appended, oldMaxDate));

    // Historical revision of 2020 + append of 2022 -> must NOT match append-only
    List<DateValue> revised =
        TimeSeriesContentHash.sortAndDedupe(
            List.of(
                new DateValue("2020", "99"),
                new DateValue("2021", "20"),
                new DateValue("2022", "30")));
    assertFalse(
        TimeSeriesContentHash.isAppendOnlyMatch(entities, facet, revised, oldHash, oldMaxDate));
  }

  @Test
  public void classifySeries_handlesAllFiveCases() {
    SpannerClient spanner = testSpannerClient();

    // Case 1: Unchanged
    NewTimeSeriesBundle unchangedNew =
        new NewTimeSeriesBundle(
            tsRecord("V_UNCHANGED", "", "f1"), "geoId/06", List.of(new DateValue("2020", "10")));
    ExistingTimeSeriesMeta unchangedOld =
        new ExistingTimeSeriesMeta(
            "V_UNCHANGED",
            "geoId/06",
            "",
            "f1",
            unchangedNew.getContentHash(),
            unchangedNew.getMaxDate());

    // Case 2: Append-only (+2021)
    NewTimeSeriesBundle oldForAppend =
        new NewTimeSeriesBundle(
            tsRecord("V_APPEND", "", "f1"), "geoId/06", List.of(new DateValue("2020", "10")));
    NewTimeSeriesBundle appendNew =
        new NewTimeSeriesBundle(
            tsRecord("V_APPEND", "", "f1"),
            "geoId/06",
            List.of(new DateValue("2020", "10"), new DateValue("2021", "20")));
    ExistingTimeSeriesMeta appendOld =
        new ExistingTimeSeriesMeta(
            "V_APPEND",
            "geoId/06",
            "",
            "f1",
            oldForAppend.getContentHash(),
            oldForAppend.getMaxDate());

    // Case 3: Historical revision (2020 changed from 10 -> 99)
    NewTimeSeriesBundle oldForRevised =
        new NewTimeSeriesBundle(
            tsRecord("V_REVISED", "", "f1"), "geoId/06", List.of(new DateValue("2020", "10")));
    NewTimeSeriesBundle revisedNew =
        new NewTimeSeriesBundle(
            tsRecord("V_REVISED", "", "f1"), "geoId/06", List.of(new DateValue("2020", "99")));
    ExistingTimeSeriesMeta revisedOld =
        new ExistingTimeSeriesMeta(
            "V_REVISED",
            "geoId/06",
            "",
            "f1",
            oldForRevised.getContentHash(),
            oldForRevised.getMaxDate());

    // Case 4: New series
    NewTimeSeriesBundle brandNew =
        new NewTimeSeriesBundle(
            tsRecord("V_NEW", "", "f1"),
            "geoId/06",
            List.of(new DateValue("2020", "5"), new DateValue("2021", "6")));

    // Case 5: Deleted series
    ExistingTimeSeriesMeta deletedOld =
        new ExistingTimeSeriesMeta("V_DELETED", "geoId/06", "", "f1", new byte[16], "2020");

    PCollection<KV<String, NewTimeSeriesBundle>> newPColl =
        pipeline.apply(
            "NewBundles",
            Create.of(
                    KV.of(unchangedNew.compositeKey(), unchangedNew),
                    KV.of(appendNew.compositeKey(), appendNew),
                    KV.of(revisedNew.compositeKey(), revisedNew),
                    KV.of(brandNew.compositeKey(), brandNew))
                .withCoder(
                    KvCoder.of(StringUtf8Coder.of(), SerializableCoder.of(NewTimeSeriesBundle.class))));

    PCollection<KV<String, ExistingTimeSeriesMeta>> oldPColl =
        pipeline.apply(
            "OldMeta",
            Create.of(
                    KV.of(unchangedOld.compositeKey(), unchangedOld),
                    KV.of(appendOld.compositeKey(), appendOld),
                    KV.of(revisedOld.compositeKey(), revisedOld),
                    KV.of(deletedOld.compositeKey(), deletedOld))
                .withCoder(
                    KvCoder.of(
                        StringUtf8Coder.of(), SerializableCoder.of(ExistingTimeSeriesMeta.class))));

    PCollectionTuple result =
        IncrementalTimeSeriesDiff.classifySeries("test", spanner, newPColl, oldPColl);

    // TS writes: V_APPEND + V_NEW = 2 (V_UNCHANGED skipped, V_REVISED routed to REVISED_SERIES_TAG)
    PAssert.that(result.get(IncrementalTimeSeriesDiff.TS_WRITE_TAG))
        .satisfies(
            muts -> {
              int count = 0;
              for (Mutation m : muts) {
                count++;
                assertEquals(Mutation.Op.INSERT_OR_UPDATE, m.getOperation());
              }
              assertEquals(2, count);
              return null;
            });

    // Obs writes: 1 tail date for V_APPEND ("2021") + 2 dates for V_NEW = 3
    PAssert.that(result.get(IncrementalTimeSeriesDiff.OBS_WRITE_TAG))
        .satisfies(
            muts -> {
              int count = 0;
              for (Mutation m : muts) {
                count++;
                assertEquals(Mutation.Op.INSERT_OR_UPDATE, m.getOperation());
              }
              assertEquals(3, count);
              return null;
            });

    // Revised series: only V_REVISED
    PAssert.that(result.get(IncrementalTimeSeriesDiff.REVISED_SERIES_TAG))
        .satisfies(
            bundles -> {
              int count = 0;
              for (NewTimeSeriesBundle b : bundles) {
                count++;
                assertEquals("V_REVISED", b.getRecord().variableMeasured());
              }
              assertEquals(1, count);
              return null;
            });

    // Deleted series: only V_DELETED
    PAssert.that(result.get(IncrementalTimeSeriesDiff.TS_DELETE_TAG))
        .satisfies(
            muts -> {
              int count = 0;
              for (Mutation m : muts) {
                count++;
                assertEquals(Mutation.Op.DELETE, m.getOperation());
              }
              assertEquals(1, count);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }

  @Test
  public void diffEdges_writesOnlyNewAndDeletesOnlyRemoved() {
    SpannerClient spanner = testSpannerClient();
    Edge keep =
        Edge.builder().subjectId("s1").predicate("p").objectId("o1").provenance("prov").build();
    Edge added =
        Edge.builder().subjectId("s1").predicate("p").objectId("o2").provenance("prov").build();
    EdgeRecord keepOld = new EdgeRecord("s1", "p", "o1", "prov");
    EdgeRecord removedOld = new EdgeRecord("s1", "p", "o3", "prov");

    PCollection<KV<String, Edge>> newEdges =
        pipeline.apply(
            "NewEdges",
            Create.of(
                    KV.of(IncrementalEdgeDiff.edgeKey("s1", "p", "o1"), keep),
                    KV.of(IncrementalEdgeDiff.edgeKey("s1", "p", "o2"), added))
                .withCoder(KvCoder.of(StringUtf8Coder.of(), Edge.getCoder())));
    PCollection<KV<String, EdgeRecord>> oldEdges =
        pipeline.apply(
            "OldEdges",
            Create.of(
                    KV.of(IncrementalEdgeDiff.edgeKey("s1", "p", "o1"), keepOld),
                    KV.of(IncrementalEdgeDiff.edgeKey("s1", "p", "o3"), removedOld))
                .withCoder(KvCoder.of(StringUtf8Coder.of(), SerializableCoder.of(EdgeRecord.class))));

    PCollectionTuple diff = IncrementalEdgeDiff.diffEdges("test", spanner, newEdges, oldEdges);

    PAssert.that(diff.get(IncrementalEdgeDiff.WRITE_EDGE_TAG))
        .containsInAnyOrder(spanner.toEdgeMutation(added));
    PAssert.that(diff.get(IncrementalEdgeDiff.DELETE_EDGE_TAG))
        .satisfies(
            muts -> {
              int count = 0;
              for (Mutation m : muts) {
                count++;
                assertEquals(Mutation.Op.DELETE, m.getOperation());
              }
              assertEquals(1, count);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }
}
