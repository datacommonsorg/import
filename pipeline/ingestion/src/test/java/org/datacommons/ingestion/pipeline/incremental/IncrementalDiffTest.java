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

import com.google.cloud.ByteArray;
import com.google.cloud.spanner.Mutation;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.gcp.spanner.MutationGroup;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.datacommons.ingestion.data.DateValue;
import org.datacommons.ingestion.data.Edge;
import org.datacommons.ingestion.data.Node;
import org.datacommons.ingestion.spanner.SpannerClient;
import org.datacommons.ingestion.spanner.model.EdgeRecord;
import org.datacommons.ingestion.spanner.model.NodeRecord;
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
            List.of(
                new DateValue("2022", "30"),
                new DateValue("2020", "10"),
                new DateValue("2021", "20")));
    List<DateValue> b =
        TimeSeriesContentHash.sortAndDedupe(
            List.of(
                new DateValue("2020", "10"),
                new DateValue("2021", "20"),
                new DateValue("2022", "30")));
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
  public void classifySeries_handlesAllFiveCasesWithColocatedMutationGroups() {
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
                    KvCoder.of(
                        StringUtf8Coder.of(), SerializableCoder.of(NewTimeSeriesBundle.class))));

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

    // Unified MutationGroups: V_APPEND (1 TS + 1 tail obs), V_NEW (1 TS + 2 obs), V_DELETED (1
    // delete)
    PAssert.that(result.get(IncrementalTimeSeriesDiff.MUTATION_GROUP_TAG))
        .satisfies(
            groups -> {
              Map<String, Integer> upsertAttachedByVar = new HashMap<>();
              int deleteGroups = 0;
              for (KV<String, MutationGroup> kv : groups) {
                MutationGroup g = kv.getValue();
                Mutation primary = g.primary();
                assertEquals("TimeSeries", primary.getTable());
                if (primary.getOperation() == Mutation.Op.DELETE) {
                  deleteGroups++;
                  assertTrue(g.attached().isEmpty());
                  assertEquals(
                      SpannerKeyRangePartition.timeSeriesPk("V_DELETED", "geoId/06", "", "f1"),
                      kv.getKey());
                } else {
                  assertEquals(Mutation.Op.INSERT_OR_UPDATE, primary.getOperation());
                  String var = primary.asMap().get("variable_measured").getString();
                  assertEquals(
                      SpannerKeyRangePartition.timeSeriesPk(var, "geoId/06", "", "f1"),
                      kv.getKey());
                  for (Mutation child : g.attached()) {
                    assertEquals("Observation", child.getTable());
                    assertEquals(Mutation.Op.INSERT_OR_UPDATE, child.getOperation());
                  }
                  upsertAttachedByVar.put(var, g.attached().size());
                }
              }
              assertEquals(1, deleteGroups);
              assertEquals(Map.of("V_APPEND", 1, "V_NEW", 2), upsertAttachedByVar);
              return null;
            });

    // Overflow obs should be empty for small series
    PAssert.that(result.get(IncrementalTimeSeriesDiff.OVERFLOW_OBS_TAG)).empty();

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

    pipeline.run().waitUntilFinish();
  }

  @Test
  public void classifySeries_largeNewSeriesRoutesOverflowObs() {
    SpannerClient spanner = testSpannerClient();
    int totalObs = IncrementalTimeSeriesDiff.MAX_OBS_PER_MUTATION_GROUP + 10;
    List<DateValue> manyObs = new ArrayList<>(totalObs);
    for (int i = 0; i < totalObs; i++) {
      manyObs.add(new DateValue(String.format("%04d", 1000 + i), String.valueOf(i)));
    }
    NewTimeSeriesBundle largeNew =
        new NewTimeSeriesBundle(tsRecord("V_LARGE", "", "f1"), "geoId/06", manyObs);

    PCollection<KV<String, NewTimeSeriesBundle>> newPColl =
        pipeline.apply(
            "LargeNewBundle",
            Create.of(KV.of(largeNew.compositeKey(), largeNew))
                .withCoder(
                    KvCoder.of(
                        StringUtf8Coder.of(), SerializableCoder.of(NewTimeSeriesBundle.class))));
    PCollection<KV<String, ExistingTimeSeriesMeta>> oldPColl =
        pipeline.apply(
            "EmptyOldMeta",
            Create.empty(
                KvCoder.of(
                    StringUtf8Coder.of(), SerializableCoder.of(ExistingTimeSeriesMeta.class))));

    PCollectionTuple result =
        IncrementalTimeSeriesDiff.classifySeries("test_large", spanner, newPColl, oldPColl);

    PAssert.that(result.get(IncrementalTimeSeriesDiff.MUTATION_GROUP_TAG))
        .satisfies(
            groups -> {
              int count = 0;
              for (KV<String, MutationGroup> kv : groups) {
                count++;
                MutationGroup g = kv.getValue();
                assertEquals("TimeSeries", g.primary().getTable());
                assertEquals(
                    IncrementalTimeSeriesDiff.MAX_OBS_PER_MUTATION_GROUP, g.attached().size());
              }
              assertEquals(1, count);
              return null;
            });

    PAssert.that(result.get(IncrementalTimeSeriesDiff.OVERFLOW_OBS_TAG))
        .satisfies(
            groups -> {
              int totalOverflowMutations = 0;
              for (KV<String, MutationGroup> kv : groups) {
                MutationGroup g = kv.getValue();
                assertEquals("Observation", g.primary().getTable());
                totalOverflowMutations += 1 + g.attached().size();
              }
              assertEquals(10, totalOverflowMutations);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }

  @Test
  public void classifySeries_largeAppendOnlyRoutesOverflowObs() {
    SpannerClient spanner = testSpannerClient();
    NewTimeSeriesBundle base =
        new NewTimeSeriesBundle(
            tsRecord("V_APPEND_LARGE", "", "f1"), "geoId/06", List.of(new DateValue("2000", "0")));
    ExistingTimeSeriesMeta oldMeta =
        new ExistingTimeSeriesMeta(
            "V_APPEND_LARGE",
            "geoId/06",
            "",
            "f1",
            base.getContentHash(),
            base.getMaxDate());

    int extraObs = IncrementalTimeSeriesDiff.MAX_OBS_PER_MUTATION_GROUP + 12;
    List<DateValue> allObs = new ArrayList<>(1 + extraObs);
    allObs.add(new DateValue("2000", "0"));
    for (int i = 1; i <= extraObs; i++) {
      allObs.add(new DateValue(String.format("%04d", 2000 + i), String.valueOf(i)));
    }
    NewTimeSeriesBundle appended =
        new NewTimeSeriesBundle(tsRecord("V_APPEND_LARGE", "", "f1"), "geoId/06", allObs);

    PCollection<KV<String, NewTimeSeriesBundle>> newPColl =
        pipeline.apply(
            "LargeAppendBundle",
            Create.of(KV.of(appended.compositeKey(), appended))
                .withCoder(
                    KvCoder.of(
                        StringUtf8Coder.of(), SerializableCoder.of(NewTimeSeriesBundle.class))));
    PCollection<KV<String, ExistingTimeSeriesMeta>> oldPColl =
        pipeline.apply(
            "OldAppendMeta",
            Create.of(KV.of(oldMeta.compositeKey(), oldMeta))
                .withCoder(
                    KvCoder.of(
                        StringUtf8Coder.of(), SerializableCoder.of(ExistingTimeSeriesMeta.class))));

    PCollectionTuple result =
        IncrementalTimeSeriesDiff.classifySeries("test_append_large", spanner, newPColl, oldPColl);

    PAssert.that(result.get(IncrementalTimeSeriesDiff.MUTATION_GROUP_TAG))
        .satisfies(
            groups -> {
              int count = 0;
              for (KV<String, MutationGroup> kv : groups) {
                count++;
                MutationGroup g = kv.getValue();
                assertEquals("TimeSeries", g.primary().getTable());
                assertEquals(
                    IncrementalTimeSeriesDiff.MAX_OBS_PER_MUTATION_GROUP, g.attached().size());
              }
              assertEquals(1, count);
              return null;
            });

    PAssert.that(result.get(IncrementalTimeSeriesDiff.OVERFLOW_OBS_TAG))
        .satisfies(
            groups -> {
              int totalOverflowMutations = 0;
              for (KV<String, MutationGroup> kv : groups) {
                MutationGroup g = kv.getValue();
                assertEquals("Observation", g.primary().getTable());
                totalOverflowMutations += 1 + g.attached().size();
              }
              assertEquals(12, totalOverflowMutations);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }

  @Test
  public void buildRevisedMutationGroups_colocatesParentWithObsUpsertsAndDeletes() {
    NewTimeSeriesBundle revised =
        new NewTimeSeriesBundle(
            tsRecord("V_REV", "", "f1"),
            "geoId/06",
            List.of(
                new DateValue("2020", "10"), // unchanged
                new DateValue("2021", "99"), // modified
                new DateValue("2023", "40"))); // added
    Map<String, String> oldDates = Map.of("2020", "10", "2021", "20", "2022", "30"); // 2022 removed

    List<MutationGroup> groups =
        IncrementalTimeSeriesDiff.buildRevisedMutationGroups(
            "TimeSeries", "Observation", revised, oldDates, null, null);

    assertEquals(1, groups.size());
    MutationGroup g = groups.get(0);
    assertEquals("TimeSeries", g.primary().getTable());
    assertEquals(Mutation.Op.INSERT_OR_UPDATE, g.primary().getOperation());
    assertEquals(3, g.attached().size());

    Set<String> upsertedDates = new HashSet<>();
    int deleteCount = 0;
    for (Mutation m : g.attached()) {
      assertEquals("Observation", m.getTable());
      if (m.getOperation() == Mutation.Op.DELETE) {
        deleteCount++;
      } else {
        assertEquals(Mutation.Op.INSERT_OR_UPDATE, m.getOperation());
        upsertedDates.add(m.asMap().get("date").getString());
      }
    }
    assertEquals(Set.of("2021", "2023"), upsertedDates);
    assertEquals(1, deleteCount);
  }

  @Test
  public void diffNodes_writesOnlyNewAndModifiedAndNeverDeletes() {
    SpannerClient spanner = testSpannerClient();

    Node unchanged =
        Node.builder()
            .subjectId("geoId/06")
            .value("geoId/06")
            .name("California")
            .types(List.of("State"))
            .build();
    NodeRecord unchangedOld = NodeRecord.from(unchanged);

    Node unchangedBytes =
        Node.builder()
            .subjectId("l/bytes1")
            .bytes(ByteArray.copyFrom(new byte[] {1, 2, 3}))
            .build();
    NodeRecord unchangedBytesOld = NodeRecord.from(unchangedBytes);

    Node modified =
        Node.builder()
            .subjectId("geoId/36")
            .value("geoId/36")
            .name("New York State")
            .types(List.of("State"))
            .build();
    NodeRecord modifiedOld =
        new NodeRecord("geoId/36", "geoId/36", null, "New York", List.of("State"));

    Node brandNew =
        Node.builder()
            .subjectId("geoId/48")
            .value("geoId/48")
            .name("Texas")
            .types(List.of("State"))
            .build();

    Node provisionalExisting =
        Node.builder()
            .subjectId("geoId/12")
            .types(List.of("ProvisionalNode"))
            .build();
    NodeRecord provisionalExistingOld =
        new NodeRecord("geoId/12", "geoId/12", null, "Florida", List.of("State"));

    Node provisionalNew =
        Node.builder()
            .subjectId("geoId/99")
            .types(List.of("ProvisionalNode"))
            .build();

    NodeRecord existingOnly =
        new NodeRecord("otherImportNode", "otherImportNode", null, "Other", List.of("Thing"));

    PCollection<KV<String, Node>> newNodes =
        pipeline.apply(
            "NewNodes",
            Create.of(
                    KV.of(unchanged.getSubjectId(), unchanged),
                    KV.of(unchangedBytes.getSubjectId(), unchangedBytes),
                    KV.of(modified.getSubjectId(), modified),
                    KV.of(brandNew.getSubjectId(), brandNew),
                    KV.of(provisionalExisting.getSubjectId(), provisionalExisting),
                    KV.of(provisionalNew.getSubjectId(), provisionalNew))
                .withCoder(KvCoder.of(StringUtf8Coder.of(), Node.getCoder())));

    PCollection<KV<String, NodeRecord>> oldNodes =
        pipeline.apply(
            "OldNodes",
            Create.of(
                    KV.of(unchangedOld.subjectId(), unchangedOld),
                    KV.of(unchangedBytesOld.subjectId(), unchangedBytesOld),
                    KV.of(modifiedOld.subjectId(), modifiedOld),
                    KV.of(provisionalExistingOld.subjectId(), provisionalExistingOld),
                    KV.of(existingOnly.subjectId(), existingOnly))
                .withCoder(
                    KvCoder.of(StringUtf8Coder.of(), SerializableCoder.of(NodeRecord.class))));

    PCollection<Mutation> writes = IncrementalNodeDiff.diffNodes("test", spanner, newNodes, oldNodes);

    PAssert.that(writes)
        .satisfies(
            muts -> {
              Set<String> writtenIds = new HashSet<>();
              for (Mutation m : muts) {
                assertEquals("Node", m.getTable());
                assertEquals(Mutation.Op.INSERT_OR_UPDATE, m.getOperation());
                writtenIds.add(m.asMap().get("subject_id").getString());
              }
              // Only modified, brandNew, and provisionalNew should be written.
              // unchanged, unchangedBytes, provisionalExisting, and existingOnly must NOT be
              // written or deleted.
              assertEquals(Set.of("geoId/36", "geoId/48", "geoId/99"), writtenIds);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }

  @Test
  public void diffNodes_realNodeOverridesProvisionalInSameBatch() {
    SpannerClient spanner = testSpannerClient();
    Node provisional =
        Node.builder().subjectId("geoId/06").types(List.of("ProvisionalNode")).build();
    Node real =
        Node.builder()
            .subjectId("geoId/06")
            .value("geoId/06")
            .name("California")
            .types(List.of("State"))
            .build();
    NodeRecord existing = NodeRecord.from(real);

    PCollection<KV<String, Node>> newNodes =
        pipeline.apply(
            "NewDupNodes",
            Create.of(
                    KV.of(provisional.getSubjectId(), provisional),
                    KV.of(real.getSubjectId(), real))
                .withCoder(KvCoder.of(StringUtf8Coder.of(), Node.getCoder())));
    PCollection<KV<String, NodeRecord>> oldNodes =
        pipeline.apply(
            "OldDupNodes",
            Create.of(KV.of(existing.subjectId(), existing))
                .withCoder(
                    KvCoder.of(StringUtf8Coder.of(), SerializableCoder.of(NodeRecord.class))));

    PAssert.that(IncrementalNodeDiff.diffNodes("dup", spanner, newNodes, oldNodes)).empty();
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
                .withCoder(
                    KvCoder.of(StringUtf8Coder.of(), SerializableCoder.of(EdgeRecord.class))));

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

  @Test
  public void prefixBucket_groupsContiguousRangesAndPreservesShortIds() {
    assertEquals("", SpannerKeyRangePartition.prefixBucket(null));
    assertEquals("", SpannerKeyRangePartition.prefixBucket(""));
    assertEquals("geoId/06", SpannerKeyRangePartition.prefixBucket("geoId/06"));
    assertEquals("s1", SpannerKeyRangePartition.prefixBucket("s1"));
    assertEquals("country", SpannerKeyRangePartition.prefixBucket("country/USA"));
    assertEquals("benchEntity/1234", SpannerKeyRangePartition.prefixBucket("benchEntity/12340000"));
    assertEquals("benchEntity/1234", SpannerKeyRangePartition.prefixBucket("benchEntity/12349999"));
    assertEquals("megaPlace/1234", SpannerKeyRangePartition.prefixBucket("megaPlace/12345678"));

    // Edge bucket uses leading subject_id column
    String edgePk = SpannerKeyRangePartition.edgePk("benchEntity/12345678", "typeOf", "Place", "p");
    assertEquals("benchEntity/1234", SpannerKeyRangePartition.edgeBucket(edgePk));

    // TimeSeries bucket uses (variable_measured, prefixBucket(entity1))
    String tsPk =
        SpannerKeyRangePartition.timeSeriesPk("Count_Person", "benchEntity/12345678", "", "f1");
    assertEquals(
        "Count_Person" + SpannerKeyRangePartition.KEY_SEP + "benchEntity/1234",
        SpannerKeyRangePartition.timeSeriesBucket(tsPk));
  }

  @Test
  public void spannerKeyRangePartition_sortsPerBucketAndPreservesAllElements() {
    // 1. Verify exact in-bucket PK sorting (including chunked sorting for oversized buckets)
    List<String> unsortedEntities =
        List.of(
            "benchEntity/12340009",
            "benchEntity/12340001",
            "benchEntity/12340005",
            "benchEntity/12340002",
            "benchEntity/12340008");
    List<KV<String, MutationGroup>> bucketItems = new ArrayList<>();
    for (String entity : unsortedEntities) {
      Mutation m =
          Mutation.newInsertOrUpdateBuilder("Node").set("subject_id").to(entity).build();
      bucketItems.add(
          KV.of(SpannerKeyRangePartition.nodePk(entity), MutationGroup.create(m)));
    }

    List<String> sortedIds = new ArrayList<>();
    SpannerKeyRangePartition.sortAndEmitBucket(
        bucketItems,
        SpannerKeyRangePartition.DEFAULT_MAX_SORT_CHUNK_SIZE,
        g -> sortedIds.add(g.primary().asMap().get("subject_id").getString()));
    assertEquals(
        List.of(
            "benchEntity/12340001",
            "benchEntity/12340002",
            "benchEntity/12340005",
            "benchEntity/12340008",
            "benchEntity/12340009"),
        sortedIds);

    // Chunked sort (chunk size 3): first 3 sorted, then remaining 2 sorted, all 5 preserved
    List<String> chunkedIds = new ArrayList<>();
    SpannerKeyRangePartition.sortAndEmitBucket(
        bucketItems, 3, g -> chunkedIds.add(g.primary().asMap().get("subject_id").getString()));
    assertEquals(
        List.of(
            "benchEntity/12340001",
            "benchEntity/12340005",
            "benchEntity/12340009",
            "benchEntity/12340002",
            "benchEntity/12340008"),
        chunkedIds);

    // 2. End-to-end Beam pipeline test across multiple TimeSeries buckets
    List<KV<String, MutationGroup>> tsInputs = new ArrayList<>();
    Set<String> expectedPks = new HashSet<>();
    for (String var : List.of("VarA", "VarB")) {
      for (String ent :
          List.of("benchEntity/12340003", "benchEntity/12340001", "benchEntity/56780002")) {
        String pk = SpannerKeyRangePartition.timeSeriesPk(var, ent, "", "f1");
        expectedPks.add(pk);
        Mutation m =
            Mutation.newInsertOrUpdateBuilder("TimeSeries")
                .set("variable_measured")
                .to(var)
                .set("extra_entities_id")
                .to("")
                .set("facet_id")
                .to("f1")
                .set("entities")
                .to("{\"entity1\":\"" + ent + "\"}")
                .build();
        tsInputs.add(KV.of(pk, MutationGroup.create(m)));
      }
    }

    PCollection<MutationGroup> partitioned =
        pipeline
            .apply(
                "CreateTsInputs",
                Create.of(tsInputs)
                    .withCoder(
                        KvCoder.of(
                            StringUtf8Coder.of(), SerializableCoder.of(MutationGroup.class))))
            .apply("PartitionTs", SpannerKeyRangePartition.forTimeSeries());

    PAssert.that(partitioned)
        .satisfies(
            groups -> {
              Set<String> seen = new HashSet<>();
              for (MutationGroup g : groups) {
                String var = g.primary().asMap().get("variable_measured").getString();
                String entities = g.primary().asMap().get("entities").getString();
                String ent = entities.replace("{\"entity1\":\"", "").replace("\"}", "");
                seen.add(SpannerKeyRangePartition.timeSeriesPk(var, ent, "", "f1"));
              }
              assertEquals(expectedPks, seen);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }
}
