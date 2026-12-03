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

package org.datacommons.ingestion.pipeline.linkededge;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.Lists;
import java.io.Serializable;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricQueryResults;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.datacommons.ingestion.data.Edge;
import org.datacommons.ingestion.data.Node;
import org.datacommons.ingestion.data.NodeSubGraph;
import org.datacommons.ingestion.pipeline.linkededge.ExtractLinkedEdgeInputsFn.ExtractedLinkedEdgeInputs;
import org.datacommons.ingestion.pipeline.linkededge.ExtractLinkedEdgeInputsFn.NodeExtractionResult;
import org.datacommons.ingestion.util.GraphReader;
import org.datacommons.proto.Mcf.McfGraph;
import org.datacommons.proto.Mcf.McfGraph.PropertyValues;
import org.datacommons.proto.Mcf.McfGraph.TypedValue;
import org.datacommons.proto.Mcf.McfGraph.Values;
import org.datacommons.proto.Mcf.ValueType;
import org.datacommons.util.McfUtil;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link ExtractLinkedEdgeInputsFn}. */
@RunWith(JUnit4.class)
public class ExtractLinkedEdgeInputsFnTest implements Serializable {

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  @Test
  public void testExtractFromNodeSubGraph_extractsHopsAndExplicitTypes() {
    NodeSubGraph subGraph =
        nodeSubGraph(
            "geoId/06",
            List.of("AdministrativeArea1", "State"),
            edge("geoId/06", "containedInPlace", "country/USA", "dc/base/Place"),
            edge("geoId/06", "containedInPlace", "northamerica", "dc/base/Place"),
            edge("geoId/06", "typeOf", "AdministrativeArea1", "dc/base/Place"),
            edge("geoId/06", "typeOf", "State", "dc/base/Place"),
            edge("geoId/06", "name", "l:CaliforniaHash", "dc/base/Place"));

    NodeExtractionResult result = ExtractLinkedEdgeInputsFn.extractFromNodeSubGraph(subGraph);

    assertEquals(
        List.of(KV.of("geoId/06", "country/USA"), KV.of("geoId/06", "northamerica")),
        result.containmentHops());
    assertEquals(
        List.of(KV.of("geoId/06", "AdministrativeArea1"), KV.of("geoId/06", "State")),
        result.childTypes());
  }

  @Test
  public void testExtractFromNodeSubGraph_doesNotEmitDefaultThingWithoutExplicitTypeOfEdge() {
    // GraphReader defaults Node.types to ["Thing"] when an MCF node omits typeOf, but does NOT
    // create a typeOf Edge. LinkedEdge extraction must only use explicit typeOf edges.
    NodeSubGraph subGraph =
        nodeSubGraph(
            "geoId/06075",
            List.of("Thing"),
            edge("geoId/06075", "containedInPlace", "geoId/06", "dc/base/FARS"));

    NodeExtractionResult result = ExtractLinkedEdgeInputsFn.extractFromNodeSubGraph(subGraph);

    assertEquals(List.of(KV.of("geoId/06075", "geoId/06")), result.containmentHops());
    assertTrue("Must not emit synthetic Thing type", result.childTypes().isEmpty());
  }

  @Test
  public void testExtractFromNodeSubGraph_emitsTypeOfEvenWithoutContainedInPlace() {
    // A node's typeOf and containedInPlace edges can reside in different files or imports.
    NodeSubGraph subGraph =
        nodeSubGraph(
            "school/1",
            List.of("PublicSchool"),
            edge("school/1", "typeOf", "PublicSchool", "dc/base/NCES"));

    NodeExtractionResult result = ExtractLinkedEdgeInputsFn.extractFromNodeSubGraph(subGraph);

    assertTrue(result.containmentHops().isEmpty());
    assertEquals(List.of(KV.of("school/1", "PublicSchool")), result.childTypes());
  }

  @Test
  public void testExtractFromNodeSubGraph_skipsLeafNodesAndDeduplicatesWithinNode() {
    assertEquals(
        NodeExtractionResult.EMPTY,
        ExtractLinkedEdgeInputsFn.extractFromNodeSubGraph(leafSubGraph("hash123", "California")));

    // Duplicate containedInPlace/typeOf edges within the same NodeSubGraph are deduplicated,
    // while self-loops are preserved to match aggregation-helper's LinkedEdgeGenerator.
    NodeSubGraph duplicateSubGraph =
        nodeSubGraph(
            "geoId/06",
            List.of("State"),
            edge("geoId/06", "containedInPlace", "geoId/06", "dc/base/Cyclic"),
            edge("geoId/06", "containedInPlace", "geoId/06", "dc/base/Cyclic"),
            edge("geoId/06", "typeOf", "State", "dc/base/Cyclic"),
            edge("geoId/06", "typeOf", "State", "dc/base/Cyclic"));

    NodeExtractionResult result =
        ExtractLinkedEdgeInputsFn.extractFromNodeSubGraph(duplicateSubGraph);
    assertEquals(List.of(KV.of("geoId/06", "geoId/06")), result.containmentHops());
    assertEquals(List.of(KV.of("geoId/06", "State")), result.childTypes());
  }

  @Test
  public void testExtractFromNodeSubGraph_handlesNull() {
    assertEquals(
        NodeExtractionResult.EMPTY, ExtractLinkedEdgeInputsFn.extractFromNodeSubGraph(null));
  }

  @Test
  public void testExtractInputs_endToEndFromMcfGraph_baseDcAndMetrics() {
    McfGraph graph =
        mcfGraph(
            Map.of(
                "geoId/06075",
                mcfNode(
                    "geoId/06075",
                    "San Francisco County",
                    List.of("dcs:County"),
                    List.of("dcid:geoId/06")),
                "geoId/06",
                mcfNode(
                    "geoId/06",
                    "California",
                    List.of("dcs:AdministrativeArea1", "dcs:State"),
                    List.of("dcid:country/USA")),
                "untypedPlace",
                mcfNode("untypedPlace", null, List.of(), List.of("dcid:geoId/06075"))));

    Counter noTypeCounter = Metrics.counter(ExtractLinkedEdgeInputsFnTest.class, "no_type");
    PCollection<McfGraph> mcfGraphs = pipeline.apply("CreateMcfGraph", Create.of(graph));
    PCollection<NodeSubGraph> nodeSubGraphs =
        GraphReader.extractNodeSubGraphsFromGraph(
            "Place", mcfGraphs, "dc/base/Place", noTypeCounter);

    ExtractedLinkedEdgeInputs extracted =
        ExtractLinkedEdgeInputsFn.extractInputs(nodeSubGraphs, "Place", /* isBaseDc= */ true);

    PAssert.that(extracted.seedPaths())
        .containsInAnyOrder(
            new LinkedEdgePath("geoId/06075", "geoId/06", "dc/base/generated/Place"),
            new LinkedEdgePath("geoId/06", "country/USA", "dc/base/generated/Place"),
            new LinkedEdgePath("untypedPlace", "geoId/06075", "dc/base/generated/Place"));
    PAssert.that(extracted.containmentHops())
        .containsInAnyOrder(
            KV.of("geoId/06075", "geoId/06"),
            KV.of("geoId/06", "country/USA"),
            KV.of("untypedPlace", "geoId/06075"));
    // untypedPlace has no explicit typeOf edge (only Node.types=["Thing"]), so it is omitted here.
    PAssert.that(extracted.childTypes())
        .containsInAnyOrder(
            KV.of("geoId/06075", "County"),
            KV.of("geoId/06", "AdministrativeArea1"),
            KV.of("geoId/06", "State"));

    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    assertEquals(3L, getCounterValue(result, "linked_edge_containment_hops:Place"));
    assertEquals(3L, getCounterValue(result, "linked_edge_child_types:Place"));
  }

  @Test
  public void testExtractInputs_pipelineDcpProvenanceAndShortMetricName() {
    NodeSubGraph hospital =
        nodeSubGraph(
            "hospitalA",
            List.of("Hospital"),
            edge("hospitalA", "containedInPlace", "geoId/0649670", "custom:hospitals"),
            edge("hospitalA", "typeOf", "Hospital", "custom:hospitals"));

    PCollection<NodeSubGraph> nodeSubGraphs =
        pipeline.apply("CreateHospitalSubGraph", Create.of(hospital));
    ExtractedLinkedEdgeInputs extracted =
        ExtractLinkedEdgeInputsFn.extractInputs(
            nodeSubGraphs, "custom:hospitals", /* isBaseDc= */ false);

    PAssert.that(extracted.seedPaths())
        .containsInAnyOrder(
            new LinkedEdgePath("hospitalA", "geoId/0649670", "generated/custom:hospitals"));
    PAssert.that(extracted.containmentHops())
        .containsInAnyOrder(KV.of("hospitalA", "geoId/0649670"));
    PAssert.that(extracted.childTypes()).containsInAnyOrder(KV.of("hospitalA", "Hospital"));

    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    assertEquals(1L, getCounterValue(result, "linked_edge_containment_hops:hospitals"));
    assertEquals(1L, getCounterValue(result, "linked_edge_child_types:hospitals"));
  }

  private static NodeSubGraph nodeSubGraph(String subjectId, List<String> types, Edge... edges) {
    Node node =
        Node.builder().subjectId(subjectId).value(subjectId).name(subjectId).types(types).build();
    return NodeSubGraph.builder().node(node).edges(List.of(edges)).build();
  }

  private static NodeSubGraph leafSubGraph(String subjectId, String value) {
    Node leafNode = Node.builder().subjectId(subjectId).value(value).build();
    return NodeSubGraph.builder().node(leafNode).build();
  }

  private static Edge edge(String subjectId, String predicate, String objectId, String provenance) {
    return Edge.builder()
        .subjectId(subjectId)
        .predicate(predicate)
        .objectId(objectId)
        .provenance(provenance)
        .build();
  }

  private static McfGraph mcfGraph(Map<String, PropertyValues> nodes) {
    return McfGraph.newBuilder().putAllNodes(nodes).build();
  }

  private static PropertyValues mcfNode(
      String dcid, String name, List<String> types, List<String> containedInPlaces) {
    PropertyValues.Builder builder =
        PropertyValues.newBuilder().putPvs("dcid", McfUtil.newValues(ValueType.TEXT, dcid));
    if (name != null) {
      builder.putPvs("name", McfUtil.newValues(ValueType.TEXT, name));
    }
    if (!types.isEmpty()) {
      builder.putPvs("typeOf", refs(types));
    }
    if (!containedInPlaces.isEmpty()) {
      builder.putPvs("containedInPlace", refs(containedInPlaces));
    }
    return builder.build();
  }

  private static Values refs(List<String> values) {
    Values.Builder builder = Values.newBuilder();
    values.forEach(v ->
        builder.addTypedValues(
            TypedValue.newBuilder().setType(ValueType.RESOLVED_REF).setValue(v).build()));
    return builder.build();
  }

  private static long getCounterValue(PipelineResult result, String counterName) {
    MetricQueryResults metrics =
        result
            .metrics()
            .queryMetrics(
                MetricsFilter.builder()
                    .addNameFilter(
                        MetricNameFilter.named(ExtractLinkedEdgeInputsFn.class, counterName))
                    .build());
    List<MetricResult<Long>> counters = Lists.newArrayList(metrics.getCounters());
    assertEquals(1, counters.size());
    return counters.get(0).getCommitted();
  }
}
