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

package org.datacommons.ingestion.pipeline.embedding;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.datacommons.ingestion.pipeline.embedding.EmbeddingSpec.NodeFilterType;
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

/** Unit tests for {@link ReadCandidateNodesFn}. */
@RunWith(JUnit4.class)
public class ReadCandidateNodesFnTest {

  private static McfGraph nodeGraph(String dcid, String name, List<String> types) {
    Values.Builder typeValues = Values.newBuilder();
    for (String type : types) {
      typeValues.addTypedValues(
          TypedValue.newBuilder().setType(ValueType.RESOLVED_REF).setValue(type).build());
    }
    return McfGraph.newBuilder()
        .putNodes(
            dcid,
            PropertyValues.newBuilder()
                .putPvs("dcid", McfUtil.newValues(ValueType.TEXT, dcid))
                .putPvs("name", McfUtil.newValues(ValueType.TEXT, name))
                .putPvs("typeOf", typeValues.build())
                .build())
        .build();
  }

  private static final McfGraph STAT_VAR_GRAPH =
      nodeGraph("Count_Person", "Total Population", List.of("StatisticalVariable"));

  private static final McfGraph TOPIC_GRAPH =
      nodeGraph("dc/topic/Health", "Health", List.of("Topic"));

  private static final McfGraph CLASS_GRAPH = nodeGraph("Farm", "Farm", List.of("Class"));

  private static final McfGraph PLACE_GRAPH =
      nodeGraph("country/USA", "United States", List.of("Country"));

  private static final McfGraph EMPTY_NAME_GRAPH =
      nodeGraph("Count_Empty", "   ", List.of("StatisticalVariable"));

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  @Test
  public void testReadCandidateNodes_filtersAndCombinesGraphs() {
    EmbeddingSpec spec =
        new EmbeddingSpec(
            "base_text_embedding",
            "NodeEmbeddingModel",
            "text-embedding-005",
            "RETRIEVAL_QUERY",
            Map.of(
                "StatisticalVariable", List.of("subject_id", "name"),
                "Topic", List.of("subject_id", "name")),
            NodeFilterType.NO_FILTER,
            /* excludedNodeTypes= */ List.of());

    PCollection<McfGraph> graphs =
        pipeline.apply(
            "CreateGraphs",
            Create.of(
                STAT_VAR_GRAPH,
                STAT_VAR_GRAPH, // duplicate across imports
                TOPIC_GRAPH,
                PLACE_GRAPH,
                EMPTY_NAME_GRAPH));

    PCollection<String> candidateIds =
        ReadCandidateNodesFn.readCandidateNodes(graphs, spec, new EmbeddingConfig(List.of(spec)))
            .apply(
                "ExtractIds",
                MapElements.into(TypeDescriptors.strings())
                    .via(ReadCandidateNodesFn::getSubjectId));

    PAssert.that(candidateIds).containsInAnyOrder("Count_Person", "dc/topic/Health");
    pipeline.run();
  }

  @Test
  public void testExtractCandidateGraphs_handlesValidAndInvalidNodes() {
    Set<String> targetTypes = Set.of("StatisticalVariable", "Topic", "Class");

    List<McfGraph> extracted =
        ReadCandidateNodesFn.extractCandidateGraphs(
            STAT_VAR_GRAPH,
            targetTypes,
            /* excludedNodeTypes= */ Set.of(),
            NodeFilterType.NO_FILTER,
            /* config= */ null);
    assertEquals(1, extracted.size());
    assertEquals("Count_Person", ReadCandidateNodesFn.getSubjectId(extracted.get(0)));

    assertEquals(
        1,
        ReadCandidateNodesFn.extractCandidateGraphs(
                CLASS_GRAPH,
                targetTypes,
                /* excludedNodeTypes= */ Set.of(),
                NodeFilterType.NO_FILTER,
                /* config= */ null)
            .size());

    // Excluded types take effect even when targetTypes is non-empty.
    McfGraph hybridExcluded = nodeGraph("hybrid/1", "Hybrid", List.of("Topic", "Quantity"));
    assertTrue(
        ReadCandidateNodesFn.extractCandidateGraphs(
                hybridExcluded,
                targetTypes,
                /* excludedNodeTypes= */ Set.of("Quantity"),
                NodeFilterType.NO_FILTER,
                /* config= */ null)
            .isEmpty());

    // Non-matching type returns empty.
    assertTrue(
        ReadCandidateNodesFn.extractCandidateGraphs(
                PLACE_GRAPH,
                targetTypes,
                /* excludedNodeTypes= */ Set.of(),
                NodeFilterType.NO_FILTER,
                /* config= */ null)
            .isEmpty());

    // Empty name returns empty.
    assertTrue(
        ReadCandidateNodesFn.extractCandidateGraphs(
                EMPTY_NAME_GRAPH,
                targetTypes,
                /* excludedNodeTypes= */ Set.of(),
                NodeFilterType.NO_FILTER,
                /* config= */ null)
            .isEmpty());
  }

  @Test
  public void testReadCandidateNodes_entityTypesFilterBaseDcIncludedList() {
    EmbeddingSpec typeSpec =
        new EmbeddingSpec(
            "type_embedding",
            "NodeEmbeddingModel",
            "text-embedding-005",
            "RETRIEVAL_QUERY",
            Map.of("Class", List.of("name", "description")),
            NodeFilterType.ENTITY_TYPES,
            /* excludedNodeTypes= */ List.of());
    EmbeddingSpec baseEntitySpec =
        new EmbeddingSpec(
            "entity_embedding",
            "NodeEmbeddingModel",
            "text-embedding-005",
            "RETRIEVAL_QUERY",
            Map.of("PowerPlant", List.of("name"), "City", List.of("name")),
            NodeFilterType.NO_FILTER,
            /* excludedNodeTypes= */ List.of());

    McfGraph powerPlantClass = nodeGraph("PowerPlant", "Power Plant", List.of("Class"));

    PCollection<McfGraph> graphs =
        pipeline.apply("CreateClasses", Create.of(powerPlantClass, CLASS_GRAPH, STAT_VAR_GRAPH));

    PCollection<String> candidateIds =
        ReadCandidateNodesFn.readCandidateNodes(
                graphs, typeSpec, new EmbeddingConfig(List.of(typeSpec, baseEntitySpec)))
            .apply(
                "ExtractIds",
                MapElements.into(TypeDescriptors.strings())
                    .via(ReadCandidateNodesFn::getSubjectId));

    PAssert.that(candidateIds).containsInAnyOrder("PowerPlant");
    pipeline.run();
  }

  @Test
  public void testReadCandidateNodes_entityTypesFilterDcpExcludedList() {
    EmbeddingSpec typeSpec =
        new EmbeddingSpec(
            "type_embedding",
            "NodeEmbeddingModel",
            "text-embedding-005",
            "RETRIEVAL_QUERY",
            Map.of("Class", List.of("name", "description")),
            NodeFilterType.ENTITY_TYPES,
            /* excludedNodeTypes= */ List.of());
    EmbeddingSpec dcpEntitySpec =
        new EmbeddingSpec(
            "entity_embedding",
            "NodeEmbeddingModel",
            "text-embedding-005",
            "RETRIEVAL_QUERY",
            /* nodeTypes= */ Map.of(),
            NodeFilterType.NO_FILTER,
            List.of("Quantity", "StatisticalVariable"));

    McfGraph quantityClass = nodeGraph("Quantity", "Quantity", List.of("Class"));
    McfGraph customClass = nodeGraph("CustomSite", "Custom Site", List.of("Class"));

    PCollection<McfGraph> graphs =
        pipeline.apply("CreateDcpClasses", Create.of(CLASS_GRAPH, quantityClass, customClass));

    PCollection<String> candidateIds =
        ReadCandidateNodesFn.readCandidateNodes(
                graphs, typeSpec, new EmbeddingConfig(List.of(typeSpec, dcpEntitySpec)))
            .apply(
                "ExtractIds",
                MapElements.into(TypeDescriptors.strings())
                    .via(ReadCandidateNodesFn::getSubjectId));

    PAssert.that(candidateIds).containsInAnyOrder("Farm", "CustomSite");
    pipeline.run();
  }

  @Test
  public void testReadCandidateNodes_excludedNodeTypesEmbedsAllNonExcluded() {
    EmbeddingSpec dcpEntitySpec =
        new EmbeddingSpec(
            "entity_embedding",
            "NodeEmbeddingModel",
            "text-embedding-005",
            "RETRIEVAL_QUERY",
            /* nodeTypes= */ Map.of(),
            NodeFilterType.NO_FILTER,
            List.of("StatisticalVariable", "Class", "Topic"));

    McfGraph farmEntity = nodeGraph("farm/1", "Sunny Farm", List.of("Farm"));
    McfGraph multiTypeWithExcluded =
        nodeGraph("statvar/hybrid", "Hybrid StatVar", List.of("StatisticalVariable", "Thing"));

    PCollection<McfGraph> graphs =
        pipeline.apply(
            "CreateDcpEntities",
            Create.of(
                farmEntity,
                PLACE_GRAPH,
                STAT_VAR_GRAPH,
                CLASS_GRAPH,
                TOPIC_GRAPH,
                multiTypeWithExcluded,
                EMPTY_NAME_GRAPH));

    PCollection<String> candidateIds =
        ReadCandidateNodesFn.readCandidateNodes(
                graphs, dcpEntitySpec, new EmbeddingConfig(List.of(dcpEntitySpec)))
            .apply(
                "ExtractIds",
                MapElements.into(TypeDescriptors.strings())
                    .via(ReadCandidateNodesFn::getSubjectId));

    PAssert.that(candidateIds).containsInAnyOrder("farm/1", "country/USA");
    pipeline.run();
  }

  @Test
  public void testMatchesEntityTypesFilter() {
    EmbeddingConfig baseConfig = EmbeddingConfig.load("embedding/base_dc.json");
    EmbeddingConfig dcpConfig = EmbeddingConfig.load("embedding/dcp.json");
    EmbeddingConfig withoutEntitySpec =
        new EmbeddingConfig(
            List.of(
                new EmbeddingSpec(
                    "type_embedding",
                    "NodeEmbeddingModel",
                    "text-embedding-005",
                    "RETRIEVAL_QUERY",
                    Map.of("Class", List.of("name")),
                    NodeFilterType.ENTITY_TYPES,
                    /* excludedNodeTypes= */ List.of())));

    assertTrue(ReadCandidateNodesFn.matchesEntityTypesFilter("PowerPlant", baseConfig));
    assertFalse(ReadCandidateNodesFn.matchesEntityTypesFilter("Farm", baseConfig));

    assertTrue(ReadCandidateNodesFn.matchesEntityTypesFilter("Farm", dcpConfig));
    assertFalse(ReadCandidateNodesFn.matchesEntityTypesFilter("Quantity", dcpConfig));

    assertFalse(ReadCandidateNodesFn.matchesEntityTypesFilter("PowerPlant", withoutEntitySpec));
  }
}
