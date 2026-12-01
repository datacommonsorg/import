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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.datacommons.ingestion.pipeline.embedding.EmbeddingSpec.NodeFilterType;
import org.datacommons.ingestion.util.PipelineUtils;
import org.datacommons.proto.Mcf.McfGraph;
import org.datacommons.proto.Mcf.McfGraph.PropertyValues;
import org.datacommons.util.GraphUtils;
import org.datacommons.util.McfUtil;

/**
 * Extracts and filters candidate {@link McfGraph} nodes for a single {@link EmbeddingSpec} from the
 * {@link McfGraph}s aggregated across all imports.
 *
 * <p>Filters imported {@link McfGraph} nodes by non-empty {@code name} and {@code types} matching
 * {@link EmbeddingSpec#nodeTypes()} (or any type when empty) and not excluded by {@link
 * EmbeddingSpec#excludedNodeTypes()}, applies {@link NodeFilterType#ENTITY_TYPES} filtering using
 * the {@value #ENTITY_EMBEDDING_LABEL} spec in {@link EmbeddingConfig}, and combines nodes with the
 * same {@code subject_id} via {@link PipelineUtils#combineGraphNodes}.
 */
public final class ReadCandidateNodesFn {

  static final String ENTITY_EMBEDDING_LABEL = "entity_embedding";

  private ReadCandidateNodesFn() {}

  /**
   * Extracts candidate {@link McfGraph} nodes from the aggregated import {@code graphs} matching
   * {@code spec} and {@code spec.nodeFilterType()}, using the {@value #ENTITY_EMBEDDING_LABEL} spec
   * in {@code config} for {@code ENTITY_TYPES} filtering, combined by {@code subject_id}.
   */
  public static PCollection<McfGraph> readCandidateNodes(
      PCollection<McfGraph> graphs, EmbeddingSpec spec, EmbeddingConfig config) {
    String specId = spec.embeddingLabel();
    ImmutableSet<String> targetNodeTypes = ImmutableSet.copyOf(spec.getNodeTypeNames());
    ImmutableSet<String> excludedNodeTypes = ImmutableSet.copyOf(spec.excludedNodeTypes());
    NodeFilterType nodeFilterType = spec.nodeFilterType();

    PCollection<McfGraph> filteredGraphs =
        graphs.apply(
            "FilterCandidateGraphs_" + specId,
            ParDo.of(
                new DoFn<McfGraph, McfGraph>() {
                  @ProcessElement
                  public void processElement(
                      @Element McfGraph graph, OutputReceiver<McfGraph> receiver) {
                    extractCandidateGraphs(
                            graph, targetNodeTypes, excludedNodeTypes, nodeFilterType, config)
                        .forEach(receiver::output);
                  }
                }));

    return PipelineUtils.combineGraphNodes("CandidateNodes_" + specId, filteredGraphs);
  }

  /**
   * Extracts single-node {@link McfGraph}s from {@code graph} for non-observation nodes that have a
   * non-empty {@code subject_id}, non-empty {@code name}, and {@code typeOf} matching {@code
   * targetNodeTypes} (or any type when empty) and not matching {@code excludedNodeTypes}.
   */
  static ImmutableList<McfGraph> extractCandidateGraphs(
      McfGraph graph,
      Set<String> targetNodeTypes,
      Set<String> excludedNodeTypes,
      NodeFilterType nodeFilterType,
      EmbeddingConfig config) {
    if (graph == null || graph.getNodesMap().isEmpty()) {
      return ImmutableList.of();
    }
    return graph.getNodesMap().entrySet().stream()
        .filter(e -> !GraphUtils.isObservation(e.getValue()))
        .map(
            entry ->
                extractSingleCandidate(
                    entry, targetNodeTypes, excludedNodeTypes, nodeFilterType, config))
        .filter(Objects::nonNull)
        .collect(ImmutableList.toImmutableList());
  }

  static McfGraph extractSingleCandidate(
      Map.Entry<String, PropertyValues> entry,
      Set<String> targetNodeTypes,
      Set<String> excludedNodeTypes,
      NodeFilterType nodeFilterType,
      EmbeddingConfig config) {
    PropertyValues pvs = entry.getValue();
    String dcid =
        McfUtil.stripNamespace(GraphUtils.getPropVal(pvs, GraphUtils.Property.dcid.name()));
    String subjectId = !dcid.isEmpty() ? dcid : McfUtil.stripNamespace(entry.getKey());
    String name = GraphUtils.getPropVal(pvs, GraphUtils.Property.name.name()).trim();
    List<String> types =
        GraphUtils.getPropertyValues(pvs.getPvsMap(), GraphUtils.Property.typeOf.name());
    if (subjectId.isEmpty() || name.isEmpty() || types.isEmpty()) {
      return null;
    }
    boolean matchesIncluded =
        targetNodeTypes.isEmpty() || !Collections.disjoint(types, targetNodeTypes);
    boolean isExcluded = !Collections.disjoint(types, excludedNodeTypes);
    if (!matchesIncluded || isExcluded) {
      return null;
    }
    if (nodeFilterType == NodeFilterType.ENTITY_TYPES
        && !matchesEntityTypesFilter(subjectId, config)) {
      return null;
    }
    return McfGraph.newBuilder().putNodes(subjectId, pvs).build();
  }

  /**
   * Filters a candidate node's {@code subjectId} when {@link NodeFilterType#ENTITY_TYPES} is
   * configured, using the {@value #ENTITY_EMBEDDING_LABEL} spec in {@code config}.
   */
  static boolean matchesEntityTypesFilter(String subjectId, EmbeddingConfig config) {
    EmbeddingSpec entityEmbeddingSpec =
        config.specs().stream()
            .filter(s -> ENTITY_EMBEDDING_LABEL.equals(s.embeddingLabel()))
            .findFirst()
            .orElse(null);
    if (entityEmbeddingSpec == null) {
      return false;
    }
    String trimmedSubjectId = subjectId.trim();
    boolean matchesIncluded =
        entityEmbeddingSpec.nodeTypes().isEmpty()
            || entityEmbeddingSpec.nodeTypes().containsKey(trimmedSubjectId);
    return matchesIncluded && !entityEmbeddingSpec.excludedNodeTypes().contains(trimmedSubjectId);
  }

  /** Returns the normalized {@code subject_id} (DCID) of a single-node {@link McfGraph}. */
  public static String getSubjectId(McfGraph graph) {
    if (graph.getNodesMap().isEmpty()) {
      return "";
    }
    Map.Entry<String, PropertyValues> entry = graph.getNodesMap().entrySet().iterator().next();
    String dcid =
        McfUtil.stripNamespace(
            GraphUtils.getPropVal(entry.getValue(), GraphUtils.Property.dcid.name()));
    return !dcid.isEmpty() ? dcid : McfUtil.stripNamespace(entry.getKey());
  }
}
