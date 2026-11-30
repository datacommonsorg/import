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

import com.google.common.collect.ImmutableList;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.datacommons.ingestion.data.NodeSubGraph;
import org.datacommons.ingestion.data.ProvenanceUtils;
import org.datacommons.util.GraphUtils;

/**
 * Extracts per-import LinkedEdge inputs in a single pass over an import's {@link NodeSubGraph}s:
 *
 * <ul>
 *   <li>{@code containmentHops}: {@code KV(child, parent)} hops for {@code containedInPlace} edges
 *       (also mapped 1:1 to provenance-tagged {@link LinkedEdgePath} seeds).
 *   <li>{@code childTypes}: {@code KV(child, childType)} pairs from explicit {@code typeOf} edges.
 * </ul>
 *
 * <p>Reads explicit {@code typeOf} edges from {@link NodeSubGraph#getEdges()} rather than {@code
 * Node.getTypes()}, because {@code GraphReader} populates {@code Node.getTypes()} with a synthetic
 * default {@code "Thing"} when an MCF node omits {@code typeOf}, whereas {@code LinkedEdge}
 * materialization in {@code aggregation-helper} joins strictly against explicit {@code Edge} rows
 * with {@code predicate = 'typeOf'}.
 */
public class ExtractLinkedEdgeInputsFn extends DoFn<NodeSubGraph, KV<String, String>> {

  public static final String PREDICATE_CONTAINED_IN_PLACE =
      LinkedEdgePath.PREDICATE_CONTAINED_IN_PLACE;
  public static final String PREDICATE_TYPE_OF = GraphUtils.Property.typeOf.name();

  private static final TupleTag<KV<String, String>> CONTAINMENT_HOPS_TAG =
      new TupleTag<KV<String, String>>() {};
  private static final TupleTag<KV<String, String>> CHILD_TYPES_TAG =
      new TupleTag<KV<String, String>>() {};

  /** Bundle of per-import {@link PCollection}s produced for downstream post-import stages. */
  public record ExtractedLinkedEdgeInputs(
      PCollection<LinkedEdgePath> seedPaths,
      PCollection<KV<String, String>> containmentHops,
      PCollection<KV<String, String>> childTypes) {}

  /** Single-node extraction output returned by {@link #extractFromNodeSubGraph}. */
  record NodeExtractionResult(
      ImmutableList<KV<String, String>> containmentHops,
      ImmutableList<KV<String, String>> childTypes) {
    static final NodeExtractionResult EMPTY =
        new NodeExtractionResult(ImmutableList.of(), ImmutableList.of());
  }

  private final Counter containmentHopsCounter;
  private final Counter childTypesCounter;

  public ExtractLinkedEdgeInputsFn(String importName) {
    String shortName =
        importName.contains(":")
            ? importName.substring(importName.lastIndexOf(':') + 1)
            : importName;
    this.containmentHopsCounter =
        Metrics.counter(
            ExtractLinkedEdgeInputsFn.class, "linked_edge_containment_hops:" + shortName);
    this.childTypesCounter =
        Metrics.counter(ExtractLinkedEdgeInputsFn.class, "linked_edge_child_types:" + shortName);
  }

  /**
   * Extracts {@code (child, parent)} containment hops, provenance-tagged seed {@code
   * containedInPlace} paths, and explicit {@code typeOf} classes from {@code nodeSubGraphs} for
   * {@code importName}.
   */
  public static ExtractedLinkedEdgeInputs extractInputs(
      PCollection<NodeSubGraph> nodeSubGraphs, String importName, boolean isBaseDc) {
    String generatedProvenance = ProvenanceUtils.getGeneratedProvenanceDcid(importName, isBaseDc);
    PCollectionTuple outputs =
        nodeSubGraphs.apply(
            "ExtractLinkedEdgeInputs-" + importName,
            ParDo.of(new ExtractLinkedEdgeInputsFn(importName))
                .withOutputTags(CONTAINMENT_HOPS_TAG, TupleTagList.of(CHILD_TYPES_TAG)));
    PCollection<KV<String, String>> containmentHops = outputs.get(CONTAINMENT_HOPS_TAG);
    PCollection<LinkedEdgePath> seedPaths =
        containmentHops.apply(
            "BuildLinkedEdgeSeedPaths-" + importName,
            MapElements.into(TypeDescriptor.of(LinkedEdgePath.class))
                .via(hop -> new LinkedEdgePath(hop.getKey(), hop.getValue(), generatedProvenance)));
    return new ExtractedLinkedEdgeInputs(seedPaths, containmentHops, outputs.get(CHILD_TYPES_TAG));
  }

  @ProcessElement
  public void processElement(@Element NodeSubGraph nodeSubGraph, MultiOutputReceiver receiver) {
    NodeExtractionResult extracted = extractFromNodeSubGraph(nodeSubGraph);
    if (!extracted.containmentHops().isEmpty()) {
      containmentHopsCounter.inc(extracted.containmentHops().size());
      OutputReceiver<KV<String, String>> hopOut = receiver.get(CONTAINMENT_HOPS_TAG);
      extracted.containmentHops().forEach(hopOut::output);
    }
    if (!extracted.childTypes().isEmpty()) {
      childTypesCounter.inc(extracted.childTypes().size());
      OutputReceiver<KV<String, String>> typeOut = receiver.get(CHILD_TYPES_TAG);
      extracted.childTypes().forEach(typeOut::output);
    }
  }

  /**
   * Extracts deduplicated containment hops and explicit {@code typeOf} classes from a single {@link
   * NodeSubGraph}.
   */
  static NodeExtractionResult extractFromNodeSubGraph(NodeSubGraph nodeSubGraph) {
    if (nodeSubGraph == null || nodeSubGraph.getEdges().isEmpty()) {
      return NodeExtractionResult.EMPTY;
    }

    ImmutableList<KV<String, String>> containmentHops =
        nodeSubGraph.getEdges().stream()
            .filter(edge -> PREDICATE_CONTAINED_IN_PLACE.equals(edge.getPredicate()))
            .map(edge -> KV.of(edge.getSubjectId(), edge.getObjectId()))
            .distinct()
            .collect(ImmutableList.toImmutableList());

    ImmutableList<KV<String, String>> childTypes =
        nodeSubGraph.getEdges().stream()
            .filter(edge -> PREDICATE_TYPE_OF.equals(edge.getPredicate()))
            .map(edge -> KV.of(edge.getSubjectId(), edge.getObjectId()))
            .distinct()
            .collect(ImmutableList.toImmutableList());

    return new NodeExtractionResult(containmentHops, childTypes);
  }
}
