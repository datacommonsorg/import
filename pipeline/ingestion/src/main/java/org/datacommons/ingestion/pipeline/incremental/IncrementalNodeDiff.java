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

import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.Struct;
import java.util.List;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.spanner.MutationGroup;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.join.CoGbkResult;
import org.apache.beam.sdk.transforms.join.CoGroupByKey;
import org.apache.beam.sdk.transforms.join.KeyedPCollectionTuple;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TupleTag;
import org.datacommons.ingestion.data.Node;
import org.datacommons.ingestion.data.NodeSubGraph;
import org.datacommons.ingestion.spanner.SpannerClient;
import org.datacommons.ingestion.spanner.model.NodeRecord;

/**
 * Diffs incoming {@link Node}s against existing rows in Spanner's {@code Node} table (read via Data
 * Boost) and writes only new or modified nodes.
 *
 * <p>Existing nodes absent from the import are never deleted because the {@code Node} table has no
 * provenance column and nodes are shared across imports.
 */
public final class IncrementalNodeDiff {
  private static final TupleTag<Node> NEW_TAG = new TupleTag<Node>() {};
  private static final TupleTag<NodeRecord> OLD_TAG = new TupleTag<NodeRecord>() {};

  private IncrementalNodeDiff() {}

  /** Attaches the incremental {@code Node} diff and partitioned writes to the pipeline. */
  public static PCollection<Void> apply(
      Pipeline pipeline,
      SpannerClient spannerClient,
      String importName,
      PCollection<NodeSubGraph> nodeSubGraphs,
      boolean useDataBoost) {
    PCollection<KV<String, Node>> newNodes =
        nodeSubGraphs.apply(
            "KeyNewNodes-" + importName,
            ParDo.of(
                new DoFn<NodeSubGraph, KV<String, Node>>() {
                  @ProcessElement
                  public void processElement(
                      @Element NodeSubGraph subGraph, OutputReceiver<KV<String, Node>> out) {
                    Node node = subGraph.getNode();
                    if (node != null) {
                      out.output(KV.of(node.getSubjectId(), node));
                    }
                  }
                }));

    String sql =
        spannerClient.formatPartitionQuery(
            "SELECT %s, %s, %s, %s, %s FROM %s",
            NodeRecord.COL_SUBJECT_ID,
            NodeRecord.COL_NAME,
            NodeRecord.COL_TYPES,
            NodeRecord.COL_VALUE,
            NodeRecord.COL_BYTES,
            spannerClient.getNodeTableName());
    Statement stmt = Statement.of(sql);

    PCollection<KV<String, NodeRecord>> oldNodes =
        pipeline
            .apply(
                "ReadExistingNodes-" + importName,
                spannerClient.getReadTransform(useDataBoost).withQuery(stmt))
            .apply(
                "KeyExistingNodes-" + importName,
                ParDo.of(
                    new DoFn<Struct, KV<String, NodeRecord>>() {
                      @ProcessElement
                      public void processElement(
                          @Element Struct row, OutputReceiver<KV<String, NodeRecord>> out) {
                        NodeRecord rec = NodeRecord.from(row);
                        out.output(KV.of(rec.subjectId(), rec));
                      }
                    }));

    PCollection<MutationGroup> writes =
        diffNodes(importName, spannerClient, newNodes, oldNodes)
            .apply(
                "KeyNodeWrites-" + importName,
                ParDo.of(
                    new DoFn<Mutation, KV<String, MutationGroup>>() {
                      @ProcessElement
                      public void processElement(
                          @Element Mutation m, OutputReceiver<KV<String, MutationGroup>> out) {
                        String subjectId = m.asMap().get(NodeRecord.COL_SUBJECT_ID).getString();
                        out.output(
                            KV.of(
                                SpannerKeyRangePartition.nodePk(subjectId),
                                MutationGroup.create(m)));
                      }
                    }))
            .apply("PartitionNodeWrites-" + importName, SpannerKeyRangePartition.forNode());

    return spannerClient.writeMutationGroups(
        pipeline, "WriteIncrementalNodes-" + importName, writes);
  }

  /** Package-private for unit testing without Spanner I/O. */
  static PCollection<Mutation> diffNodes(
      String importName,
      SpannerClient spannerClient,
      PCollection<KV<String, Node>> newNodes,
      PCollection<KV<String, NodeRecord>> oldNodes) {
    return KeyedPCollectionTuple.of(NEW_TAG, newNodes)
        .and(OLD_TAG, oldNodes)
        .apply("CoGroupNodes-" + importName, CoGroupByKey.create())
        .apply("DiffNodes-" + importName, ParDo.of(new DiffNodesFn(importName, spannerClient)));
  }

  private static boolean isProvisionalNode(Node node) {
    List<String> types = node.getTypes();
    return types != null && types.size() == 1 && types.contains("ProvisionalNode");
  }

  private static final class DiffNodesFn extends DoFn<KV<String, CoGbkResult>, Mutation> {
    private final SpannerClient spannerClient;
    private final Counter unchangedCounter;
    private final Counter writtenCounter;

    DiffNodesFn(String importName, SpannerClient spannerClient) {
      this.spannerClient = spannerClient;
      this.unchangedCounter =
          Metrics.counter(IncrementalNodeDiff.class, "inc_node_unchanged:" + importName);
      this.writtenCounter =
          Metrics.counter(IncrementalNodeDiff.class, "inc_node_written:" + importName);
    }

    @ProcessElement
    public void processElement(@Element KV<String, CoGbkResult> kv, OutputReceiver<Mutation> out) {
      CoGbkResult res = kv.getValue();
      Node incoming = null;
      for (Node n : res.getAll(NEW_TAG)) {
        if (incoming == null || isProvisionalNode(incoming)) {
          incoming = n;
          if (!isProvisionalNode(incoming)) {
            break;
          }
        }
      }
      if (incoming == null) {
        // Never delete existing nodes: Node has no provenance column and is shared across imports.
        return;
      }

      NodeRecord existing = null;
      for (NodeRecord r : res.getAll(OLD_TAG)) {
        existing = r;
        break;
      }

      if (existing != null) {
        if (isProvisionalNode(incoming) || NodeRecord.from(incoming).equals(existing)) {
          unchangedCounter.inc();
          return;
        }
      }

      writtenCounter.inc();
      out.output(spannerClient.toNodeMutation(incoming));
    }
  }
}
