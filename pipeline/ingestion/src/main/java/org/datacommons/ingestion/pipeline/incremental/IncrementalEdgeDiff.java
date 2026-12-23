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
import com.google.cloud.spanner.Value;
import java.util.Iterator;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.spanner.MutationGroup;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Wait;
import org.apache.beam.sdk.transforms.join.CoGbkResult;
import org.apache.beam.sdk.transforms.join.CoGroupByKey;
import org.apache.beam.sdk.transforms.join.KeyedPCollectionTuple;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.datacommons.ingestion.data.Edge;
import org.datacommons.ingestion.data.NodeSubGraph;
import org.datacommons.ingestion.spanner.SpannerClient;
import org.datacommons.ingestion.spanner.model.EdgeRecord;

/**
 * Diffs incoming {@link Edge}s for a provenance against Spanner's {@code EdgeByProvenance} covering
 * index (via Data Boost) and writes only inserted and deleted edges.
 */
public final class IncrementalEdgeDiff {
  private static final TupleTag<Edge> NEW_TAG = new TupleTag<Edge>() {};
  private static final TupleTag<EdgeRecord> OLD_TAG = new TupleTag<EdgeRecord>() {};

  public static final TupleTag<Mutation> WRITE_EDGE_TAG = new TupleTag<Mutation>() {};
  public static final TupleTag<Mutation> DELETE_EDGE_TAG = new TupleTag<Mutation>() {};

  private IncrementalEdgeDiff() {}

  /** Attaches the incremental {@code Edge} diff and partitioned writes/deletes to the pipeline. */
  public static void apply(
      Pipeline pipeline,
      SpannerClient spannerClient,
      String importName,
      String provenance,
      PCollection<NodeSubGraph> nodeSubGraphs,
      PCollection<Void> writtenNodesWait,
      boolean useDataBoost) {
    PCollection<KV<String, Edge>> newEdges =
        nodeSubGraphs.apply(
            "KeyNewEdges-" + importName,
            ParDo.of(
                new DoFn<NodeSubGraph, KV<String, Edge>>() {
                  @ProcessElement
                  public void processElement(
                      @Element NodeSubGraph subGraph, OutputReceiver<KV<String, Edge>> out) {
                    for (Edge e : subGraph.getEdges()) {
                      out.output(
                          KV.of(edgeKey(e.getSubjectId(), e.getPredicate(), e.getObjectId()), e));
                    }
                  }
                }));

    String sql =
        spannerClient.formatPartitionQuery(
            "SELECT %s, %s, %s FROM %s WHERE %s = @provenance",
            EdgeRecord.COL_SUBJECT_ID,
            EdgeRecord.COL_PREDICATE,
            EdgeRecord.COL_OBJECT_ID,
            spannerClient.getEdgeTableName(),
            EdgeRecord.COL_PROVENANCE);
    Statement stmt = Statement.newBuilder(sql).bind("provenance").to(provenance).build();

    PCollection<KV<String, EdgeRecord>> oldEdges =
        pipeline
            .apply(
                "ReadExistingEdges-" + importName,
                spannerClient.getReadTransform(useDataBoost).withQuery(stmt))
            .apply(
                "KeyExistingEdges-" + importName,
                ParDo.of(
                    new DoFn<Struct, KV<String, EdgeRecord>>() {
                      @ProcessElement
                      public void processElement(
                          @Element Struct row, OutputReceiver<KV<String, EdgeRecord>> out) {
                        String s = row.getString(EdgeRecord.COL_SUBJECT_ID);
                        String p = row.getString(EdgeRecord.COL_PREDICATE);
                        String o = row.getString(EdgeRecord.COL_OBJECT_ID);
                        out.output(KV.of(edgeKey(s, p, o), new EdgeRecord(s, p, o, provenance)));
                      }
                    }));

    PCollectionTuple diff = diffEdges(importName, spannerClient, newEdges, oldEdges);

    PCollection<MutationGroup> writes =
        diff.get(WRITE_EDGE_TAG)
            .apply("IncrementalEdgesWaitOnNodes-" + importName, Wait.on(writtenNodesWait))
            .apply("KeyEdgeWrites-" + importName, ParDo.of(new KeyEdgeMutationFn()))
            .apply("PartitionEdgeWrites-" + importName, SpannerKeyRangePartition.forEdge());
    spannerClient.writeMutationGroups(pipeline, "WriteIncrementalEdges-" + importName, writes);

    PCollection<MutationGroup> deletes =
        diff.get(DELETE_EDGE_TAG)
            .apply("KeyEdgeDeletes-" + importName, ParDo.of(new KeyEdgeMutationFn()))
            .apply("PartitionEdgeDeletes-" + importName, SpannerKeyRangePartition.forEdge());
    spannerClient.writeMutationGroups(pipeline, "DeleteIncrementalEdges-" + importName, deletes);
  }

  private static final class KeyEdgeMutationFn extends DoFn<Mutation, KV<String, MutationGroup>> {
    @ProcessElement
    public void processElement(@Element Mutation m, OutputReceiver<KV<String, MutationGroup>> out) {
      String pk;
      if (m.getOperation() == Mutation.Op.DELETE) {
        com.google.cloud.spanner.Key k = m.getKeySet().getKeys().iterator().next();
        Iterator<Object> parts = k.getParts().iterator();
        String s = parts.hasNext() ? String.valueOf(parts.next()) : "";
        String p = parts.hasNext() ? String.valueOf(parts.next()) : "";
        String o = parts.hasNext() ? String.valueOf(parts.next()) : "";
        String prov = parts.hasNext() ? String.valueOf(parts.next()) : "";
        pk = SpannerKeyRangePartition.edgePk(s, p, o, prov);
      } else {
        Map<String, Value> map = m.asMap();
        pk =
            SpannerKeyRangePartition.edgePk(
                SpannerClient.getMutationValue(map, EdgeRecord.COL_SUBJECT_ID),
                SpannerClient.getMutationValue(map, EdgeRecord.COL_PREDICATE),
                SpannerClient.getMutationValue(map, EdgeRecord.COL_OBJECT_ID),
                SpannerClient.getMutationValue(map, EdgeRecord.COL_PROVENANCE));
      }
      out.output(KV.of(pk, MutationGroup.create(m)));
    }
  }

  /** Package-private for unit testing without Spanner I/O. */
  static PCollectionTuple diffEdges(
      String importName,
      SpannerClient spannerClient,
      PCollection<KV<String, Edge>> newEdges,
      PCollection<KV<String, EdgeRecord>> oldEdges) {
    return KeyedPCollectionTuple.of(NEW_TAG, newEdges)
        .and(OLD_TAG, oldEdges)
        .apply("CoGroupEdges-" + importName, CoGroupByKey.create())
        .apply(
            "DiffEdges-" + importName,
            ParDo.of(new DiffEdgesFn(importName, spannerClient))
                .withOutputTags(WRITE_EDGE_TAG, TupleTagList.of(DELETE_EDGE_TAG)));
  }

  static String edgeKey(String subjectId, String predicate, String objectId) {
    return String.join(
        "\u001f",
        subjectId != null ? subjectId : "",
        predicate != null ? predicate : "",
        objectId != null ? objectId : "");
  }

  private static final class DiffEdgesFn extends DoFn<KV<String, CoGbkResult>, Mutation> {
    private final SpannerClient spannerClient;
    private final Counter unchangedCounter;
    private final Counter writtenCounter;
    private final Counter deletedCounter;

    DiffEdgesFn(String importName, SpannerClient spannerClient) {
      this.spannerClient = spannerClient;
      this.unchangedCounter =
          Metrics.counter(IncrementalEdgeDiff.class, "inc_edge_unchanged:" + importName);
      this.writtenCounter =
          Metrics.counter(IncrementalEdgeDiff.class, "inc_edge_written:" + importName);
      this.deletedCounter =
          Metrics.counter(IncrementalEdgeDiff.class, "inc_edge_deleted:" + importName);
    }

    @ProcessElement
    public void processElement(@Element KV<String, CoGbkResult> kv, MultiOutputReceiver out) {
      CoGbkResult res = kv.getValue();
      Edge newEdge = null;
      for (Edge e : res.getAll(NEW_TAG)) {
        newEdge = e;
        break;
      }
      EdgeRecord oldEdge = null;
      for (EdgeRecord e : res.getAll(OLD_TAG)) {
        oldEdge = e;
        break;
      }

      if (newEdge != null && oldEdge != null) {
        unchangedCounter.inc();
      } else if (newEdge != null) {
        writtenCounter.inc();
        out.get(WRITE_EDGE_TAG).output(spannerClient.toEdgeMutation(newEdge));
      } else if (oldEdge != null) {
        deletedCounter.inc();
        com.google.cloud.spanner.Key pk =
            com.google.cloud.spanner.Key.of(
                oldEdge.subjectId(), oldEdge.predicate(), oldEdge.objectId(), oldEdge.provenance());
        out.get(DELETE_EDGE_TAG).output(Mutation.delete(spannerClient.getEdgeTableName(), pk));
      }
    }
  }
}
