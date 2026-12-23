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

import com.google.cloud.Timestamp;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.TimestampBound;
import java.util.List;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.spanner.SpannerIO;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.join.CoGbkResult;
import org.apache.beam.sdk.transforms.join.CoGroupByKey;
import org.apache.beam.sdk.transforms.join.KeyedPCollectionTuple;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.datacommons.ingestion.spanner.SpannerClient;
import org.datacommons.ingestion.spanner.model.EdgeRecord;

/**
 * Incremental Data-Boost rollback diff for {@code Edge} rows.
 *
 * <p>Reads {@code EdgeByProvenance} at {@code T_pre} and {@code NOW} via Spanner Data Boost and
 * emits mutations only for edges that changed:
 *
 * <ul>
 *   <li>Present in both {@code T_pre} and {@code NOW}: 0 mutations ({@code
 *       rollback_edge_unchanged}).
 *   <li>Present at {@code T_pre} only: restore ({@code rollback_edge_restored}).
 *   <li>Present at {@code NOW} only: delete ({@code rollback_edge_deleted}).
 * </ul>
 */
public final class IncrementalEdgeRollbackDiff {
  private static final TupleTag<EdgeRecord> PRE_EDGE_TAG = new TupleTag<EdgeRecord>() {};
  private static final TupleTag<EdgeRecord> NOW_EDGE_TAG = new TupleTag<EdgeRecord>() {};

  public static final TupleTag<Mutation> EDGE_RESTORE_TAG = new TupleTag<Mutation>() {};
  public static final TupleTag<Mutation> EDGE_DELETE_TAG = new TupleTag<Mutation>() {};

  private IncrementalEdgeRollbackDiff() {}

  /**
   * Reads {@code Edge} at {@code T_pre} and {@code NOW} via Data Boost and returns a {@link
   * PCollectionTuple} containing {@link #EDGE_RESTORE_TAG} and {@link #EDGE_DELETE_TAG}.
   */
  public static PCollectionTuple readAndDiff(
      Pipeline pipeline,
      SpannerClient spannerClient,
      Timestamp tPre,
      List<String> targetProvenances,
      boolean useDataBoost) {
    if (targetProvenances == null || targetProvenances.isEmpty()) {
      throw new IllegalArgumentException(
          "targetProvenances must be non-empty for incremental edge rollback.");
    }
    String edgeColumns = String.join(", ", EdgeRecord.READ_COLUMNS);
    String sql =
        spannerClient.formatPartitionQuery(
            "SELECT %s FROM %s WHERE %s IN UNNEST(@provenances)",
            edgeColumns, spannerClient.getEdgeTableName(), EdgeRecord.COL_PROVENANCE);
    Statement stmt =
        Statement.newBuilder(sql).bind("provenances").toStringArray(targetProvenances).build();

    SpannerIO.Read baseRead = spannerClient.getReadTransform(useDataBoost);

    PCollection<KV<String, EdgeRecord>> preEdges =
        pipeline
            .apply(
                "ReadPreEdges",
                baseRead.withTimestampBound(TimestampBound.ofReadTimestamp(tPre)).withQuery(stmt))
            .apply("KeyPreEdges", ParDo.of(new StructToEdgeKvFn()));

    PCollection<KV<String, EdgeRecord>> nowEdges =
        pipeline
            .apply(
                "ReadNowEdges",
                baseRead.withTimestampBound(TimestampBound.strong()).withQuery(stmt))
            .apply("KeyNowEdges", ParDo.of(new StructToEdgeKvFn()));

    return diffEdges(spannerClient, preEdges, nowEdges);
  }

  /** Package-private for unit testing without Spanner I/O. */
  static PCollectionTuple diffEdges(
      SpannerClient spannerClient,
      PCollection<KV<String, EdgeRecord>> preEdges,
      PCollection<KV<String, EdgeRecord>> nowEdges) {
    return KeyedPCollectionTuple.of(PRE_EDGE_TAG, preEdges)
        .and(NOW_EDGE_TAG, nowEdges)
        .apply("CoGroupRollbackEdges", CoGroupByKey.create())
        .apply(
            "DiffRollbackEdges",
            ParDo.of(new DiffRollbackEdgesFn(spannerClient))
                .withOutputTags(EDGE_RESTORE_TAG, TupleTagList.of(EDGE_DELETE_TAG)));
  }

  static String edgeKey(EdgeRecord edge) {
    return edgeKey(edge.subjectId(), edge.predicate(), edge.objectId(), edge.provenance());
  }

  static String edgeKey(String subjectId, String predicate, String objectId, String provenance) {
    return String.join("\u001f", subjectId, predicate, objectId, provenance);
  }

  static <T> T firstOrNull(Iterable<T> items) {
    for (T item : items) {
      return item;
    }
    return null;
  }

  private static final class StructToEdgeKvFn extends DoFn<Struct, KV<String, EdgeRecord>> {
    @ProcessElement
    public void processElement(@Element Struct row, OutputReceiver<KV<String, EdgeRecord>> out) {
      EdgeRecord rec = EdgeRecord.from(row);
      out.output(KV.of(edgeKey(rec), rec));
    }
  }

  private static final class DiffRollbackEdgesFn extends DoFn<KV<String, CoGbkResult>, Mutation> {
    private final SpannerClient spannerClient;
    private final Counter unchangedCounter =
        Metrics.counter(IncrementalEdgeRollbackDiff.class, "rollback_edge_unchanged");
    private final Counter restoredCounter =
        Metrics.counter(IncrementalEdgeRollbackDiff.class, "rollback_edge_restored");
    private final Counter deletedCounter =
        Metrics.counter(IncrementalEdgeRollbackDiff.class, "rollback_edge_deleted");

    DiffRollbackEdgesFn(SpannerClient spannerClient) {
      this.spannerClient = spannerClient;
    }

    @ProcessElement
    public void processElement(@Element KV<String, CoGbkResult> kv, MultiOutputReceiver out) {
      CoGbkResult res = kv.getValue();
      EdgeRecord pre = firstOrNull(res.getAll(PRE_EDGE_TAG));
      EdgeRecord now = firstOrNull(res.getAll(NOW_EDGE_TAG));

      if (pre != null && now != null) {
        unchangedCounter.inc();
      } else if (pre != null) {
        restoredCounter.inc();
        out.get(EDGE_RESTORE_TAG).output(pre.toMutation(spannerClient.getEdgeTableName()));
      } else if (now != null) {
        deletedCounter.inc();
        com.google.cloud.spanner.Key pk =
            com.google.cloud.spanner.Key.of(
                now.subjectId(), now.predicate(), now.objectId(), now.provenance());
        out.get(EDGE_DELETE_TAG).output(Mutation.delete(spannerClient.getEdgeTableName(), pk));
      }
    }
  }
}
