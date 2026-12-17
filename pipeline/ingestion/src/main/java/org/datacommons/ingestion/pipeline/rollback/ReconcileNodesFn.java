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

import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.KeySet;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.SpannerException;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.TimestampBound;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.TupleTag;
import org.datacommons.ingestion.spanner.SpannerClient;
import org.datacommons.ingestion.spanner.model.NodeRecord;

/**
 * Reconciles batches of modified subject IDs against the historical snapshot at T_pre. Emits
 * restore mutations for nodes that existed at T_pre, and delete mutations for new nodes.
 */
public class ReconcileNodesFn extends DoFn<List<String>, Mutation> {
  public static final TupleTag<Mutation> RESTORE_NODES_TAG = new TupleTag<Mutation>() {};
  public static final TupleTag<Mutation> DELETE_NODES_TAG = new TupleTag<Mutation>() {};
  public static final TupleTag<List<String>> RESTORED_NODE_IDS_TAG =
      new TupleTag<List<String>>() {};

  private final SpannerClient spannerClient;
  private final com.google.cloud.Timestamp tPre;
  private final boolean skipUnchanged;
  private final Counter unchangedNodesCounter =
      Metrics.counter(ReconcileNodesFn.class, "rollback_nodes_unchanged");
  private final Counter restoredNodesCounter =
      Metrics.counter(ReconcileNodesFn.class, "rollback_restored_nodes");
  private final Counter deletedNodesCounter =
      Metrics.counter(ReconcileNodesFn.class, "rollback_deleted_nodes");
  private transient Spanner spanner;
  private transient DatabaseClient dbClient;

  public ReconcileNodesFn(SpannerClient spannerClient, com.google.cloud.Timestamp tPre) {
    this(spannerClient, tPre, /* skipUnchanged= */ false);
  }

  public ReconcileNodesFn(
      SpannerClient spannerClient, com.google.cloud.Timestamp tPre, boolean skipUnchanged) {
    this.spannerClient = spannerClient;
    this.tPre = tPre;
    this.skipUnchanged = skipUnchanged;
  }

  @Setup
  public void setup() {
    this.spanner = spannerClient.createSpanner();
    this.dbClient = spannerClient.getDatabaseClient(spanner);
  }

  @Teardown
  public void teardown() {
    if (spanner != null) {
      spanner.close();
    }
  }

  @ProcessElement
  public void processElement(@Element List<String> batch, MultiOutputReceiver receiver) {
    if (batch == null || batch.isEmpty()) {
      return;
    }

    KeySet batchKeys = toKeySet(batch);
    Map<String, NodeRecord> nowNodes =
        skipUnchanged ? readNodes(batchKeys, TimestampBound.strong()) : null;

    Set<String> preIds = new HashSet<>();
    Set<String> restoredIds = new HashSet<>();
    Map<String, NodeRecord> preNodes = readNodes(batchKeys, TimestampBound.ofReadTimestamp(tPre));
    for (Map.Entry<String, NodeRecord> entry : preNodes.entrySet()) {
      String id = entry.getKey();
      NodeRecord preNode = entry.getValue();
      preIds.add(id);
      if (skipUnchanged && preNode.equals(nowNodes.get(id))) {
        unchangedNodesCounter.inc();
        continue;
      }
      restoredIds.add(id);
      restoredNodesCounter.inc();
      receiver
          .get(RESTORE_NODES_TAG)
          .output(preNode.toMutation(SpannerRollbackPipeline.TABLE_NODE));
    }

    if (!restoredIds.isEmpty()) {
      receiver.get(RESTORED_NODE_IDS_TAG).output(new ArrayList<>(restoredIds));
    }

    batch.stream()
        .distinct()
        .filter(id -> !preIds.contains(id))
        .forEach(
            id -> {
              deletedNodesCounter.inc();
              receiver
                  .get(DELETE_NODES_TAG)
                  .output(
                      Mutation.delete(
                          SpannerRollbackPipeline.TABLE_NODE, com.google.cloud.spanner.Key.of(id)));
            });
  }

  private Map<String, NodeRecord> readNodes(KeySet keys, TimestampBound bound) {
    Map<String, NodeRecord> nodes = new HashMap<>();
    try (ResultSet rs =
        dbClient
            .singleUse(bound)
            .read(
                SpannerRollbackPipeline.TABLE_NODE,
                keys,
                NodeRecord.READ_COLUMNS,
                SpannerClient.LOW_PRIORITY)) {
      while (rs.next()) {
        Struct row = rs.getCurrentRowAsStruct();
        NodeRecord rec = NodeRecord.from(row);
        nodes.put(rec.subjectId(), rec);
      }
    } catch (SpannerException e) {
      throw new IllegalStateException(
          String.format(
              "Failed read on '%s' (bound=%s, T_pre=%s). "
                  + "Verify that T_pre is within Spanner's version retention period.",
              SpannerRollbackPipeline.TABLE_NODE, bound, tPre),
          e);
    }
    return nodes;
  }

  private static KeySet toKeySet(List<String> subjectIds) {
    KeySet.Builder builder = KeySet.newBuilder();
    subjectIds.forEach(id -> builder.addKey(com.google.cloud.spanner.Key.of(id)));
    return builder.build();
  }
}
