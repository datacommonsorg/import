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

package org.datacommons.export;

import com.google.cloud.spanner.BatchClient;
import com.google.cloud.spanner.BatchReadOnlyTransaction;
import com.google.cloud.spanner.BatchTransactionId;
import com.google.cloud.spanner.KeySet;
import com.google.cloud.spanner.Options;
import com.google.cloud.spanner.Partition;
import com.google.cloud.spanner.PartitionOptions;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.TimestampBound;
import io.grpc.Context;
import java.io.Serializable;
import java.util.List;
import java.util.Objects;
import org.apache.beam.sdk.coders.DefaultCoder;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.datacommons.export.SpannerClientFactory.SharedSpannerHandle;
import org.datacommons.export.SpannerClientFactory.SpannerTarget;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Inspects {@code INFORMATION_SCHEMA.COLUMNS} at {@code snapshotTime}, partitions each table with
 * Data Boost enabled and {@link Options.RpcPriority#LOW}, and emits {@link PartitionTask}s.
 *
 * <p>Intentionally omits {@code txn.cleanup()} so downstream workers can execute the emitted
 * partition tokens against the batch transaction; {@code txn.close()} only releases local
 * resources.
 */
public final class PartitionFn extends DoFn<String, PartitionFn.PartitionTask> {

  private static final long serialVersionUID = 1L;
  private static final Logger LOG = LoggerFactory.getLogger(PartitionFn.class);

  /** Lightweight serializable partition unit passed to shard workers. */
  @DefaultCoder(SerializableCoder.class)
  public record PartitionTask(
      TableSpec tableSpec,
      BatchTransactionId batchTransactionId,
      Partition partition,
      int partitionIndex,
      int totalPartitions,
      String snapshotTime,
      boolean emptySentinel)
      implements Serializable {
    private static final long serialVersionUID = 1L;

    public PartitionTask {
      Objects.requireNonNull(tableSpec, "tableSpec");
      Objects.requireNonNull(snapshotTime, "snapshotTime");
      if (!emptySentinel) {
        Objects.requireNonNull(batchTransactionId, "batchTransactionId");
        Objects.requireNonNull(partition, "partition");
      }
      if (partitionIndex < 0 || partitionIndex >= totalPartitions) {
        throw new IllegalArgumentException(
            "Invalid partitionIndex " + partitionIndex + " for total " + totalPartitions);
      }
    }

    public static PartitionTask emptySentinel(TableSpec tableSpec, String snapshotTime) {
      return new PartitionTask(tableSpec, null, null, 0, 1, snapshotTime, true);
    }
  }

  private final SpannerTarget target;
  private final String snapshotTime;
  private final Counter partitionsGenerated =
      Metrics.counter(PartitionFn.class, "partitions_generated");

  private transient SharedSpannerHandle spannerHandle;
  private transient BatchClient batchClient;

  public PartitionFn(SpannerTarget target, String snapshotTime) {
    this.target = target;
    this.snapshotTime = snapshotTime;
  }

  @Setup
  public void setup() {
    this.spannerHandle = SpannerClientFactory.acquireShared(target);
    this.batchClient = spannerHandle.spanner().getBatchClient(target.toDatabaseId());
  }

  @ProcessElement
  public void processElement(@Element String tableName, OutputReceiver<PartitionTask> out) {
    long startNanos = System.nanoTime();
    Context timeoutCtx = SpannerClientFactory.createTimeoutContext();
    Context prevCtx = timeoutCtx.attach();
    try {
      com.google.cloud.Timestamp readTs = SpannerExporterMain.parseRfc3339Timestamp(snapshotTime);
      try (BatchReadOnlyTransaction txn =
          batchClient.batchReadOnlyTransaction(TimestampBound.ofReadTimestamp(readTs))) {
        TableSpec tableSpec = TableSpec.fromInformationSchema(txn, tableName);

        List<Partition> partitions =
            tableSpec.readMode() == TableSpec.ReadMode.PARTITION_READ
                ? txn.partitionRead(
                    PartitionOptions.getDefaultInstance(),
                    tableSpec.tableName(),
                    KeySet.all(),
                    tableSpec.columnNames(),
                    Options.dataBoostEnabled(true),
                    Options.priority(Options.RpcPriority.LOW))
                : txn.partitionQuery(
                    PartitionOptions.getDefaultInstance(),
                    Statement.of(tableSpec.buildSelectSql()),
                    Options.dataBoostEnabled(true),
                    Options.priority(Options.RpcPriority.LOW));

        int total = partitions.size();
        LOG.info(
            "Generated {} partitions for {} at {} in {}s (mode={})",
            total,
            tableSpec.tableName(),
            snapshotTime,
            String.format("%.2f", (System.nanoTime() - startNanos) / 1e9),
            tableSpec.readMode());

        if (total == 0) {
          out.output(PartitionTask.emptySentinel(tableSpec, snapshotTime));
          return;
        }

        BatchTransactionId batchTxnId = txn.getBatchTransactionId();
        partitionsGenerated.inc(total);
        for (int i = 0; i < total; i++) {
          out.output(
              new PartitionTask(
                  tableSpec, batchTxnId, partitions.get(i), i, total, snapshotTime, false));
        }
      }
    } finally {
      timeoutCtx.detach(prevCtx);
    }
  }

  @Teardown
  public void teardown() {
    if (spannerHandle != null) {
      spannerHandle.close();
      spannerHandle = null;
      batchClient = null;
    }
  }
}
