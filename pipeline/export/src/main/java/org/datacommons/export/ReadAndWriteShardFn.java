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
import com.google.cloud.spanner.ResultSet;
import com.google.common.io.CountingOutputStream;
import io.grpc.Context;
import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.Serializable;
import java.nio.channels.Channels;
import java.nio.channels.WritableByteChannel;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.LongConsumer;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileWriter;
import org.apache.beam.sdk.coders.DefaultCoder;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.io.fs.MoveOptions;
import org.apache.beam.sdk.io.fs.ResourceId;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.util.MimeTypes;
import org.apache.beam.sdk.values.KV;
import org.datacommons.export.PartitionFn.PartitionTask;
import org.datacommons.export.SpannerClientFactory.SharedSpannerHandle;
import org.datacommons.export.SpannerClientFactory.SpannerTarget;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Streams each Spanner {@link PartitionTask} directly into a per-attempt SNAPPY-compressed Avro
 * shard using {@link ResultSetDatumWriter} with lazy-open empty-shard skipping and safe failure
 * cleanup (closing streams/channels and deleting partial attempt files).
 */
public final class ReadAndWriteShardFn
    extends DoFn<PartitionTask, KV<String, ReadAndWriteShardFn.ShardResult>> {

  private static final long serialVersionUID = 1L;
  private static final Logger LOG = LoggerFactory.getLogger(ReadAndWriteShardFn.class);
  public static final int SYNC_INTERVAL_BYTES = 1_048_576;
  public static final int OUTPUT_BUFFER_BYTES = 1_048_576;
  private static final long PROGRESS_LOG_INTERVAL_ROWS = 5_000_000L;

  @FunctionalInterface
  public interface ChannelSupplier {
    WritableByteChannel open() throws IOException;
  }

  /** Best-effort deleter invoked if an attempt fails mid-stream after opening its output file. */
  @FunctionalInterface
  public interface FailedOutputDeleter {
    void delete() throws IOException;
  }

  public record WriteOutcome(
      long rowCount, long byteCount, boolean fileWritten, long arrayNullElementsDropped) {}

  /**
   * Serializable outcome of exporting one partition, grouped per table by {@link
   * TableExportSummary}.
   */
  @DefaultCoder(SerializableCoder.class)
  public record ShardResult(
      TableSpec tableSpec,
      String snapshotTime,
      int partitionIndex,
      int totalPartitions,
      String shardUri,
      long rowCount,
      long byteCount,
      long elapsedMs)
      implements Serializable {
    private static final long serialVersionUID = 1L;

    public ShardResult {
      Objects.requireNonNull(tableSpec, "tableSpec");
      Objects.requireNonNull(snapshotTime, "snapshotTime");
      if (partitionIndex < 0 || partitionIndex >= totalPartitions) {
        throw new IllegalArgumentException(
            "Invalid partitionIndex " + partitionIndex + " for total " + totalPartitions);
      }
    }
  }

  private final SpannerTarget target;
  private final String outputPrefix;

  private final Counter rowsExported = Metrics.counter(ReadAndWriteShardFn.class, "rows_exported");
  private final Counter partitionsCompleted =
      Metrics.counter(ReadAndWriteShardFn.class, "partitions_completed");
  private final Counter emptyPartitions =
      Metrics.counter(ReadAndWriteShardFn.class, "empty_partitions");
  private final Counter arrayNullElementsDropped =
      Metrics.counter(ReadAndWriteShardFn.class, "array_null_elements_dropped");

  private transient SharedSpannerHandle spannerHandle;
  private transient BatchClient batchClient;

  public ReadAndWriteShardFn(SpannerTarget target, String outputPrefix) {
    this.target = target;
    this.outputPrefix = outputPrefix;
  }

  @Setup
  public void setup() {
    this.spannerHandle = SpannerClientFactory.acquireShared(target);
    this.batchClient = spannerHandle.spanner().getBatchClient(target.toDatabaseId());
  }

  @ProcessElement
  public void processElement(
      @Element PartitionTask task, OutputReceiver<KV<String, ShardResult>> out) throws IOException {
    String tableName = task.tableSpec().tableName();
    if (task.emptySentinel()) {
      emptyPartitions.inc();
      partitionsCompleted.inc();
      out.output(
          KV.of(
              tableName,
              new ShardResult(
                  task.tableSpec(),
                  task.snapshotTime(),
                  task.partitionIndex(),
                  task.totalPartitions(),
                  null,
                  0L,
                  0L,
                  0L)));
      return;
    }

    // Unique per-attempt URI prevents speculative/retried workers from clobbering each other.
    String attemptId = UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    String shardPath =
        formatShardPath(
            outputPrefix, tableName, task.partitionIndex(), task.totalPartitions(), attemptId);
    long startNanos = System.nanoTime();
    Context timeoutCtx = SpannerClientFactory.createTimeoutContext();
    Context prevCtx = timeoutCtx.attach();
    WriteOutcome outcome;
    try {
      BatchReadOnlyTransaction txn =
          batchClient.batchReadOnlyTransaction(task.batchTransactionId());
      try (ResultSet rs = txn.execute(task.partition())) {
        ResourceId resourceId = FileSystems.matchNewResource(shardPath, false);
        outcome =
            writeShard(
                rs,
                task.tableSpec(),
                () -> FileSystems.create(resourceId, MimeTypes.BINARY),
                () ->
                    FileSystems.delete(
                        List.of(resourceId), MoveOptions.StandardMoveOptions.IGNORE_MISSING_FILES),
                task.partitionIndex(),
                task.totalPartitions(),
                startNanos,
                arrayNullElementsDropped::inc);
      }
    } finally {
      timeoutCtx.detach(prevCtx);
    }

    long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
    rowsExported.inc(outcome.rowCount());
    partitionsCompleted.inc();
    if (outcome.rowCount() == 0) {
      emptyPartitions.inc();
    }

    String writtenUri = outcome.fileWritten() ? shardPath : null;
    LOG.info(
        "Completed {}/{} for {}: rows={}, bytes={}, elapsed={}s, uri={}",
        task.partitionIndex(),
        task.totalPartitions(),
        tableName,
        outcome.rowCount(),
        outcome.byteCount(),
        String.format("%.2f", elapsedMs / 1000.0),
        writtenUri != null ? writtenUri : "<skipped-empty>");

    out.output(
        KV.of(
            tableName,
            new ShardResult(
                task.tableSpec(),
                task.snapshotTime(),
                task.partitionIndex(),
                task.totalPartitions(),
                writtenUri,
                outcome.rowCount(),
                outcome.byteCount(),
                elapsedMs)));
  }

  /**
   * Streams {@code rs} into a SNAPPY Avro file, skipping empty partitions without opening an output
   * channel. On any mid-stream error, closes the writer/channel to release threads/FDs/buffers and
   * runs best-effort deletion of the failed attempt file.
   */
  public static WriteOutcome writeShard(
      ResultSet rs,
      TableSpec tableSpec,
      ChannelSupplier channelSupplier,
      FailedOutputDeleter failedOutputDeleter,
      int partitionIndex,
      int totalPartitions,
      long startNanos,
      LongConsumer arrayNullDroppedCallback)
      throws IOException {
    if (!rs.next()) {
      return new WriteOutcome(0L, 0L, false, 0L);
    }

    WritableByteChannel channel = null;
    BufferedOutputStream bos = null;
    DataFileWriter<ResultSet> dfw = null;
    try {
      channel = channelSupplier.open();
      CountingOutputStream countingOut =
          new CountingOutputStream(Channels.newOutputStream(channel));
      bos = new BufferedOutputStream(countingOut, OUTPUT_BUFFER_BYTES);
      ResultSetDatumWriter datumWriter =
          new ResultSetDatumWriter(tableSpec, arrayNullDroppedCallback);
      dfw = new DataFileWriter<>(datumWriter);
      dfw.setCodec(CodecFactory.snappyCodec());
      dfw.setSyncInterval(SYNC_INTERVAL_BYTES);
      dfw.create(tableSpec.toAvroSchema(), bos);

      long rowCount = 0L;
      long nextProgressLog = PROGRESS_LOG_INTERVAL_ROWS;
      do {
        dfw.append(rs);
        if (++rowCount == nextProgressLog) {
          double sec = Math.max((System.nanoTime() - startNanos) / 1e9, 1e-6);
          LOG.info(
              "Progress {}/{} ({}): rows={}, rate={} rows/s",
              partitionIndex,
              totalPartitions,
              tableSpec.tableName(),
              rowCount,
              String.format("%.0f", rowCount / sec));
          nextProgressLog += PROGRESS_LOG_INTERVAL_ROWS;
        }
      } while (rs.next());

      // dfw.close() flushes the final Avro block and closes bos -> countingOut -> channel.
      dfw.close();
      dfw = null;
      bos = null;
      channel = null;
      return new WriteOutcome(
          rowCount, countingOut.getCount(), true, datumWriter.getArrayNullElementsDropped());
    } catch (Throwable t) {
      closeQuietly(dfw != null ? dfw : (bos != null ? bos : channel), t);
      if (failedOutputDeleter != null) {
        try {
          failedOutputDeleter.delete();
        } catch (Throwable deleteErr) {
          LOG.warn("Best-effort cleanup failed for partial shard attempt", deleteErr);
        }
      }
      throw t;
    }
  }

  /** Writes a valid 0-row schema-bearing SNAPPY Avro file for completely empty tables. */
  public static long writeEmptySchemaAvro(TableSpec tableSpec, ChannelSupplier channelSupplier)
      throws IOException {
    CountingOutputStream countingOut =
        new CountingOutputStream(Channels.newOutputStream(channelSupplier.open()));
    BufferedOutputStream bos = new BufferedOutputStream(countingOut, OUTPUT_BUFFER_BYTES);
    try (DataFileWriter<ResultSet> dfw =
        new DataFileWriter<>(new ResultSetDatumWriter(tableSpec))) {
      dfw.setCodec(CodecFactory.snappyCodec());
      dfw.setSyncInterval(SYNC_INTERVAL_BYTES);
      dfw.create(tableSpec.toAvroSchema(), bos);
    }
    return countingOut.getCount();
  }

  private static void closeQuietly(Closeable closeable, Throwable primary) {
    if (closeable == null) {
      return;
    }
    try {
      closeable.close();
    } catch (Throwable suppressed) {
      primary.addSuppressed(suppressed);
    }
  }

  public static String formatTableDir(String outputPrefix, String tableName) {
    String trimmed = outputPrefix.trim();
    while (trimmed.endsWith("/")) {
      trimmed = trimmed.substring(0, trimmed.length() - 1);
    }
    return trimmed + "/tables/" + tableName;
  }

  /** Deterministic fallback shard URI (used for 0-row schema-only Avro files after barrier). */
  public static String formatShardPath(
      String outputPrefix, String tableName, int partitionIndex, int totalPartitions) {
    return String.format(
        "%s/%s-part-%05d-of-%05d.avro",
        formatTableDir(outputPrefix, tableName), tableName, partitionIndex, totalPartitions);
  }

  /** Per-attempt unique shard URI isolating concurrent speculative/retried workers. */
  public static String formatShardPath(
      String outputPrefix,
      String tableName,
      int partitionIndex,
      int totalPartitions,
      String attemptId) {
    return String.format(
        "%s/%s-part-%05d-of-%05d-%s.avro",
        formatTableDir(outputPrefix, tableName),
        tableName,
        partitionIndex,
        totalPartitions,
        attemptId);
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
