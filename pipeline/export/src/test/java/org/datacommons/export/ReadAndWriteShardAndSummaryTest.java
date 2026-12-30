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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.ResultSets;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.Type;
import com.google.cloud.spanner.Value;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.avro.file.DataFileStream;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.datacommons.export.PartitionFn.PartitionTask;
import org.datacommons.export.ReadAndWriteShardFn.ShardResult;
import org.datacommons.export.TableSpec.ColumnSpec;
import org.datacommons.export.TableSpec.ColumnType;
import org.datacommons.export.TableSpec.ReadMode;
import org.datacommons.export.TableSpec.ScalarType;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Unit tests for shard writing, failure cleanup, duplicate dedup, and {@link TableExportSummary}.
 */
@RunWith(JUnit4.class)
public class ReadAndWriteShardAndSummaryTest {

  private static final TableSpec SIMPLE_SPEC =
      new TableSpec(
          "KeyValueStore",
          ReadMode.PARTITION_READ,
          List.of(
              new ColumnSpec(
                  "key", "STRING(1024)", ColumnType.scalar(ScalarType.STRING), false, false, false),
              new ColumnSpec(
                  "value", "JSON", ColumnType.scalar(ScalarType.JSON), true, false, false)));

  private static final Type STRUCT_TYPE =
      Type.struct(
          Type.StructField.of("key", Type.string()), Type.StructField.of("value", Type.json()));

  @Test
  public void writeShard_skipsEmptyPartitionWithoutOpeningChannel() throws IOException {
    AtomicInteger openCalls = new AtomicInteger();
    ReadAndWriteShardFn.WriteOutcome skipped =
        ReadAndWriteShardFn.writeShard(
            ResultSets.forRows(STRUCT_TYPE, List.of()),
            SIMPLE_SPEC,
            () -> {
              openCalls.incrementAndGet();
              return new RecordingChannel();
            },
            null,
            0,
            2,
            System.nanoTime(),
            null);

    assertEquals(0L, skipped.rowCount());
    assertEquals(0L, skipped.byteCount());
    assertFalse(skipped.fileWritten());
    assertEquals(0, openCalls.get());
  }

  @Test
  public void writeShard_closesChannelAndDeletesPartialAttemptOnMidStreamError() {
    ResultSet failingRs = mock(ResultSet.class);
    when(failingRs.next()).thenReturn(true, true).thenThrow(new RuntimeException("stream reset"));
    when(failingRs.getString(0)).thenReturn("k1", "k2");
    when(failingRs.isNull(1)).thenReturn(true, true);

    RecordingChannel channel = new RecordingChannel();
    AtomicBoolean deleted = new AtomicBoolean(false);
    assertThrows(
        RuntimeException.class,
        () ->
            ReadAndWriteShardFn.writeShard(
                failingRs,
                SIMPLE_SPEC,
                () -> channel,
                () -> deleted.set(true),
                0,
                1,
                System.nanoTime(),
                null));

    assertTrue("Channel must be closed on error to prevent FD/thread leaks", channel.closed.get());
    assertTrue("Failed unique attempt file must be deleted on error", deleted.get());
    assertTrue(
        ReadAndWriteShardFn.formatShardPath("gs://bucket/snap", "KeyValueStore", 0, 2, "a1b2c3d4")
            .endsWith("/tables/KeyValueStore/KeyValueStore-part-00000-of-00002-a1b2c3d4.avro"));
  }

  @Test
  public void writeShard_closesChannelAndDeletesPartialAttemptWhenHeaderWriteFails() {
    ResultSet singleRow =
        ResultSets.forRows(
            STRUCT_TYPE,
            List.of(
                Struct.newBuilder().set("key").to("k1").set("value").to(Value.json(null)).build()));
    AtomicBoolean channelClosed = new AtomicBoolean(false);
    WritableByteChannel failingChannel =
        new WritableByteChannel() {
          @Override
          public int write(ByteBuffer src) throws IOException {
            throw new IOException("header write failed");
          }

          @Override
          public boolean isOpen() {
            return !channelClosed.get();
          }

          @Override
          public void close() {
            channelClosed.set(true);
          }
        };
    AtomicBoolean deleted = new AtomicBoolean(false);

    IOException err =
        assertThrows(
            IOException.class,
            () ->
                ReadAndWriteShardFn.writeShard(
                    singleRow,
                    SIMPLE_SPEC,
                    () -> failingChannel,
                    () -> deleted.set(true),
                    0,
                    1,
                    System.nanoTime(),
                    null));

    assertEquals("header write failed", err.getMessage());
    assertTrue("Channel must be closed when Avro header write fails", channelClosed.get());
    assertTrue("Failed unique attempt file must be deleted on header error", deleted.get());
  }

  @Test
  public void finalizeTable_handlesEmptySentinelAndCanonicalizesUtcTimestamp() throws IOException {
    String prefix = "gs://test-bucket/snapshots/2026_12_29_08_00_00";
    PartitionTask sentinel = PartitionTask.emptySentinel(SIMPLE_SPEC, "2026-12-29T13:30:00+05:30");
    ShardResult sentinelShard =
        new ShardResult(
            sentinel.tableSpec(),
            sentinel.snapshotTime(),
            sentinel.partitionIndex(),
            sentinel.totalPartitions(),
            null,
            0L,
            0L,
            0L);

    List<String> writeOrder = new ArrayList<>();
    Map<String, RecordingChannel> files = new LinkedHashMap<>();

    TableExportSummary summary =
        TableExportSummary.finalizeTable(
            "KeyValueStore",
            List.of(sentinelShard),
            prefix,
            (uri, mimeType) -> {
              writeOrder.add(uri);
              RecordingChannel ch = new RecordingChannel();
              files.put(uri, ch);
              return ch;
            },
            null);

    String fallbackUri = prefix + "/tables/KeyValueStore/KeyValueStore-part-00000-of-00001.avro";
    String summaryUri = prefix + "/tables/KeyValueStore/_TABLE_EXPORT_SUMMARY.json";
    String successUri = prefix + "/tables/KeyValueStore/_SUCCESS";

    assertEquals(List.of(fallbackUri, summaryUri, successUri), writeOrder);
    assertEquals("2026-12-29T08:00:00Z", summary.snapshotTimeUtc());
    assertEquals(0L, summary.rowCount());
    assertEquals(1, summary.shardCount());
    assertTrue(summary.totalBytes() > 0);

    try (DataFileStream<GenericRecord> reader =
        new DataFileStream<>(
            new ByteArrayInputStream(files.get(fallbackUri).bytes()), new GenericDatumReader<>())) {
      assertEquals("snappy", reader.getMetaString("avro.codec"));
      assertFalse(reader.hasNext());
    }

    TableExportSummary parsed =
        TableExportSummary.parse(new String(files.get(summaryUri).bytes(), StandardCharsets.UTF_8));
    assertEquals("1.0", parsed.summaryVersion());
    assertEquals("2026-12-29T08:00:00Z", parsed.snapshotTimeUtc());
    assertEquals(fallbackUri, parsed.shards().get(0).uri());
  }

  @Test
  public void finalizeTable_deduplicatesSpeculativeAttemptsAndDeletesLosingUri()
      throws IOException {
    String prefix = "gs://test-bucket/snapshots/2026_12_29_08_00_00";
    String winnerUri =
        ReadAndWriteShardFn.formatShardPath(prefix, "KeyValueStore", 0, 1, "aaaa1111");
    String loserUri =
        ReadAndWriteShardFn.formatShardPath(prefix, "KeyValueStore", 0, 1, "bbbb2222");

    ShardResult winner =
        new ShardResult(SIMPLE_SPEC, "2026-12-29T08:00:00Z", 0, 1, winnerUri, 100L, 2048L, 12L);
    ShardResult loser =
        new ShardResult(SIMPLE_SPEC, "2026-12-29T08:00:00Z", 0, 1, loserUri, 100L, 2050L, 15L);

    List<String> deletedUris = new ArrayList<>();
    TableExportSummary summary =
        TableExportSummary.finalizeTable(
            "KeyValueStore",
            List.of(winner, loser),
            prefix,
            (uri, mime) -> new RecordingChannel(),
            deletedUris::add);

    assertEquals(100L, summary.rowCount());
    assertEquals(1, summary.shardCount());
    assertEquals(winnerUri, summary.shards().get(0).uri());
    assertEquals(2048L, summary.totalBytes());
    assertEquals(List.of(loserUri), deletedUris);
  }

  @Test
  public void finalizeTable_rejectsMissingPartitionsConflictingDuplicatesAndSchemaMismatch() {
    String prefix = "gs://test-bucket/snapshots/2026_12_29_08_00_00";
    AtomicInteger writes = new AtomicInteger();
    TableExportSummary.FileOutputFactory factory =
        (uri, mime) -> {
          writes.incrementAndGet();
          return new RecordingChannel();
        };

    List<ShardResult> missing =
        List.of(
            new ShardResult(
                SIMPLE_SPEC, "2026-12-29T08:00:00Z", 0, 3, "gs://a/0.avro", 10L, 100L, 5L),
            new ShardResult(
                SIMPLE_SPEC, "2026-12-29T08:00:00Z", 2, 3, "gs://a/2.avro", 5L, 50L, 4L));
    IllegalStateException missingErr =
        assertThrows(
            IllegalStateException.class,
            () ->
                TableExportSummary.finalizeTable("KeyValueStore", missing, prefix, factory, null));
    assertTrue(missingErr.getMessage().contains("missing 1 of 3 partitions"));

    List<ShardResult> conflict =
        List.of(
            new ShardResult(
                SIMPLE_SPEC, "2026-12-29T08:00:00Z", 0, 1, "gs://a/0-a.avro", 10L, 100L, 5L),
            new ShardResult(
                SIMPLE_SPEC, "2026-12-29T08:00:00Z", 0, 1, "gs://a/0-b.avro", 11L, 100L, 5L));
    assertThrows(
        IllegalStateException.class,
        () -> TableExportSummary.finalizeTable("KeyValueStore", conflict, prefix, factory, null));

    TableSpec differentSpec =
        new TableSpec(
            "KeyValueStore",
            ReadMode.PARTITION_READ,
            List.of(new ColumnSpec("key", ColumnType.scalar(ScalarType.STRING), false)));
    List<ShardResult> schemaMismatch =
        List.of(
            new ShardResult(
                SIMPLE_SPEC, "2026-12-29T08:00:00Z", 0, 2, "gs://a/0.avro", 10L, 100L, 5L),
            new ShardResult(
                differentSpec, "2026-12-29T08:00:00Z", 1, 2, "gs://a/1.avro", 5L, 50L, 4L));
    assertThrows(
        IllegalStateException.class,
        () ->
            TableExportSummary.finalizeTable(
                "KeyValueStore", schemaMismatch, prefix, factory, null));

    assertEquals("No files should be written when validation fails", 0, writes.get());
  }

  private static final class RecordingChannel implements WritableByteChannel {
    private final ByteArrayOutputStream baos = new ByteArrayOutputStream();
    final AtomicBoolean closed = new AtomicBoolean(false);

    @Override
    public int write(ByteBuffer src) {
      int len = src.remaining();
      byte[] buf = new byte[len];
      src.get(buf);
      baos.write(buf, 0, len);
      return len;
    }

    @Override
    public boolean isOpen() {
      return !closed.get();
    }

    @Override
    public void close() {
      closed.set(true);
    }

    byte[] bytes() {
      return baos.toByteArray();
    }
  }
}
