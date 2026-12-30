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
import static org.junit.Assert.assertThrows;

import com.google.cloud.Timestamp;
import com.google.cloud.spanner.BatchTransactionId;
import com.google.cloud.spanner.KeySet;
import com.google.cloud.spanner.Options;
import com.google.cloud.spanner.Partition;
import com.google.cloud.spanner.PartitionOptions;
import com.google.protobuf.ByteString;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.Serializable;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.util.List;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.datacommons.export.PartitionFn.PartitionTask;
import org.datacommons.export.ReadAndWriteShardFn.ShardResult;
import org.datacommons.export.TableSpec.ColumnSpec;
import org.datacommons.export.TableSpec.ColumnType;
import org.datacommons.export.TableSpec.ReadMode;
import org.datacommons.export.TableSpec.ScalarType;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for option validation, RFC3339 canonicalization, and Beam coder round-trips. */
@RunWith(JUnit4.class)
public class SpannerExporterMainTest {

  private static SpannerExporterMain.Options validOptions() {
    SpannerExporterMain.Options opts = PipelineOptionsFactory.as(SpannerExporterMain.Options.class);
    opts.setSrcSpannerProjectId("my-spanner-project");
    opts.setSrcSpannerInstanceId("my-instance");
    opts.setSrcSpannerDatabaseId("my_db");
    opts.setSnapshotTime("2026-12-29T08:00:00Z");
    opts.setDestGcsPrefix("gs://my-bucket/snapshots/2026_12_29_08_00_00");
    return opts;
  }

  @Test
  public void validateOptions_acceptsValidAndRejectsBlankRequiredFieldsOrBadTimestamp() {
    SpannerExporterMain.validateOptions(validOptions());

    SpannerExporterMain.Options blankProject = validOptions();
    blankProject.setSrcSpannerProjectId("   ");
    assertThrows(
        IllegalArgumentException.class, () -> SpannerExporterMain.validateOptions(blankProject));

    SpannerExporterMain.Options blankInstance = validOptions();
    blankInstance.setSrcSpannerInstanceId("");
    assertThrows(
        IllegalArgumentException.class, () -> SpannerExporterMain.validateOptions(blankInstance));

    SpannerExporterMain.Options blankDb = validOptions();
    blankDb.setSrcSpannerDatabaseId(null);
    assertThrows(
        IllegalArgumentException.class, () -> SpannerExporterMain.validateOptions(blankDb));

    SpannerExporterMain.Options blankPrefix = validOptions();
    blankPrefix.setDestGcsPrefix("");
    assertThrows(
        IllegalArgumentException.class, () -> SpannerExporterMain.validateOptions(blankPrefix));

    SpannerExporterMain.Options badTime = validOptions();
    badTime.setSnapshotTime("not-a-timestamp");
    assertThrows(
        IllegalArgumentException.class, () -> SpannerExporterMain.validateOptions(badTime));
  }

  @Test
  public void parseAndCanonicalizeRfc3339Timestamp_normalizesOffsetsAndPreservesNanos() {
    Timestamp utc = SpannerExporterMain.parseRfc3339Timestamp("2026-12-29T08:00:00.123456789Z");
    assertEquals(123_456_789, utc.getNanos());
    assertEquals("2026-12-29T08:00:00.123456789Z", utc.toString());

    assertEquals(
        "2026-12-29T08:00:00Z",
        SpannerExporterMain.canonicalizeSnapshotTime("2026-12-29T13:30:00+05:30"));
  }

  @Test
  public void serializableCoder_roundTripsTableSpecPartitionTaskAndShardResult() throws Exception {
    TableSpec spec =
        new TableSpec(
            "Observation",
            ReadMode.PARTITION_READ,
            List.of(
                new ColumnSpec(
                    "variable_measured",
                    "STRING(1024)",
                    ColumnType.scalar(ScalarType.STRING),
                    false,
                    false,
                    false)));

    assertEquals(spec, roundTrip(TableSpec.class, spec));

    PartitionTask sentinel = PartitionTask.emptySentinel(spec, "2026-12-29T08:00:00Z");
    assertEquals(sentinel, roundTrip(PartitionTask.class, sentinel));

    BatchTransactionId txnId =
        newBatchTransactionId(
            "projects/p/instances/i/databases/d/sessions/s1",
            ByteString.copyFromUtf8("txn-1"),
            Timestamp.ofTimeSecondsAndNanos(1_767_000_000L, 0));
    Partition partition = newReadPartition(spec);
    PartitionTask normalTask =
        new PartitionTask(spec, txnId, partition, 0, 2, "2026-12-29T08:00:00Z", false);
    assertEquals(normalTask, roundTrip(PartitionTask.class, normalTask));

    ShardResult shard =
        new ShardResult(
            spec,
            "2026-12-29T08:00:00Z",
            0,
            2,
            "gs://bucket/part-00000-of-00002-abcd1234.avro",
            50L,
            1024L,
            10L);
    assertEquals(shard, roundTrip(ShardResult.class, shard));
  }

  private static BatchTransactionId newBatchTransactionId(
      String sessionId, ByteString txnId, Timestamp ts) throws Exception {
    Constructor<BatchTransactionId> ctor =
        BatchTransactionId.class.getDeclaredConstructor(
            String.class, ByteString.class, Timestamp.class);
    ctor.setAccessible(true);
    return ctor.newInstance(sessionId, txnId, ts);
  }

  private static Partition newReadPartition(TableSpec spec) throws Exception {
    Method fromReadOpts =
        Options.class.getDeclaredMethod("fromReadOptions", Options.ReadOption[].class);
    fromReadOpts.setAccessible(true);
    Options readOptions =
        (Options)
            fromReadOpts.invoke(
                null, (Object) new Options.ReadOption[] {Options.dataBoostEnabled(true)});
    Method create =
        Partition.class.getDeclaredMethod(
            "createReadPartition",
            ByteString.class,
            PartitionOptions.class,
            String.class,
            String.class,
            KeySet.class,
            Iterable.class,
            Options.class);
    create.setAccessible(true);
    return (Partition)
        create.invoke(
            null,
            ByteString.copyFromUtf8("token-0"),
            PartitionOptions.getDefaultInstance(),
            spec.tableName(),
            null,
            KeySet.all(),
            spec.columnNames(),
            readOptions);
  }

  private static <T extends Serializable> T roundTrip(Class<T> type, T value) throws IOException {
    SerializableCoder<T> coder = SerializableCoder.of(type);
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    coder.encode(value, baos);
    return coder.decode(new ByteArrayInputStream(baos.toByteArray()));
  }
}
