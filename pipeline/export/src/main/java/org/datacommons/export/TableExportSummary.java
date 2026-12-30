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

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.Channels;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.stream.IntStream;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.io.fs.MoveOptions;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.KV;
import org.datacommons.export.ReadAndWriteShardFn.ShardResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Per-table {@code _TABLE_EXPORT_SUMMARY.json} record, atomic finalization (partition completeness
 * check, duplicate attempt dedup + loser cleanup, 0-row fallback Avro, {@code
 * _TABLE_EXPORT_SUMMARY.json} strictly before {@code _SUCCESS}), and Beam {@link
 * WriteExportSummaryFn}.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record TableExportSummary(
    @JsonProperty("summary_version") String summaryVersion,
    @JsonProperty("snapshot_time_utc") String snapshotTimeUtc,
    @JsonProperty("table_name") String tableName,
    @JsonProperty("read_mode") String readMode,
    @JsonProperty("columns") List<ColumnEntry> columns,
    @JsonProperty("row_count") long rowCount,
    @JsonProperty("shard_count") int shardCount,
    @JsonProperty("total_partitions") int totalPartitions,
    @JsonProperty("empty_partitions") int emptyPartitions,
    @JsonProperty("total_bytes") long totalBytes,
    @JsonProperty("avro_codec") String avroCodec,
    @JsonProperty("sync_interval_bytes") int syncIntervalBytes,
    @JsonProperty("avro_schema_sha256") String avroSchemaSha256,
    @JsonProperty("avro_schema") String avroSchema,
    @JsonProperty("exporter_version") String exporterVersion,
    @JsonProperty("shards") List<ShardEntry> shards) {

  public static final String SUMMARY_VERSION = "1.0";
  public static final String SUMMARY_FILENAME = "_TABLE_EXPORT_SUMMARY.json";
  public static final String SUCCESS_FILENAME = "_SUCCESS";

  private static final Logger LOG = LoggerFactory.getLogger(TableExportSummary.class);
  private static final ObjectMapper MAPPER =
      new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
  private static final String EXPORTER_VERSION = loadExporterVersion();

  @FunctionalInterface
  public interface FileOutputFactory {
    WritableByteChannel open(String uri, String mimeType) throws IOException;
  }

  /** Best-effort deleter used to clean up losing duplicate shard files after dedup. */
  @FunctionalInterface
  public interface FileDeleter {
    void delete(String uri) throws IOException;
  }

  @JsonIgnoreProperties(ignoreUnknown = true)
  public record ColumnEntry(
      @JsonProperty("name") String name,
      @JsonProperty("spanner_type") String spannerType,
      @JsonProperty("nullable") boolean nullable,
      @JsonProperty("generated") boolean generated,
      @JsonProperty("stored") boolean stored) {}

  @JsonIgnoreProperties(ignoreUnknown = true)
  public record ShardEntry(
      @JsonProperty("partition_index") int partitionIndex,
      @JsonProperty("uri") String uri,
      @JsonProperty("row_count") long rowCount,
      @JsonProperty("byte_count") long byteCount) {}

  /** Beam barrier {@code DoFn} finalizing each exported table after {@code GroupByKey}. */
  public static final class WriteExportSummaryFn
      extends DoFn<KV<String, Iterable<ShardResult>>, String> {
    private static final long serialVersionUID = 1L;
    private final String outputPrefix;
    private final Counter tablesCompleted =
        Metrics.counter(WriteExportSummaryFn.class, "tables_completed");

    public WriteExportSummaryFn(String outputPrefix) {
      this.outputPrefix = outputPrefix;
    }

    @ProcessElement
    public void processElement(
        @Element KV<String, Iterable<ShardResult>> tableShards, OutputReceiver<String> out)
        throws IOException {
      String table = tableShards.getKey();
      TableExportSummary summary =
          finalizeTable(
              table,
              tableShards.getValue(),
              outputPrefix,
              (uri, mime) -> FileSystems.create(FileSystems.matchNewResource(uri, false), mime),
              uri ->
                  FileSystems.delete(
                      List.of(FileSystems.matchNewResource(uri, false)),
                      MoveOptions.StandardMoveOptions.IGNORE_MISSING_FILES));
      tablesCompleted.inc();
      String summaryUri =
          ReadAndWriteShardFn.formatTableDir(outputPrefix, table) + "/" + SUMMARY_FILENAME;
      LOG.info(
          "Finalized {}: rows={}, shards={}, bytes={}",
          table,
          summary.rowCount(),
          summary.shardCount(),
          summary.totalBytes());
      out.output(summaryUri);
    }
  }

  public static ObjectMapper objectMapper() {
    return MAPPER;
  }

  public static TableExportSummary parse(String json) throws IOException {
    return MAPPER.readValue(json, TableExportSummary.class);
  }

  public static TableExportSummary finalizeTable(
      String tableName,
      Iterable<ShardResult> shardResults,
      String outputPrefix,
      FileOutputFactory outputFactory,
      FileDeleter fileDeleter)
      throws IOException {
    Map<Integer, ShardResult> byIndex = new TreeMap<>();
    List<String> losingShardUris = new ArrayList<>();
    TableSpec tableSpec = null;
    String canonicalSnapshotTime = null;
    int expectedTotal = -1;

    for (ShardResult sr : shardResults) {
      String shardUtc = SpannerExporterMain.canonicalizeSnapshotTime(sr.snapshotTime());
      if (tableSpec == null) {
        tableSpec = sr.tableSpec();
        canonicalSnapshotTime = shardUtc;
        expectedTotal = sr.totalPartitions();
      } else if (!canonicalSnapshotTime.equals(shardUtc)
          || expectedTotal != sr.totalPartitions()
          || !tableSpec.equals(sr.tableSpec())) {
        throw new IllegalStateException("Inconsistent shard metadata or schema for " + tableName);
      }

      ShardResult prev = byIndex.get(sr.partitionIndex());
      if (prev != null) {
        if (prev.rowCount() != sr.rowCount()) {
          throw new IllegalStateException(
              "Conflicting duplicate ShardResult for " + tableName + " #" + sr.partitionIndex());
        }
        if (prev.shardUri() == null && sr.shardUri() != null) {
          byIndex.put(sr.partitionIndex(), sr);
        } else if (sr.shardUri() != null && !sr.shardUri().equals(prev.shardUri())) {
          losingShardUris.add(sr.shardUri());
        }
      } else {
        byIndex.put(sr.partitionIndex(), sr);
      }
    }

    if (tableSpec == null || expectedTotal <= 0) {
      throw new IllegalStateException("No shard results received for " + tableName);
    }
    List<Integer> missing =
        IntStream.range(0, expectedTotal).filter(i -> !byIndex.containsKey(i)).boxed().toList();
    if (!missing.isEmpty()) {
      throw new IllegalStateException(
          "Incomplete export for "
              + tableName
              + ": missing "
              + missing.size()
              + " of "
              + expectedTotal
              + " partitions (first missing: "
              + missing.get(0)
              + ")");
    }

    // Best-effort cleanup of losing duplicate attempt URIs so tables/<Table>/*.avro matches
    // summary.
    if (fileDeleter != null) {
      for (String loserUri : losingShardUris) {
        try {
          fileDeleter.delete(loserUri);
        } catch (IOException | RuntimeException e) {
          LOG.warn("Best-effort delete failed for duplicate shard {}", loserUri, e);
        }
      }
    }

    long totalRows = byIndex.values().stream().mapToLong(ShardResult::rowCount).sum();
    int emptyPartitions = (int) byIndex.values().stream().filter(sr -> sr.rowCount() == 0).count();
    List<ShardEntry> shards =
        byIndex.values().stream()
            .filter(sr -> sr.shardUri() != null)
            .map(
                sr ->
                    new ShardEntry(
                        sr.partitionIndex(), sr.shardUri(), sr.rowCount(), sr.byteCount()))
            .toList();
    long totalBytes = shards.stream().mapToLong(ShardEntry::byteCount).sum();

    // Guarantee at least one valid schema-bearing Avro file for empty tables.
    if (shards.isEmpty()) {
      String fallbackUri = ReadAndWriteShardFn.formatShardPath(outputPrefix, tableName, 0, 1);
      totalBytes =
          ReadAndWriteShardFn.writeEmptySchemaAvro(
              tableSpec, () -> outputFactory.open(fallbackUri, "application/octet-stream"));
      shards = List.of(new ShardEntry(0, fallbackUri, 0L, totalBytes));
    }

    String avroSchemaJson = tableSpec.toAvroSchema().toString();
    List<ColumnEntry> cols =
        tableSpec.columns().stream()
            .map(
                c ->
                    new ColumnEntry(
                        c.name(), c.spannerType(), c.nullable(), c.generated(), c.stored()))
            .toList();

    TableExportSummary summary =
        new TableExportSummary(
            SUMMARY_VERSION,
            canonicalSnapshotTime,
            tableName,
            tableSpec.readMode().name(),
            cols,
            totalRows,
            shards.size(),
            expectedTotal,
            emptyPartitions,
            totalBytes,
            "snappy",
            ReadAndWriteShardFn.SYNC_INTERVAL_BYTES,
            SpannerSchemaToAvro.sha256Hex(avroSchemaJson),
            avroSchemaJson,
            EXPORTER_VERSION,
            List.copyOf(shards));

    String tableDir = ReadAndWriteShardFn.formatTableDir(outputPrefix, tableName);
    writeUtf8Atomically(
        outputFactory,
        tableDir + "/" + SUMMARY_FILENAME,
        "application/json",
        MAPPER.writeValueAsString(summary) + "\n");
    writeUtf8Atomically(outputFactory, tableDir + "/" + SUCCESS_FILENAME, "text/plain", "");
    return summary;
  }

  private static void writeUtf8Atomically(
      FileOutputFactory outputFactory, String uri, String mimeType, String content)
      throws IOException {
    try (OutputStream out = Channels.newOutputStream(outputFactory.open(uri, mimeType))) {
      out.write(content.getBytes(StandardCharsets.UTF_8));
    }
  }

  private static String loadExporterVersion() {
    try (InputStream in = TableExportSummary.class.getResourceAsStream("/git.properties")) {
      if (in != null) {
        Properties props = new Properties();
        props.load(in);
        String commit = props.getProperty("git.commit.id.abbrev");
        if (commit != null && !commit.isBlank()) {
          return commit.trim();
        }
      }
    } catch (IOException ignored) {
      // Best-effort commit lookup.
    }
    return "unknown";
  }
}
