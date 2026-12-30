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

import com.google.cloud.Timestamp;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.options.Validation;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reshuffle;
import org.datacommons.export.SpannerClientFactory.SpannerTarget;

/**
 * Dataflow Flex Template entrypoint for schema-agnostic Cloud Spanner to SNAPPY Avro exports.
 *
 * <p>DAG: {@code Create -> DiscoverTablesFn -> PartitionFn -> Reshuffle -> ReadAndWriteShardFn ->
 * GroupByKey -> WriteExportSummaryFn}.
 */
public final class SpannerExporterMain {

  /** Pipeline options synchronized 1:1 with {@code export-metadata.json}. */
  public interface Options extends PipelineOptions {
    @Description("Source GCP project ID hosting the Cloud Spanner instance.")
    @Validation.Required
    String getSrcSpannerProjectId();

    void setSrcSpannerProjectId(String value);

    @Description("Source Cloud Spanner instance ID.")
    @Validation.Required
    String getSrcSpannerInstanceId();

    void setSrcSpannerInstanceId(String value);

    @Description("Source Cloud Spanner database ID.")
    @Validation.Required
    String getSrcSpannerDatabaseId();

    void setSrcSpannerDatabaseId(String value);

    @Description("Exact read snapshot timestamp in RFC3339 format (e.g., 2026-12-29T08:00:00Z).")
    @Validation.Required
    String getSnapshotTime();

    void setSnapshotTime(String value);

    @Description("Destination GCS prefix (tables written under <destGcsPrefix>/tables/<Table>/).")
    @Validation.Required
    String getDestGcsPrefix();

    void setDestGcsPrefix(String value);

    @Description(
        "Optional comma-separated list of table names to export; when blank, all committed base"
            + " tables are discovered.")
    @Default.String("")
    String getTables();

    void setTables(String value);

    @Description("Optional comma-separated list of table names to exclude.")
    @Default.String("")
    String getExcludeTables();

    void setExcludeTables(String value);
  }

  private SpannerExporterMain() {}

  public static void main(String[] args) {
    Options options = PipelineOptionsFactory.fromArgs(args).withValidation().as(Options.class);
    validateOptions(options);
    buildPipeline(options).run();
  }

  static void validateOptions(Options options) {
    requireNonBlank("--srcSpannerProjectId", options.getSrcSpannerProjectId());
    requireNonBlank("--srcSpannerInstanceId", options.getSrcSpannerInstanceId());
    requireNonBlank("--srcSpannerDatabaseId", options.getSrcSpannerDatabaseId());
    requireNonBlank("--destGcsPrefix", options.getDestGcsPrefix());
    parseRfc3339Timestamp(options.getSnapshotTime());
  }

  private static void requireNonBlank(String flagName, String value) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(flagName + " must not be blank");
    }
  }

  public static Timestamp parseRfc3339Timestamp(String rfc3339) {
    if (rfc3339 == null || rfc3339.isBlank()) {
      throw new IllegalArgumentException("snapshotTime must not be empty");
    }
    try {
      Instant instant = OffsetDateTime.parse(rfc3339.trim()).toInstant();
      return Timestamp.ofTimeSecondsAndNanos(instant.getEpochSecond(), instant.getNano());
    } catch (DateTimeParseException e) {
      throw new IllegalArgumentException("Invalid RFC3339 timestamp '" + rfc3339 + "'", e);
    }
  }

  /** Canonicalizes an RFC3339 timestamp string to UTC (ending in {@code Z}). */
  public static String canonicalizeSnapshotTime(String rfc3339) {
    return parseRfc3339Timestamp(rfc3339).toString();
  }

  static Pipeline buildPipeline(Options options) {
    Pipeline pipeline = Pipeline.create(options);
    String canonicalSnapshotTime = canonicalizeSnapshotTime(options.getSnapshotTime());
    SpannerTarget target =
        new SpannerTarget(
            options.getSrcSpannerProjectId().trim(),
            options.getSrcSpannerInstanceId().trim(),
            options.getSrcSpannerDatabaseId().trim());

    pipeline
        .apply("SeedDiscovery", Create.of("DISCOVER"))
        .apply(
            "DiscoverTables",
            ParDo.of(
                new DiscoverTablesFn(
                    target,
                    canonicalSnapshotTime,
                    options.getTables(),
                    options.getExcludeTables())))
        .apply("PartitionSpanner", ParDo.of(new PartitionFn(target, canonicalSnapshotTime)))
        .apply("ReshufflePartitions", Reshuffle.viaRandomKey())
        .apply(
            "ReadAndWriteAvroShards",
            ParDo.of(new ReadAndWriteShardFn(target, options.getDestGcsPrefix())))
        .apply("GroupShardsByTable", GroupByKey.create())
        .apply(
            "WriteExportSummaries",
            ParDo.of(new TableExportSummary.WriteExportSummaryFn(options.getDestGcsPrefix())));

    return pipeline;
  }
}
