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

import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.ReadOnlyTransaction;
import com.google.cloud.spanner.TimestampBound;
import io.grpc.Context;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.beam.sdk.transforms.DoFn;
import org.datacommons.export.SpannerClientFactory.SharedSpannerHandle;
import org.datacommons.export.SpannerClientFactory.SpannerTarget;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Resolves tables to export at {@code snapshotTime}: uses the explicit comma-separated list of
 * table names in {@code --tables} if provided, or auto-discovers all committed base tables from
 * {@code INFORMATION_SCHEMA.TABLES}, then applies the comma-separated list of table names in {@code
 * --excludeTables}.
 */
public final class DiscoverTablesFn extends DoFn<String, String> {

  private static final long serialVersionUID = 1L;
  private static final Logger LOG = LoggerFactory.getLogger(DiscoverTablesFn.class);

  private final SpannerTarget target;
  private final String snapshotTime;
  private final String tablesList;
  private final String excludeTablesList;

  private transient SharedSpannerHandle spannerHandle;
  private transient DatabaseClient databaseClient;

  public DiscoverTablesFn(
      SpannerTarget target, String snapshotTime, String tablesList, String excludeTablesList) {
    this.target = target;
    this.snapshotTime = snapshotTime;
    this.tablesList = tablesList;
    this.excludeTablesList = excludeTablesList;
  }

  @Setup
  public void setup() {
    this.spannerHandle = SpannerClientFactory.acquireShared(target);
    this.databaseClient = spannerHandle.spanner().getDatabaseClient(target.toDatabaseId());
  }

  @ProcessElement
  public void processElement(@Element String ignoredSeed, OutputReceiver<String> out) {
    List<String> candidates = parseTableList(tablesList);
    if (candidates.isEmpty()) {
      Context timeoutCtx = SpannerClientFactory.createTimeoutContext();
      Context prevCtx = timeoutCtx.attach();
      try {
        com.google.cloud.Timestamp readTs = SpannerExporterMain.parseRfc3339Timestamp(snapshotTime);
        try (ReadOnlyTransaction txn =
            databaseClient.readOnlyTransaction(TimestampBound.ofReadTimestamp(readTs))) {
          candidates = TableSpec.discoverTables(txn);
        }
      } finally {
        timeoutCtx.detach(prevCtx);
      }
      if (candidates.isEmpty()) {
        throw new IllegalStateException(
            "No committed base tables found in Spanner database at " + snapshotTime);
      }
      LOG.info("Auto-discovered {} committed base tables at {}", candidates.size(), snapshotTime);
    }

    List<String> filtered = applyExclusions(candidates, parseTableList(excludeTablesList));
    if (filtered.isEmpty()) {
      throw new IllegalStateException(
          "No tables remaining after applying --excludeTables ("
              + excludeTablesList
              + ") to "
              + candidates.size()
              + " table(s).");
    }
    LOG.info("Exporting {} tables: {}", filtered.size(), filtered);
    filtered.forEach(out::output);
  }

  @Teardown
  public void teardown() {
    if (spannerHandle != null) {
      spannerHandle.close();
      spannerHandle = null;
      databaseClient = null;
    }
  }

  /** Parses a comma-separated list of table names, trimming whitespace and deduplicating. */
  public static List<String> parseTableList(String commaSeparated) {
    if (commaSeparated == null || commaSeparated.isBlank()) {
      return List.of();
    }
    return Arrays.stream(commaSeparated.split(","))
        .map(String::trim)
        .filter(s -> !s.isEmpty())
        .distinct()
        .toList();
  }

  public static List<String> applyExclusions(List<String> tables, List<String> excluded) {
    if (excluded == null || excluded.isEmpty()) {
      return List.copyOf(tables);
    }
    Set<String> excludedLower =
        excluded.stream().map(s -> s.toLowerCase(Locale.ROOT)).collect(Collectors.toSet());
    return tables.stream()
        .filter(table -> !excludedLower.contains(table.toLowerCase(Locale.ROOT)))
        .toList();
  }
}
