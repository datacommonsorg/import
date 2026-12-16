package org.datacommons.ingestion.spanner;

import com.google.cloud.NoCredentials;
import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.DatabaseId;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.Options;
import com.google.cloud.spanner.Options.RpcPriority;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.SpannerOptions;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.Value;
import com.google.gson.Gson;
import java.io.Serializable;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.spanner.MutationGroup;
import org.apache.beam.sdk.io.gcp.spanner.SpannerConfig;
import org.apache.beam.sdk.io.gcp.spanner.SpannerIO;
import org.apache.beam.sdk.io.gcp.spanner.SpannerWriteResult;
import org.apache.beam.sdk.options.ValueProvider;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.datacommons.ingestion.data.Edge;
import org.datacommons.ingestion.data.Node;
import org.datacommons.ingestion.data.Observation;
import org.datacommons.ingestion.data.TimeSeries;
import org.datacommons.ingestion.spanner.model.EdgeRecord;
import org.datacommons.ingestion.spanner.model.NodeRecord;
import org.datacommons.ingestion.spanner.model.ObservationRecord;
import org.datacommons.ingestion.spanner.model.TimeSeriesRecord;
import org.joda.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SpannerClient implements Serializable {
  private static final Logger LOGGER = LoggerFactory.getLogger(SpannerClient.class);
  private static final Gson GSON = new Gson();

  // 1 MiB / 2,000-row / 5,000-mutation batches maximize single-split Spanner commit throughput
  // when combined with SpannerKeyRangePartition (which delivers contiguous PK-sorted rows per
  // worker).
  private static final int SPANNER_BATCH_SIZE_BYTES = 1024 * 1024;
  // Maximum size for a single string column value in Spanner (characters)
  public static final int MAX_SPANNER_STRING_COLUMN_SIZE = 2621440;
  // Maximum size for a single bytes column value in Spanner (10MB)
  public static final int MAX_SPANNER_COLUMN_SIZE = 10 * 1024 * 1024;
  private static final int SPANNER_MAX_NUM_ROWS = 2000;
  private static final int SPANNER_MAX_NUM_MUTATIONS = 5000;
  // Grouping factor 1 avoids SpannerIO.write()'s redundant GatherSortCreateBatches 1 GiB/thread
  // buffer since SpannerKeyRangePartition already groups and sorts by exact Spanner PK per bucket.
  static final int SPANNER_GROUPING_FACTOR = 1;
  private static final int DEFAULT_ASYNC_SPANNER_MAX_IN_FLIGHT =
      AsyncSpannerWrite.DEFAULT_MAX_IN_FLIGHT;
  // Commit deadline for spanner writes. Use large value for bigger batches.
  private static final int SPANNER_COMMIT_DEADLINE_SECONDS = 120;
  // Timeout for Partitioned DML deletes (e.g., TimeSeries/Edge cascade deletes).
  private static final int PARTITIONED_DML_TIMEOUT_HOURS = 6;

  /**
   * Request priority for batch RPCs issued directly through a {@link DatabaseClient} (e.g.
   * Partitioned DML deletes) so that they yield CPU to online serving. Spanner treats an unset
   * priority as HIGH. {@link #getReadTransform()} and {@link #getWriteTransform()} set the same
   * priority through {@code withLowPriority()}.
   */
  public static final Options.ReadQueryUpdateTransactionOption LOW_PRIORITY =
      Options.priority(RpcPriority.LOW);

  private final String gcpProjectId;
  private final String spannerInstanceId;
  private final String spannerDatabaseId;
  private final String nodeTableName;
  private final String edgeTableName;
  private final String timeSeriesTableName;
  private final String observationTableName;
  private final int numShards;
  private final String emulatorHost;
  private final boolean asyncSpannerWrite;
  private final int asyncSpannerMaxInFlight;

  protected SpannerClient(Builder builder) {
    this.gcpProjectId = builder.gcpProjectId;
    this.spannerInstanceId = builder.spannerInstanceId;
    this.spannerDatabaseId = builder.spannerDatabaseId;
    this.nodeTableName = builder.nodeTableName;
    this.edgeTableName = builder.edgeTableName;
    this.timeSeriesTableName = builder.timeSeriesTableName;
    this.observationTableName = builder.observationTableName;
    this.numShards = builder.numShards;
    this.emulatorHost = builder.emulatorHost;
    this.asyncSpannerWrite = builder.asyncSpannerWrite;
    this.asyncSpannerMaxInFlight = builder.asyncSpannerMaxInFlight;
  }

  /**
   * Helper method to write mutations to Spanner.
   *
   * @param pipeline The Beam pipeline.
   * @param name The name prefix for the transforms (e.g., "Node", "Edge").
   * @param mutations The PCollection of mutations to write.
   * @return The result of the Spanner write operation.
   */
  public SpannerWriteResult writeMutations(
      Pipeline pipeline, String name, PCollection<Mutation> mutations) {
    return mutations.apply(name, getWriteTransform());
  }

  public PCollection<Void> writeMutationGroups(
      Pipeline pipeline, String name, PCollection<MutationGroup> mutationGroups) {
    if (asyncSpannerWrite) {
      return mutationGroups.apply(name, getAsyncWriteTransform());
    }
    return mutationGroups.apply(name, getWriteTransform().grouped()).getOutput();
  }

  public PCollection<Void> deleteDataForImport(
      Pipeline pipeline, String importName, String tableName, String columnName) {
    String stageName = tableName + "-" + importName.replaceFirst("^dc/base/", "");
    return pipeline
        .apply("StartDelete" + stageName, Create.of(importName))
        .apply(
            "ExecuteDelete" + stageName,
            ParDo.of(new DeleteByColumnFn(this, tableName, columnName)));
  }

  static class DeleteByColumnFn extends DoFn<String, Void> {
    private final SpannerClient spannerClient;
    private final String tableName;
    private final String columnName;

    public DeleteByColumnFn(SpannerClient spannerClient, String tableName, String columnName) {
      this.spannerClient = spannerClient;
      this.tableName = tableName;
      this.columnName = columnName;
    }

    @ProcessElement
    public void processElement(ProcessContext c) {
      String value = c.element();
      try (Spanner spanner = spannerClient.createSpanner()) {
        DatabaseClient dbClient = spannerClient.getDatabaseClient(spanner);
        String dml =
            String.format("DELETE FROM %s WHERE %s = @%s", tableName, columnName, columnName);
        Statement statement = Statement.newBuilder(dml).bind(columnName).to(value).build();
        long rowCount = dbClient.executePartitionedUpdate(statement, LOW_PRIORITY);
        LOGGER.info("Deleted {} rows from {} for {} {}", rowCount, tableName, columnName, value);
        c.output(null);
      }
    }
  }

  public SpannerIO.Read getReadTransform() {
    return getReadTransform(/* useDataBoost= */ false);
  }

  public SpannerIO.Read getReadTransform(boolean useDataBoost) {
    SpannerConfig config =
        SpannerConfig.create()
            .withProjectId(gcpProjectId)
            .withInstanceId(spannerInstanceId)
            .withDatabaseId(spannerDatabaseId)
            .withRpcPriority(RpcPriority.LOW);
    if (emulatorHost != null && !emulatorHost.trim().isEmpty()) {
      config = config.withEmulatorHost(ValueProvider.StaticValueProvider.of(emulatorHost.trim()));
    } else if (useDataBoost) {
      config = config.withDataBoostEnabled(ValueProvider.StaticValueProvider.of(true));
    }
    return SpannerIO.read().withSpannerConfig(config);
  }

  public Spanner createSpanner() {
    SpannerOptions.Builder builder =
        SpannerOptions.newBuilder()
            .setProjectId(gcpProjectId)
            .setPartitionedDmlTimeoutDuration(
                java.time.Duration.ofHours(PARTITIONED_DML_TIMEOUT_HOURS));
    if (emulatorHost != null && !emulatorHost.trim().isEmpty()) {
      builder.setEmulatorHost(emulatorHost.trim());
      builder.setCredentials(NoCredentials.getInstance());
    }
    return builder.build().getService();
  }

  public DatabaseClient getDatabaseClient(Spanner spanner) {
    return spanner.getDatabaseClient(
        DatabaseId.of(gcpProjectId, spannerInstanceId, spannerDatabaseId));
  }

  /**
   * Returns whether a top-level table exists in the database.
   *
   * <p>Consults {@code INFORMATION_SCHEMA} rather than probing the table, so a transient error is
   * never mistaken for a missing table: anything other than a definitive answer propagates.
   */
  public boolean tableExists(String tableName) {
    Statement statement =
        Statement.newBuilder(
                "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES"
                    + " WHERE TABLE_SCHEMA = '' AND TABLE_NAME = @tableName")
            .bind("tableName")
            .to(tableName)
            .build();
    try (Spanner spanner = createSpanner();
        ResultSet resultSet =
            getDatabaseClient(spanner).singleUse().executeQuery(statement, LOW_PRIORITY)) {
      return resultSet.next() && resultSet.getLong(0) > 0;
    }
  }

  public SpannerConfig getWriteSpannerConfig() {
    SpannerConfig config =
        SpannerConfig.create()
            .withProjectId(gcpProjectId)
            .withInstanceId(spannerInstanceId)
            .withDatabaseId(ValueProvider.StaticValueProvider.of(spannerDatabaseId))
            .withCommitDeadline(Duration.standardSeconds(SPANNER_COMMIT_DEADLINE_SECONDS))
            .withRpcPriority(RpcPriority.LOW);
    if (emulatorHost != null && !emulatorHost.trim().isEmpty()) {
      config = config.withEmulatorHost(ValueProvider.StaticValueProvider.of(emulatorHost.trim()));
    }
    return config;
  }

  public AsyncSpannerWrite getAsyncWriteTransform() {
    return AsyncSpannerWrite.builder()
        .spannerConfig(getWriteSpannerConfig())
        .maxBatchRows(SPANNER_MAX_NUM_ROWS)
        .maxBatchMutations(SPANNER_MAX_NUM_MUTATIONS)
        .maxBatchBytes(SPANNER_BATCH_SIZE_BYTES)
        .maxInFlight(asyncSpannerMaxInFlight)
        .build();
  }

  public SpannerIO.Write getWriteTransform() {
    SpannerIO.Write write =
        SpannerIO.write()
            .withProjectId(gcpProjectId)
            .withInstanceId(spannerInstanceId)
            .withDatabaseId(ValueProvider.StaticValueProvider.of(spannerDatabaseId))
            .withBatchSizeBytes(SPANNER_BATCH_SIZE_BYTES)
            .withMaxNumRows(SPANNER_MAX_NUM_ROWS)
            .withGroupingFactor(SPANNER_GROUPING_FACTOR)
            .withMaxNumMutations(SPANNER_MAX_NUM_MUTATIONS)
            .withCommitDeadline(Duration.standardSeconds(SPANNER_COMMIT_DEADLINE_SECONDS))
            .withLowPriority();

    if (emulatorHost != null) {
      write = write.withEmulatorHost(emulatorHost);
    }
    return write;
  }

  public Mutation toNodeMutation(Node node) {
    // Only update subject_id for provisional nodes.
    if (node.getTypes().size() == 1 && node.getTypes().contains("ProvisionalNode")) {
      return Mutation.newInsertOrUpdateBuilder(nodeTableName)
          .set(NodeRecord.COL_SUBJECT_ID)
          .to(node.getSubjectId())
          .set(NodeRecord.COL_LAST_UPDATE_TIMESTAMP)
          .to(Value.COMMIT_TIMESTAMP)
          .build();
    }
    return NodeRecord.from(node).toMutation(this.nodeTableName);
  }

  public Mutation toEdgeMutation(Edge edge) {
    return EdgeRecord.from(edge).toMutation(this.edgeTableName);
  }

  public Mutation toTimeSeriesMutation(TimeSeries obs) {
    return TimeSeriesRecord.from(obs).toMutation(this.timeSeriesTableName);
  }

  public Mutation toObservationMutation(Observation obs) {
    return ObservationRecord.from(obs).toMutation(this.observationTableName);
  }

  /**
   * Returns a string mutation value from a mutation map.
   *
   * <p>Prefer using this method when multiple mutation values are to be fetched from a given
   * mutation. Call mutation.asMap() on the mutation and then call this method by passing the map.
   * This is more efficient since asMap() iterates over the columns and creates a new map each time.
   *
   * <p>Example usage: <code>
   *     Mutation mutation = ...;
   *     var mutationMap = mutation.asMap();
   *     var value1 = getMutationValue(mutationMap, "column1");
   *     var value2 = getMutationValue(mutationMap, "column2");
   *     ...
   *     var valueN = getMutationValue(mutationMap, "columnN");
   * </code>
   */
  public static String getMutationValue(Map<String, Value> mutationMap, String columnName) {
    return mutationMap.getOrDefault(columnName, Value.string("")).getString();
  }

  public String getGcpProjectId() {
    return gcpProjectId;
  }

  public String getSpannerInstanceId() {
    return spannerInstanceId;
  }

  public String getSpannerDatabaseId() {
    return spannerDatabaseId;
  }

  public String getNodeTableName() {
    return nodeTableName;
  }

  public String getEdgeTableName() {
    return edgeTableName;
  }

  public String getTimeSeriesTableName() {
    return timeSeriesTableName;
  }

  public String getObservationTableName() {
    return observationTableName;
  }

  public String getEmulatorHost() {
    return emulatorHost;
  }

  public boolean isAsyncSpannerWrite() {
    return asyncSpannerWrite;
  }

  public int getAsyncSpannerMaxInFlight() {
    return asyncSpannerMaxInFlight;
  }

  /**
   * Prepares a SQL query for SpannerIO partitioned reads by conditionally prepending the
   * emulator-specific hint ({@code @{spanner_emulator.disable_query_partitionability_check=true}})
   * when running against the Cloud Spanner Emulator. In production Cloud Spanner, standard SQL is
   * preserved.
   */
  public String formatPartitionQuery(String format, Object... args) {
    String query = (args == null || args.length == 0) ? format : String.format(format, args);
    if (emulatorHost != null && !emulatorHost.trim().isEmpty()) {
      return "@{spanner_emulator.disable_query_partitionability_check=true} " + query;
    }
    return query;
  }

  public static Builder builder() {
    return new Builder();
  }

  @Override
  public String toString() {
    return String.format(
        "SpannerClient{"
            + "gcpProjectId='%s', "
            + "spannerInstanceId='%s', "
            + "spannerDatabaseId='%s', "
            + "nodeTableName='%s', "
            + "edgeTableName='%s', "
            + "timeSeriesTableName='%s', "
            + "observationTableName='%s'"
            + "}",
        gcpProjectId,
        spannerInstanceId,
        spannerDatabaseId,
        nodeTableName,
        edgeTableName,
        timeSeriesTableName,
        observationTableName);
  }

  public static class Builder {
    private String gcpProjectId;
    private String spannerInstanceId;
    private String spannerDatabaseId;
    private String nodeTableName = "Node";
    private String edgeTableName = "Edge";
    private String timeSeriesTableName = "TimeSeries";
    private String observationTableName = "Observation";
    private int numShards = 0;
    private String emulatorHost;
    private boolean asyncSpannerWrite = true;
    private int asyncSpannerMaxInFlight = DEFAULT_ASYNC_SPANNER_MAX_IN_FLIGHT;

    private Builder() {}

    public Builder gcpProjectId(String gcpProjectId) {
      this.gcpProjectId = gcpProjectId;
      return this;
    }

    public Builder spannerInstanceId(String spannerInstanceId) {
      this.spannerInstanceId = spannerInstanceId;
      return this;
    }

    public Builder spannerDatabaseId(String spannerDatabaseId) {
      this.spannerDatabaseId = spannerDatabaseId;
      return this;
    }

    public Builder nodeTableName(String nodeTableName) {
      this.nodeTableName = nodeTableName;
      return this;
    }

    public Builder edgeTableName(String edgeTableName) {
      this.edgeTableName = edgeTableName;
      return this;
    }

    public Builder timeSeriesTableName(String timeSeriesTableName) {
      this.timeSeriesTableName = timeSeriesTableName;
      return this;
    }

    public Builder observationTableName(String observationTableName) {
      this.observationTableName = observationTableName;
      return this;
    }

    public Builder numShards(int numShards) {
      this.numShards = numShards;
      return this;
    }

    public Builder emulatorHost(String emulatorHost) {
      this.emulatorHost = emulatorHost;
      return this;
    }

    public Builder asyncSpannerWrite(boolean asyncSpannerWrite) {
      this.asyncSpannerWrite = asyncSpannerWrite;
      return this;
    }

    public Builder asyncSpannerMaxInFlight(int asyncSpannerMaxInFlight) {
      this.asyncSpannerMaxInFlight = asyncSpannerMaxInFlight;
      return this;
    }

    public SpannerClient build() {
      return new SpannerClient(this);
    }
  }
}
