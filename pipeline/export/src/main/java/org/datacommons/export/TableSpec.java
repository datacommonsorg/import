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

import com.google.cloud.spanner.Options;
import com.google.cloud.spanner.ReadContext;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Statement;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.stream.Collectors;
import org.apache.avro.Schema;

/**
 * Serializable Spanner table specification dynamically discovered from {@code INFORMATION_SCHEMA}
 * at {@code snapshotTime}. Zero table or column definitions are hardcoded.
 */
public record TableSpec(String tableName, ReadMode readMode, List<ColumnSpec> columns)
    implements Serializable {

  private static final long serialVersionUID = 1L;

  static final String DISCOVER_TABLES_SQL =
      "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES "
          + "WHERE TABLE_SCHEMA = '' AND TABLE_TYPE = 'BASE TABLE' "
          + "AND SPANNER_STATE = 'COMMITTED' ORDER BY TABLE_NAME";

  static final String DISCOVER_COLUMNS_SQL =
      "SELECT COLUMN_NAME, SPANNER_TYPE, IS_NULLABLE, IS_GENERATED, IS_STORED, "
          + "IS_HIDDEN, SPANNER_STATE "
          + "FROM INFORMATION_SCHEMA.COLUMNS "
          + "WHERE TABLE_SCHEMA = '' AND TABLE_NAME = @tableName "
          + "ORDER BY ORDINAL_POSITION";

  public TableSpec {
    Objects.requireNonNull(tableName, "tableName");
    Objects.requireNonNull(readMode, "readMode");
    if (columns == null || columns.isEmpty()) {
      throw new IllegalArgumentException("columns must not be empty for table " + tableName);
    }
    columns = List.copyOf(columns);
  }

  public enum ScalarType {
    STRING,
    JSON,
    TIMESTAMP,
    DATE,
    INT64,
    FLOAT64,
    FLOAT32,
    BOOL,
    BYTES,
    NUMERIC,
    UUID
  }

  public record ColumnType(ScalarType scalarType, boolean array) implements Serializable {
    private static final long serialVersionUID = 1L;

    public ColumnType {
      Objects.requireNonNull(scalarType, "scalarType");
    }

    public static ColumnType scalar(ScalarType type) {
      return new ColumnType(type, false);
    }

    public static ColumnType arrayOf(ScalarType elementType) {
      return new ColumnType(elementType, true);
    }
  }

  public enum ReadMode {
    PARTITION_READ,
    PARTITION_QUERY
  }

  public record ColumnSpec(
      String name,
      String spannerType,
      ColumnType type,
      boolean nullable,
      boolean generated,
      boolean stored)
      implements Serializable {
    private static final long serialVersionUID = 1L;

    public ColumnSpec {
      Objects.requireNonNull(name, "name");
      Objects.requireNonNull(spannerType, "spannerType");
      Objects.requireNonNull(type, "type");
    }

    public ColumnSpec(String name, ColumnType type, boolean nullable) {
      this(
          name,
          type.array() ? "ARRAY<" + type.scalarType() + ">" : type.scalarType().name(),
          type,
          nullable,
          false,
          false);
    }

    public boolean isVirtualGenerated() {
      return generated && !stored;
    }
  }

  public List<String> columnNames() {
    return columns.stream().map(ColumnSpec::name).toList();
  }

  public String buildSelectSql() {
    String cols = columns.stream().map(c -> "`" + c.name() + "`").collect(Collectors.joining(", "));
    return "SELECT " + cols + " FROM `" + tableName + "`";
  }

  public Schema toAvroSchema() {
    return SpannerSchemaToAvro.toAvroSchema(this);
  }

  /** Discovers all committed base tables at the active read context's snapshot timestamp. */
  public static List<String> discoverTables(ReadContext readContext) {
    List<String> tables = new ArrayList<>();
    try (ResultSet rs =
        readContext.executeQuery(
            Statement.of(DISCOVER_TABLES_SQL), Options.priority(Options.RpcPriority.LOW))) {
      while (rs.next()) {
        String name = rs.getString("TABLE_NAME");
        if (name != null && !name.isBlank()) {
          tables.add(name);
        }
      }
    }
    return List.copyOf(tables);
  }

  /**
   * Resolves committed, non-hidden columns from {@code INFORMATION_SCHEMA.COLUMNS}. Uses fast
   * {@link ReadMode#PARTITION_READ} (which supports {@code STORED} generated columns), falling back
   * automatically to {@link ReadMode#PARTITION_QUERY} only when virtual generated columns exist.
   */
  public static TableSpec fromInformationSchema(ReadContext readContext, String tableName) {
    Objects.requireNonNull(tableName, "tableName");
    Statement stmt =
        Statement.newBuilder(DISCOVER_COLUMNS_SQL).bind("tableName").to(tableName).build();

    List<ColumnSpec> cols = new ArrayList<>();
    try (ResultSet rs = readContext.executeQuery(stmt, Options.priority(Options.RpcPriority.LOW))) {
      while (rs.next()) {
        // Cloud Spanner INFORMATION_SCHEMA.COLUMNS.IS_HIDDEN is BOOL NOT NULL.
        if (!rs.isNull("IS_HIDDEN") && rs.getBoolean("IS_HIDDEN")) {
          continue;
        }
        String state = rs.isNull("SPANNER_STATE") ? "COMMITTED" : rs.getString("SPANNER_STATE");
        if (!"COMMITTED".equalsIgnoreCase(state)) {
          continue;
        }
        String rawType = rs.getString("SPANNER_TYPE").trim();
        if ("TOKENLIST".equalsIgnoreCase(rawType)) {
          continue;
        }
        String colName = rs.getString("COLUMN_NAME");
        boolean nullable = "YES".equalsIgnoreCase(rs.getString("IS_NULLABLE"));
        boolean isGenerated =
            !rs.isNull("IS_GENERATED") && !"NEVER".equalsIgnoreCase(rs.getString("IS_GENERATED"));
        boolean isStored =
            !rs.isNull("IS_STORED") && "YES".equalsIgnoreCase(rs.getString("IS_STORED"));
        cols.add(
            new ColumnSpec(
                colName,
                rawType,
                parseSpannerType(rawType, tableName, colName),
                nullable,
                isGenerated,
                isStored));
      }
    }
    if (cols.isEmpty()) {
      throw new IllegalArgumentException(
          "Table '" + tableName + "' has no committed non-hidden columns in INFORMATION_SCHEMA");
    }
    ReadMode mode =
        cols.stream().anyMatch(ColumnSpec::isVirtualGenerated)
            ? ReadMode.PARTITION_QUERY
            : ReadMode.PARTITION_READ;
    return new TableSpec(tableName, mode, cols);
  }

  public static ColumnType parseSpannerType(String spannerType) {
    return parseSpannerType(spannerType, "<unknown>", "<unknown>");
  }

  static ColumnType parseSpannerType(String spannerType, String tableName, String columnName) {
    if (spannerType == null || spannerType.isBlank()) {
      throw new IllegalArgumentException("Empty Spanner type for " + tableName + "." + columnName);
    }
    String normalized = spannerType.trim().toUpperCase(Locale.ROOT);
    if (normalized.startsWith("ARRAY<")) {
      int closeIdx = findMatchingAngleBracket(normalized, "ARRAY".length());
      String inner = normalized.substring("ARRAY<".length(), closeIdx).trim();
      if (inner.startsWith("ARRAY<")) {
        throw new IllegalArgumentException(
            "Nested ARRAY types are not supported: '"
                + spannerType
                + "' on "
                + tableName
                + "."
                + columnName);
      }
      return ColumnType.arrayOf(parseScalarType(inner, spannerType, tableName, columnName));
    }
    return ColumnType.scalar(parseScalarType(normalized, spannerType, tableName, columnName));
  }

  private static int findMatchingAngleBracket(String s, int openIdx) {
    int depth = 0;
    for (int i = openIdx; i < s.length(); i++) {
      if (s.charAt(i) == '<') {
        depth++;
      } else if (s.charAt(i) == '>' && --depth == 0) {
        return i;
      }
    }
    throw new IllegalArgumentException("Unbalanced angle brackets in Spanner type: " + s);
  }

  private static ScalarType parseScalarType(
      String normalized, String raw, String tableName, String columnName) {
    if (normalized.equals("STRING") || normalized.startsWith("STRING(")) {
      return ScalarType.STRING;
    }
    if (normalized.equals("BYTES") || normalized.startsWith("BYTES(")) {
      return ScalarType.BYTES;
    }
    return switch (normalized) {
      case "JSON" -> ScalarType.JSON;
      case "TIMESTAMP" -> ScalarType.TIMESTAMP;
      case "DATE" -> ScalarType.DATE;
      case "INT64" -> ScalarType.INT64;
      case "FLOAT64" -> ScalarType.FLOAT64;
      case "FLOAT32" -> ScalarType.FLOAT32;
      case "BOOL" -> ScalarType.BOOL;
      case "NUMERIC" -> ScalarType.NUMERIC;
      case "UUID" -> ScalarType.UUID;
      default ->
          throw new IllegalArgumentException(
              "Unsupported Spanner type '" + raw + "' on " + tableName + "." + columnName);
    };
  }
}
