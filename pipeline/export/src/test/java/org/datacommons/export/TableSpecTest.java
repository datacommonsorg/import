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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.spanner.Options;
import com.google.cloud.spanner.ReadContext;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.ResultSets;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.Type;
import java.util.ArrayList;
import java.util.List;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.OutputBuilder;
import org.datacommons.export.SpannerClientFactory.SpannerTarget;
import org.datacommons.export.TableSpec.ColumnSpec;
import org.datacommons.export.TableSpec.ColumnType;
import org.datacommons.export.TableSpec.ReadMode;
import org.datacommons.export.TableSpec.ScalarType;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Unit tests for dynamic {@code INFORMATION_SCHEMA} discovery, table filtering, and Avro mapping.
 */
@RunWith(JUnit4.class)
public class TableSpecTest {

  private static final Type COLUMNS_ROW_TYPE =
      Type.struct(
          Type.StructField.of("COLUMN_NAME", Type.string()),
          Type.StructField.of("SPANNER_TYPE", Type.string()),
          Type.StructField.of("IS_NULLABLE", Type.string()),
          Type.StructField.of("IS_GENERATED", Type.string()),
          Type.StructField.of("IS_STORED", Type.string()),
          // Cloud Spanner INFORMATION_SCHEMA.COLUMNS.IS_HIDDEN is BOOL NOT NULL.
          Type.StructField.of("IS_HIDDEN", Type.bool()),
          Type.StructField.of("SPANNER_STATE", Type.string()));

  private static Struct columnRow(
      String name,
      String spannerType,
      String isNullable,
      String isGenerated,
      String isStored,
      boolean isHidden,
      String spannerState) {
    return Struct.newBuilder()
        .set("COLUMN_NAME")
        .to(name)
        .set("SPANNER_TYPE")
        .to(spannerType)
        .set("IS_NULLABLE")
        .to(isNullable)
        .set("IS_GENERATED")
        .to(isGenerated)
        .set("IS_STORED")
        .to(isStored)
        .set("IS_HIDDEN")
        .to(isHidden)
        .set("SPANNER_STATE")
        .to(spannerState)
        .build();
  }

  @Test
  public void discoverTables_returnsCommittedBaseTablesAndAppliesExclusions() {
    ReadContext readContext = mock(ReadContext.class);
    ResultSet rs =
        ResultSets.forRows(
            Type.struct(Type.StructField.of("TABLE_NAME", Type.string())),
            List.of(
                Struct.newBuilder().set("TABLE_NAME").to("Edge").build(),
                Struct.newBuilder().set("TABLE_NAME").to("IngestionLock").build(),
                Struct.newBuilder().set("TABLE_NAME").to("Observation").build()));
    when(readContext.executeQuery(any(Statement.class), any(Options.QueryOption.class)))
        .thenReturn(rs);

    List<String> tables = TableSpec.discoverTables(readContext);
    assertEquals(List.of("Edge", "IngestionLock", "Observation"), tables);

    List<String> filtered =
        DiscoverTablesFn.applyExclusions(
            tables, DiscoverTablesFn.parseTableList("ingestionlock, "));
    assertEquals(List.of("Edge", "Observation"), filtered);
  }

  @Test
  public void parseTableListAndApplyExclusions_deduplicatesAndHandlesBlankOrNullInputs() {
    assertEquals(List.of("Edge", "Node"), DiscoverTablesFn.parseTableList("Edge, Edge, Node"));
    assertEquals(
        List.of("Edge", "Node"), DiscoverTablesFn.parseTableList("  Edge , , Node , Edge "));
    assertEquals(List.of(), DiscoverTablesFn.parseTableList(null));
    assertEquals(List.of(), DiscoverTablesFn.parseTableList("   "));
    assertEquals(List.of(), DiscoverTablesFn.parseTableList(", ,"));

    List<String> tables = List.of("Edge", "Node");
    assertEquals(tables, DiscoverTablesFn.applyExclusions(tables, null));
    assertEquals(tables, DiscoverTablesFn.applyExclusions(tables, List.of()));
  }

  @Test
  public void discoverTablesFnProcessElement_emitsFilteredTablesAndFailsWhenAllExcluded() {
    SpannerTarget target = new SpannerTarget("test-proj", "inst", "db");

    List<String> emitted = new ArrayList<>();
    DoFn.OutputReceiver<String> collector =
        new DoFn.OutputReceiver<>() {
          @Override
          public void output(String output) {
            emitted.add(output);
          }

          @Override
          public OutputBuilder<String> builder(String value) {
            throw new UnsupportedOperationException();
          }
        };

    DiscoverTablesFn partialFn =
        new DiscoverTablesFn(target, "2026-12-29T08:00:00Z", "Edge, Node, Edge", "node");
    partialFn.processElement("DISCOVER", collector);
    assertEquals(List.of("Edge"), emitted);

    DiscoverTablesFn allExcludedFn =
        new DiscoverTablesFn(target, "2026-12-29T08:00:00Z", "Edge, Node", "edge, NODE");
    emitted.clear();
    IllegalStateException err =
        assertThrows(
            IllegalStateException.class, () -> allExcludedFn.processElement("DISCOVER", collector));
    assertTrue(err.getMessage().contains("--excludeTables"));
    assertTrue(emitted.isEmpty());
  }

  @Test
  public void fromInformationSchema_skipsHiddenBooleanAndUncommittedColumns() {
    ReadContext readContext = mock(ReadContext.class);
    ResultSet rs =
        ResultSets.forRows(
            COLUMNS_ROW_TYPE,
            List.of(
                columnRow("subject_id", "STRING(1024)", "NO", "NEVER", null, false, "COMMITTED"),
                columnRow("name", "STRING(MAX)", "YES", "NEVER", null, false, "COMMITTED"),
                columnRow("name_tokenlist", "TOKENLIST", "YES", "ALWAYS", "YES", true, "COMMITTED"),
                columnRow(
                    "pending_backfill", "STRING(MAX)", "YES", "NEVER", null, false, "WRITE_ONLY")));
    when(readContext.executeQuery(any(Statement.class), any(Options.QueryOption.class)))
        .thenReturn(rs);

    TableSpec spec = TableSpec.fromInformationSchema(readContext, "Node");

    assertEquals("Node", spec.tableName());
    assertEquals(ReadMode.PARTITION_READ, spec.readMode());
    assertEquals(List.of("subject_id", "name"), spec.columnNames());
    assertFalse(spec.columns().get(0).nullable());
    assertTrue(spec.columns().get(1).nullable());
    assertEquals("STRING(1024)", spec.columns().get(0).spannerType());
  }

  @Test
  public void fromInformationSchema_usesPartitionReadForStoredAndQueryForVirtualGeneratedCols() {
    ReadContext storedCtx = mock(ReadContext.class);
    when(storedCtx.executeQuery(any(Statement.class), any(Options.QueryOption.class)))
        .thenReturn(
            ResultSets.forRows(
                COLUMNS_ROW_TYPE,
                List.of(
                    columnRow("entities", "JSON", "NO", "NEVER", null, false, "COMMITTED"),
                    columnRow(
                        "entity1", "STRING(1024)", "NO", "ALWAYS", "YES", false, "COMMITTED"))));

    TableSpec storedSpec = TableSpec.fromInformationSchema(storedCtx, "TimeSeries");
    assertEquals(ReadMode.PARTITION_READ, storedSpec.readMode());
    assertTrue(storedSpec.columns().get(1).stored());
    assertFalse(storedSpec.columns().get(1).isVirtualGenerated());

    ReadContext virtualCtx = mock(ReadContext.class);
    when(virtualCtx.executeQuery(any(Statement.class), any(Options.QueryOption.class)))
        .thenReturn(
            ResultSets.forRows(
                COLUMNS_ROW_TYPE,
                List.of(
                    columnRow("id", "STRING(64)", "NO", "NEVER", null, false, "COMMITTED"),
                    columnRow(
                        "virtual_col", "STRING(64)", "YES", "ALWAYS", "NO", false, "COMMITTED"))));

    TableSpec virtualSpec = TableSpec.fromInformationSchema(virtualCtx, "VirtualTable");
    assertEquals(ReadMode.PARTITION_QUERY, virtualSpec.readMode());
    assertTrue(virtualSpec.columns().get(1).isVirtualGenerated());
    assertEquals("SELECT `id`, `virtual_col` FROM `VirtualTable`", virtualSpec.buildSelectSql());
  }

  @Test
  public void fromInformationSchema_throwsWhenTableHasNoVisibleCommittedColumns() {
    ReadContext readContext = mock(ReadContext.class);
    when(readContext.executeQuery(any(Statement.class), any(Options.QueryOption.class)))
        .thenReturn(ResultSets.forRows(COLUMNS_ROW_TYPE, List.of()));

    assertThrows(
        IllegalArgumentException.class,
        () -> TableSpec.fromInformationSchema(readContext, "Missing"));
  }

  @Test
  public void parseSpannerType_parsesAllScalarAndArrayTypesAndRejectsUnsupported() {
    assertEquals(ColumnType.scalar(ScalarType.STRING), TableSpec.parseSpannerType("STRING(1024)"));
    assertEquals(ColumnType.scalar(ScalarType.INT64), TableSpec.parseSpannerType("INT64"));
    assertEquals(ColumnType.scalar(ScalarType.FLOAT64), TableSpec.parseSpannerType("FLOAT64"));
    assertEquals(ColumnType.scalar(ScalarType.FLOAT32), TableSpec.parseSpannerType("FLOAT32"));
    assertEquals(ColumnType.scalar(ScalarType.BOOL), TableSpec.parseSpannerType("BOOL"));
    assertEquals(ColumnType.scalar(ScalarType.BYTES), TableSpec.parseSpannerType("BYTES(MAX)"));
    assertEquals(ColumnType.scalar(ScalarType.TIMESTAMP), TableSpec.parseSpannerType("TIMESTAMP"));
    assertEquals(ColumnType.scalar(ScalarType.DATE), TableSpec.parseSpannerType("DATE"));
    assertEquals(ColumnType.scalar(ScalarType.NUMERIC), TableSpec.parseSpannerType("NUMERIC"));
    assertEquals(ColumnType.scalar(ScalarType.UUID), TableSpec.parseSpannerType("UUID"));
    assertEquals(ColumnType.scalar(ScalarType.JSON), TableSpec.parseSpannerType("JSON"));
    assertEquals(
        ColumnType.arrayOf(ScalarType.STRING), TableSpec.parseSpannerType("ARRAY<STRING(1024)>"));
    assertEquals(
        ColumnType.arrayOf(ScalarType.FLOAT64),
        TableSpec.parseSpannerType("ARRAY<FLOAT64>(vector_length=>768)"));
    assertEquals(
        ColumnType.arrayOf(ScalarType.FLOAT32),
        TableSpec.parseSpannerType("ARRAY<FLOAT32>(vector_length=>256)"));
    assertEquals(ColumnType.arrayOf(ScalarType.INT64), TableSpec.parseSpannerType("ARRAY<INT64>"));
    assertEquals(ColumnType.arrayOf(ScalarType.BOOL), TableSpec.parseSpannerType("ARRAY<BOOL>"));

    assertThrows(IllegalArgumentException.class, () -> TableSpec.parseSpannerType("PROTO<Foo>"));
    assertThrows(IllegalArgumentException.class, () -> TableSpec.parseSpannerType("INTERVAL"));
    assertThrows(
        IllegalArgumentException.class, () -> TableSpec.parseSpannerType("ARRAY<ARRAY<STRING>>"));
  }

  @Test
  public void toAvroSchema_mapsAllTypesAndAnnotatesJsonWithSqlType() {
    TableSpec spec =
        new TableSpec(
            "AllTypes",
            ReadMode.PARTITION_READ,
            List.of(
                new ColumnSpec("c_str", ColumnType.scalar(ScalarType.STRING), false),
                new ColumnSpec("c_json", ColumnType.scalar(ScalarType.JSON), false),
                new ColumnSpec("c_i64", ColumnType.scalar(ScalarType.INT64), false),
                new ColumnSpec("c_f64", ColumnType.scalar(ScalarType.FLOAT64), false),
                new ColumnSpec("c_f32", ColumnType.scalar(ScalarType.FLOAT32), false),
                new ColumnSpec("c_bool", ColumnType.scalar(ScalarType.BOOL), false),
                new ColumnSpec("c_bytes", ColumnType.scalar(ScalarType.BYTES), false),
                new ColumnSpec("c_ts", ColumnType.scalar(ScalarType.TIMESTAMP), false),
                new ColumnSpec("c_date", ColumnType.scalar(ScalarType.DATE), false),
                new ColumnSpec("c_num", ColumnType.scalar(ScalarType.NUMERIC), false),
                new ColumnSpec("c_uuid", ColumnType.scalar(ScalarType.UUID), false),
                new ColumnSpec("c_null", ColumnType.scalar(ScalarType.STRING), true),
                new ColumnSpec("c_arr", ColumnType.arrayOf(ScalarType.FLOAT64), true)));

    Schema schema = SpannerSchemaToAvro.toAvroSchema(spec);
    Schema strSchema = schema.getField("c_str").schema();
    assertEquals(Schema.Type.STRING, strSchema.getType());
    assertNull("STRING must not emit sqlType", strSchema.getProp("sqlType"));

    Schema jsonSchema = schema.getField("c_json").schema();
    assertEquals(Schema.Type.STRING, jsonSchema.getType());
    assertEquals("JSON", jsonSchema.getProp("sqlType"));
    assertNull("JSON must not emit logicalType", jsonSchema.getLogicalType());

    assertEquals(Schema.Type.LONG, schema.getField("c_i64").schema().getType());
    assertEquals(Schema.Type.DOUBLE, schema.getField("c_f64").schema().getType());
    assertEquals(Schema.Type.FLOAT, schema.getField("c_f32").schema().getType());
    assertEquals(Schema.Type.BOOLEAN, schema.getField("c_bool").schema().getType());
    assertEquals(Schema.Type.BYTES, schema.getField("c_bytes").schema().getType());

    Schema uuidSchema = schema.getField("c_uuid").schema();
    assertEquals(Schema.Type.STRING, uuidSchema.getType());
    assertNull("UUID must not emit sqlType", uuidSchema.getProp("sqlType"));
    assertEquals(LogicalTypes.timestampMicros(), schema.getField("c_ts").schema().getLogicalType());
    assertEquals(LogicalTypes.date(), schema.getField("c_date").schema().getLogicalType());
    assertEquals(LogicalTypes.decimal(38, 9), schema.getField("c_num").schema().getLogicalType());
    assertEquals(Schema.Type.NULL, schema.getField("c_null").schema().getTypes().get(0).getType());
    assertEquals(
        Schema.Type.DOUBLE,
        schema.getField("c_arr").schema().getTypes().get(1).getElementType().getType());
    String sha = SpannerSchemaToAvro.sha256Hex(schema.toString());
    assertEquals(sha, SpannerSchemaToAvro.sha256Hex(schema.toString()));
    assertTrue(sha.matches("^[0-9a-f]{64}$"));
  }
}
