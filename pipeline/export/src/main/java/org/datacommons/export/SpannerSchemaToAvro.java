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

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;

/**
 * Maps discovered {@link TableSpec} schemas to BigQuery-compatible Avro {@link Schema}s.
 *
 * <p>Spanner {@code JSON} columns map to Avro {@code "string"} annotated with {@code
 * "sqlType":"JSON"} so BigQuery Avro loads create native BigQuery {@code JSON} columns.
 */
public final class SpannerSchemaToAvro {

  public static final String AVRO_NAMESPACE = "org.datacommons.export";
  public static final int SPANNER_NUMERIC_PRECISION = 38;
  public static final int SPANNER_NUMERIC_SCALE = 9;

  private SpannerSchemaToAvro() {}

  public static Schema toAvroSchema(TableSpec tableSpec) {
    List<Schema.Field> fields =
        tableSpec.columns().stream().map(SpannerSchemaToAvro::toAvroField).toList();
    return Schema.createRecord(tableSpec.tableName(), null, AVRO_NAMESPACE, false, fields);
  }

  private static Schema.Field toAvroField(TableSpec.ColumnSpec col) {
    Schema base = columnTypeToAvroSchema(col.type());
    if (col.nullable()) {
      Schema union = Schema.createUnion(Schema.create(Schema.Type.NULL), base);
      return new Schema.Field(col.name(), union, null, Schema.Field.NULL_DEFAULT_VALUE);
    }
    return new Schema.Field(col.name(), base, null, (Object) null);
  }

  public static Schema columnTypeToAvroSchema(TableSpec.ColumnType columnType) {
    Schema scalar = scalarTypeToAvroSchema(columnType.scalarType());
    return columnType.array() ? Schema.createArray(scalar) : scalar;
  }

  public static Schema scalarTypeToAvroSchema(TableSpec.ScalarType scalarType) {
    return switch (scalarType) {
      case STRING, UUID -> Schema.create(Schema.Type.STRING);
      case JSON -> {
        Schema jsonSchema = Schema.create(Schema.Type.STRING);
        jsonSchema.addProp("sqlType", "JSON");
        yield jsonSchema;
      }
      case INT64 -> Schema.create(Schema.Type.LONG);
      case FLOAT64 -> Schema.create(Schema.Type.DOUBLE);
      case FLOAT32 -> Schema.create(Schema.Type.FLOAT);
      case BOOL -> Schema.create(Schema.Type.BOOLEAN);
      case BYTES -> Schema.create(Schema.Type.BYTES);
      case TIMESTAMP -> LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG));
      case DATE -> LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT));
      case NUMERIC ->
          LogicalTypes.decimal(SPANNER_NUMERIC_PRECISION, SPANNER_NUMERIC_SCALE)
              .addToSchema(Schema.create(Schema.Type.BYTES));
    };
  }

  public static String sha256Hex(String text) {
    try {
      byte[] hash =
          MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
      return HexFormat.of().formatHex(hash);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 unavailable", e);
    }
  }
}
