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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import com.google.cloud.ByteArray;
import com.google.cloud.Date;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.ResultSets;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.Type;
import com.google.cloud.spanner.Value;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.avro.Schema;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileStream;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.datacommons.export.TableSpec.ColumnSpec;
import org.datacommons.export.TableSpec.ColumnType;
import org.datacommons.export.TableSpec.ReadMode;
import org.datacommons.export.TableSpec.ScalarType;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Round-trip SNAPPY Avro encoding tests for {@link ResultSetDatumWriter}. */
@RunWith(JUnit4.class)
public class ResultSetDatumWriterTest {

  @Test
  public void roundTrip_encodesAllScalarAndArrayTypesWithSnappyCodec() throws IOException {
    UUID sampleUuid = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
    Timestamp sampleTs = Timestamp.ofTimeSecondsAndNanos(1_767_000_000L, 123_456_789);
    Date sampleDate = Date.fromYearMonthDay(2026, 12, 29);
    BigDecimal sampleNumeric = new BigDecimal("-12345.6789");
    byte[] sampleBytes = "binary-payload".getBytes(StandardCharsets.UTF_8);

    List<Double> embedding768 = new ArrayList<>(768);
    for (int i = 0; i < 768; i++) {
      embedding768.add(i * 0.001);
    }

    TableSpec spec =
        new TableSpec(
            "CompleteTypes",
            ReadMode.PARTITION_READ,
            List.of(
                new ColumnSpec("c_str", ColumnType.scalar(ScalarType.STRING), false),
                new ColumnSpec("c_json", ColumnType.scalar(ScalarType.JSON), false),
                new ColumnSpec("c_int", ColumnType.scalar(ScalarType.INT64), false),
                new ColumnSpec("c_f64", ColumnType.scalar(ScalarType.FLOAT64), false),
                new ColumnSpec("c_f32", ColumnType.scalar(ScalarType.FLOAT32), false),
                new ColumnSpec("c_bool", ColumnType.scalar(ScalarType.BOOL), false),
                new ColumnSpec("c_bytes", ColumnType.scalar(ScalarType.BYTES), false),
                new ColumnSpec("c_ts", ColumnType.scalar(ScalarType.TIMESTAMP), false),
                new ColumnSpec("c_date", ColumnType.scalar(ScalarType.DATE), false),
                new ColumnSpec("c_num", ColumnType.scalar(ScalarType.NUMERIC), false),
                new ColumnSpec("c_uuid", ColumnType.scalar(ScalarType.UUID), false),
                new ColumnSpec("c_arr_str", ColumnType.arrayOf(ScalarType.STRING), true),
                new ColumnSpec("c_arr_i64", ColumnType.arrayOf(ScalarType.INT64), true),
                new ColumnSpec("c_arr_bool", ColumnType.arrayOf(ScalarType.BOOL), true),
                new ColumnSpec("c_arr_f64", ColumnType.arrayOf(ScalarType.FLOAT64), true),
                new ColumnSpec("c_arr_f32", ColumnType.arrayOf(ScalarType.FLOAT32), true),
                new ColumnSpec("c_arr_ts", ColumnType.arrayOf(ScalarType.TIMESTAMP), true),
                new ColumnSpec("c_arr_date", ColumnType.arrayOf(ScalarType.DATE), true),
                new ColumnSpec("c_arr_num", ColumnType.arrayOf(ScalarType.NUMERIC), true),
                new ColumnSpec("c_arr_json", ColumnType.arrayOf(ScalarType.JSON), true),
                new ColumnSpec("c_arr_uuid", ColumnType.arrayOf(ScalarType.UUID), true),
                new ColumnSpec("c_arr_bytes", ColumnType.arrayOf(ScalarType.BYTES), true),
                new ColumnSpec("c_null_opt", ColumnType.scalar(ScalarType.STRING), true)));

    Type structType =
        Type.struct(
            Type.StructField.of("c_str", Type.string()),
            Type.StructField.of("c_json", Type.json()),
            Type.StructField.of("c_int", Type.int64()),
            Type.StructField.of("c_f64", Type.float64()),
            Type.StructField.of("c_f32", Type.float32()),
            Type.StructField.of("c_bool", Type.bool()),
            Type.StructField.of("c_bytes", Type.bytes()),
            Type.StructField.of("c_ts", Type.timestamp()),
            Type.StructField.of("c_date", Type.date()),
            Type.StructField.of("c_num", Type.numeric()),
            Type.StructField.of("c_uuid", Type.uuid()),
            Type.StructField.of("c_arr_str", Type.array(Type.string())),
            Type.StructField.of("c_arr_i64", Type.array(Type.int64())),
            Type.StructField.of("c_arr_bool", Type.array(Type.bool())),
            Type.StructField.of("c_arr_f64", Type.array(Type.float64())),
            Type.StructField.of("c_arr_f32", Type.array(Type.float32())),
            Type.StructField.of("c_arr_ts", Type.array(Type.timestamp())),
            Type.StructField.of("c_arr_date", Type.array(Type.date())),
            Type.StructField.of("c_arr_num", Type.array(Type.numeric())),
            Type.StructField.of("c_arr_json", Type.array(Type.json())),
            Type.StructField.of("c_arr_uuid", Type.array(Type.uuid())),
            Type.StructField.of("c_arr_bytes", Type.array(Type.bytes())),
            Type.StructField.of("c_null_opt", Type.string()));

    Struct row =
        Struct.newBuilder()
            .set("c_str")
            .to("country/USA")
            .set("c_json")
            .to(Value.json("{\"entity1\":\"country/USA\"}"))
            .set("c_int")
            .to(42L)
            .set("c_f64")
            .to(3.14159)
            .set("c_f32")
            .to(1.5f)
            .set("c_bool")
            .to(true)
            .set("c_bytes")
            .to(ByteArray.copyFrom(sampleBytes))
            .set("c_ts")
            .to(sampleTs)
            .set("c_date")
            .to(sampleDate)
            .set("c_num")
            .to(sampleNumeric)
            .set("c_uuid")
            .to(sampleUuid)
            .set("c_arr_str")
            .toStringArray(List.of("Place", "Country"))
            .set("c_arr_i64")
            .toInt64Array(List.of(10L, 20L))
            .set("c_arr_bool")
            .toBoolArray(List.of(true, false))
            .set("c_arr_f64")
            .toFloat64Array(embedding768)
            .set("c_arr_f32")
            .toFloat32Array(List.of(0.5f, -1.25f))
            .set("c_arr_ts")
            .toTimestampArray(List.of(sampleTs))
            .set("c_arr_date")
            .toDateArray(List.of(sampleDate))
            .set("c_arr_num")
            .toNumericArray(List.of(sampleNumeric))
            .set("c_arr_json")
            .toJsonArray(List.of("{\"k\":1}"))
            .set("c_arr_uuid")
            .toUuidArray(List.of(sampleUuid))
            .set("c_arr_bytes")
            .toBytesArray(List.of(ByteArray.copyFrom(sampleBytes)))
            .set("c_null_opt")
            .to((String) null)
            .build();

    List<GenericRecord> decoded = encodeAndDecode(spec, structType, List.of(row), null);

    assertEquals(1, decoded.size());
    GenericRecord rec = decoded.get(0);
    assertEquals("country/USA", rec.get("c_str").toString());
    assertEquals("{\"entity1\":\"country/USA\"}", rec.get("c_json").toString());
    assertEquals(42L, rec.get("c_int"));
    assertEquals(3.14159, (Double) rec.get("c_f64"), 1e-9);
    assertEquals(1.5f, (Float) rec.get("c_f32"), 1e-6f);
    assertEquals(true, rec.get("c_bool"));
    assertEquals("binary-payload", decodeUtf8((ByteBuffer) rec.get("c_bytes")));
    assertEquals(1_767_000_000_123_456L, rec.get("c_ts"));
    assertEquals((int) LocalDate.of(2026, 12, 29).toEpochDay(), rec.get("c_date"));
    assertEquals(0, sampleNumeric.compareTo(decodeDecimal((ByteBuffer) rec.get("c_num"))));
    assertEquals(sampleUuid.toString(), rec.get("c_uuid").toString());

    assertEquals(2, ((List<?>) rec.get("c_arr_str")).size());
    assertEquals(List.of(10L, 20L), rec.get("c_arr_i64"));
    assertEquals(List.of(true, false), rec.get("c_arr_bool"));
    assertEquals(768, ((List<?>) rec.get("c_arr_f64")).size());
    assertEquals(List.of(0.5f, -1.25f), rec.get("c_arr_f32"));
    assertEquals(List.of(1_767_000_000_123_456L), rec.get("c_arr_ts"));
    assertEquals(List.of((int) LocalDate.of(2026, 12, 29).toEpochDay()), rec.get("c_arr_date"));
    assertEquals(
        0,
        sampleNumeric.compareTo(
            decodeDecimal((ByteBuffer) ((List<?>) rec.get("c_arr_num")).get(0))));
    assertEquals("{\"k\":1}", ((List<?>) rec.get("c_arr_json")).get(0).toString());
    assertEquals(sampleUuid.toString(), ((List<?>) rec.get("c_arr_uuid")).get(0).toString());
    assertEquals(
        "binary-payload", decodeUtf8((ByteBuffer) ((List<?>) rec.get("c_arr_bytes")).get(0)));
    assertNull(rec.get("c_null_opt"));
  }

  @Test
  public void write_handlesEmptyAllNullAndMixedNullArraysAndReportsDroppedCount()
      throws IOException {
    TableSpec spec =
        new TableSpec(
            "ArrayEdgeCases",
            ReadMode.PARTITION_READ,
            List.of(
                new ColumnSpec("mixed", ColumnType.arrayOf(ScalarType.STRING), true),
                new ColumnSpec("empty", ColumnType.arrayOf(ScalarType.STRING), true),
                new ColumnSpec("all_null", ColumnType.arrayOf(ScalarType.FLOAT64), true)));

    Type structType =
        Type.struct(
            Type.StructField.of("mixed", Type.array(Type.string())),
            Type.StructField.of("empty", Type.array(Type.string())),
            Type.StructField.of("all_null", Type.array(Type.float64())));

    Struct row =
        Struct.newBuilder()
            .set("mixed")
            .toStringArray(Arrays.asList("a", null, "b", null))
            .set("empty")
            .toStringArray(List.of())
            .set("all_null")
            .toFloat64Array(Arrays.asList(null, null))
            .build();

    AtomicLong droppedCounter = new AtomicLong();
    List<GenericRecord> decoded = encodeAndDecode(spec, structType, List.of(row), droppedCounter);

    assertEquals(4L, droppedCounter.get());
    GenericRecord rec = decoded.get(0);
    List<?> mixed = (List<?>) rec.get("mixed");
    assertEquals(2, mixed.size());
    assertEquals("a", mixed.get(0).toString());
    assertEquals("b", mixed.get(1).toString());
    assertTrue(((List<?>) rec.get("empty")).isEmpty());
    assertTrue(((List<?>) rec.get("all_null")).isEmpty());
  }

  @Test
  public void boundaryConversions_handlePre1970TimestampNumericScalesAndDateExtremes() {
    assertEquals(0L, ResultSetDatumWriter.timestampToMicros(Timestamp.ofTimeSecondsAndNanos(0, 0)));
    assertEquals(
        -500_000L,
        ResultSetDatumWriter.timestampToMicros(Timestamp.ofTimeSecondsAndNanos(-1L, 500_000_999)));

    assertEquals(
        0,
        new BigDecimal("42")
            .compareTo(decodeDecimal(ResultSetDatumWriter.numericToBytes(new BigDecimal("42")))));
    assertEquals(
        0,
        new BigDecimal("1E+5")
            .compareTo(decodeDecimal(ResultSetDatumWriter.numericToBytes(new BigDecimal("1E+5")))));

    assertEquals(
        (int) LocalDate.of(1, 1, 1).toEpochDay(),
        ResultSetDatumWriter.dateToEpochDays(Date.fromYearMonthDay(1, 1, 1)));
    assertEquals(
        (int) LocalDate.of(9999, 12, 31).toEpochDay(),
        ResultSetDatumWriter.dateToEpochDays(Date.fromYearMonthDay(9999, 12, 31)));
  }

  private static String decodeUtf8(ByteBuffer buf) {
    byte[] bytes = new byte[buf.remaining()];
    buf.get(bytes);
    return new String(bytes, StandardCharsets.UTF_8);
  }

  private static BigDecimal decodeDecimal(ByteBuffer buf) {
    byte[] bytes = new byte[buf.remaining()];
    buf.get(bytes);
    return new BigDecimal(new BigInteger(bytes), SpannerSchemaToAvro.SPANNER_NUMERIC_SCALE);
  }

  private static List<GenericRecord> encodeAndDecode(
      TableSpec spec, Type structType, List<Struct> rows, AtomicLong droppedCounter)
      throws IOException {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    Schema avroSchema = spec.toAvroSchema();
    ResultSetDatumWriter writer =
        new ResultSetDatumWriter(spec, droppedCounter != null ? droppedCounter::addAndGet : null);

    try (ResultSet rs = ResultSets.forRows(structType, rows);
        DataFileWriter<ResultSet> dfw = new DataFileWriter<>(writer)) {
      dfw.setCodec(CodecFactory.snappyCodec());
      dfw.create(avroSchema, baos);
      while (rs.next()) {
        dfw.append(rs);
      }
    }

    List<GenericRecord> records = new ArrayList<>();
    try (DataFileStream<GenericRecord> reader =
        new DataFileStream<>(
            new ByteArrayInputStream(baos.toByteArray()), new GenericDatumReader<>())) {
      assertEquals("snappy", reader.getMetaString("avro.codec"));
      while (reader.hasNext()) {
        records.add(reader.next());
      }
    }
    assertTrue(baos.size() > 0);
    return records;
  }
}
