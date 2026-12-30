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

import com.google.cloud.Date;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.ResultSet;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.util.List;
import java.util.function.LongConsumer;
import org.apache.avro.Schema;
import org.apache.avro.io.DatumWriter;
import org.apache.avro.io.Encoder;

/**
 * Zero-allocation Avro {@link DatumWriter} streaming Spanner primitives directly from {@link
 * ResultSet} into an Avro {@link Encoder}. Drops {@code NULL} array elements for BigQuery {@code
 * REPEATED} compatibility and reports the dropped count via callback.
 */
public final class ResultSetDatumWriter implements DatumWriter<ResultSet> {

  private final int columnCount;
  private final TableSpec.ScalarType[] scalarTypes;
  private final boolean[] isArray;
  private final boolean[] nullables;
  private final boolean hasAnyNullable;
  private final LongConsumer arrayNullDroppedCallback;
  private long arrayNullElementsDropped;

  public ResultSetDatumWriter(TableSpec tableSpec) {
    this(tableSpec, null);
  }

  public ResultSetDatumWriter(TableSpec tableSpec, LongConsumer arrayNullDroppedCallback) {
    List<TableSpec.ColumnSpec> cols = tableSpec.columns();
    this.columnCount = cols.size();
    this.scalarTypes = new TableSpec.ScalarType[columnCount];
    this.isArray = new boolean[columnCount];
    this.nullables = new boolean[columnCount];
    this.arrayNullDroppedCallback = arrayNullDroppedCallback;
    boolean anyNullable = false;
    for (int i = 0; i < columnCount; i++) {
      TableSpec.ColumnSpec col = cols.get(i);
      this.scalarTypes[i] = col.type().scalarType();
      this.isArray[i] = col.type().array();
      this.nullables[i] = col.nullable();
      anyNullable |= col.nullable();
    }
    this.hasAnyNullable = anyNullable;
  }

  public long getArrayNullElementsDropped() {
    return arrayNullElementsDropped;
  }

  @Override
  public void setSchema(Schema schema) {
    if (schema != null && schema.getFields().size() != columnCount) {
      throw new IllegalArgumentException(
          "Avro field count ("
              + schema.getFields().size()
              + ") != TableSpec count ("
              + columnCount
              + ")");
    }
  }

  @Override
  public void write(ResultSet rs, Encoder out) throws IOException {
    if (!hasAnyNullable) {
      for (int i = 0; i < columnCount; i++) {
        writeNonNull(rs, i, scalarTypes[i], isArray[i], out);
      }
      return;
    }
    for (int i = 0; i < columnCount; i++) {
      if (nullables[i]) {
        if (rs.isNull(i)) {
          out.writeIndex(0);
          out.writeNull();
          continue;
        }
        out.writeIndex(1);
      }
      writeNonNull(rs, i, scalarTypes[i], isArray[i], out);
    }
  }

  private void writeNonNull(
      ResultSet rs, int index, TableSpec.ScalarType type, boolean array, Encoder out)
      throws IOException {
    if (array) {
      writeArray(rs, index, type, out);
      return;
    }
    switch (type) {
      case STRING -> out.writeString(rs.getString(index));
      case JSON -> out.writeString(rs.getJson(index));
      case TIMESTAMP -> out.writeLong(timestampToMicros(rs.getTimestamp(index)));
      case DATE -> out.writeInt(dateToEpochDays(rs.getDate(index)));
      case INT64 -> out.writeLong(rs.getLong(index));
      case FLOAT64 -> out.writeDouble(rs.getDouble(index));
      case FLOAT32 -> out.writeFloat(rs.getFloat(index));
      case BOOL -> out.writeBoolean(rs.getBoolean(index));
      case BYTES -> out.writeBytes(rs.getBytes(index).asReadOnlyByteBuffer());
      case NUMERIC -> out.writeBytes(numericToBytes(rs.getBigDecimal(index)));
      case UUID -> out.writeString(rs.getUuid(index).toString());
    }
  }

  private void writeArray(ResultSet rs, int index, TableSpec.ScalarType type, Encoder out)
      throws IOException {
    switch (type) {
      case STRING -> writeList(rs.getStringList(index), out, (v, e) -> e.writeString(v));
      case JSON -> writeList(rs.getJsonList(index), out, (v, e) -> e.writeString(v));
      case TIMESTAMP ->
          writeList(rs.getTimestampList(index), out, (v, e) -> e.writeLong(timestampToMicros(v)));
      case DATE -> writeList(rs.getDateList(index), out, (v, e) -> e.writeInt(dateToEpochDays(v)));
      case INT64 -> writeList(rs.getLongList(index), out, (v, e) -> e.writeLong(v));
      case FLOAT64 -> writeList(rs.getDoubleList(index), out, (v, e) -> e.writeDouble(v));
      case FLOAT32 -> writeList(rs.getFloatList(index), out, (v, e) -> e.writeFloat(v));
      case BOOL -> writeList(rs.getBooleanList(index), out, (v, e) -> e.writeBoolean(v));
      case BYTES ->
          writeList(rs.getBytesList(index), out, (v, e) -> e.writeBytes(v.asReadOnlyByteBuffer()));
      case NUMERIC ->
          writeList(rs.getBigDecimalList(index), out, (v, e) -> e.writeBytes(numericToBytes(v)));
      case UUID -> writeList(rs.getUuidList(index), out, (v, e) -> e.writeString(v.toString()));
    }
  }

  @FunctionalInterface
  private interface ElementWriter<T> {
    void write(T value, Encoder encoder) throws IOException;
  }

  private <T> void writeList(List<T> values, Encoder out, ElementWriter<T> writer)
      throws IOException {
    out.writeArrayStart();
    if (values != null && !values.isEmpty()) {
      int nonNull = 0;
      for (T item : values) {
        if (item != null) {
          nonNull++;
        }
      }
      int dropped = values.size() - nonNull;
      if (dropped > 0) {
        arrayNullElementsDropped += dropped;
        if (arrayNullDroppedCallback != null) {
          arrayNullDroppedCallback.accept(dropped);
        }
      }
      if (nonNull > 0) {
        out.setItemCount(nonNull);
        for (T item : values) {
          if (item != null) {
            out.startItem();
            writer.write(item, out);
          }
        }
      }
    }
    out.writeArrayEnd();
  }

  /** Converts Spanner {@link Timestamp} to Avro {@code timestamp-micros} (exact pre-/post-1970). */
  public static long timestampToMicros(Timestamp ts) {
    return ts.getSeconds() * 1_000_000L + (ts.getNanos() / 1_000L);
  }

  public static int dateToEpochDays(Date date) {
    return (int) LocalDate.of(date.getYear(), date.getMonth(), date.getDayOfMonth()).toEpochDay();
  }

  public static ByteBuffer numericToBytes(BigDecimal value) {
    BigDecimal scaled =
        value.setScale(SpannerSchemaToAvro.SPANNER_NUMERIC_SCALE, RoundingMode.UNNECESSARY);
    return ByteBuffer.wrap(scaled.unscaledValue().toByteArray());
  }
}
