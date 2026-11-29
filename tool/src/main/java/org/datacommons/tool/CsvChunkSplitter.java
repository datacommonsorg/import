// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.datacommons.tool;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Map;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.io.input.BOMInputStream;

/**
 * Splits a CSV/TSV file sequentially into bounded byte chunks strictly on Commons CSV 1.6
 * quote-aware and escape-aware record boundaries.
 *
 * <p>Matches {@link org.datacommons.util.TmcfCsvParser}'s exact dialect: {@code CSVFormat.DEFAULT}
 * with custom delimiter, {@code '\\'} escape, {@code '"'} quote, {@code
 * ignoreSurroundingSpaces=true}, {@code ignoreEmptyLines=true}, UTF-8 BOM stripping, and platform
 * default charset decoding.
 *
 * <p>Tracks exact 1-based record-index line numbers matching {@code
 * TmcfCsvParser.currentLineNumber} (1 after header, incremented once per non-empty CSV record).
 */
final class CsvChunkSplitter implements AutoCloseable {
  static final int DEFAULT_CHUNK_BYTES =
      Integer.getInteger("dc.import.csvChunkBytes", 2 * 1024 * 1024);
  private static final int FILE_STREAM_BUFFER_BYTES = 256 * 1024;
  private static final int READ_BUF_BYTES = 64 * 1024;

  // Lexer states mirroring org.apache.commons.csv.Lexer (v1.6).
  private static final int RECORD_START = 0;
  private static final int FIELD_START = 1;
  private static final int IN_UNQUOTED = 2;
  private static final int IN_UNQUOTED_ESCAPE = 3;
  private static final int IN_QUOTED = 4;
  private static final int IN_QUOTED_ESCAPE = 5;
  private static final int AFTER_QUOTE = 6;
  private static final int AFTER_QUOTE_WS = 7;
  private static final int DRAIN_TO_EOF = 8;

  private final File csvFile;
  private final int delimiter;
  private final int targetChunkBytes;
  private final boolean requiresFallback;
  private InputStream in;
  private final byte[] readBuf = new byte[READ_BUF_BYTES];
  private int readPos = 0;
  private int readLen = 0;
  private boolean eof = false;
  private long totalDataRecordsRead = 0;

  static final class HeaderResult {
    final Map<String, Integer> headerMap;
    final boolean requiresFallback;

    HeaderResult(Map<String, Integer> headerMap, boolean requiresFallback) {
      this.headerMap = headerMap;
      this.requiresFallback = requiresFallback;
    }
  }

  static final class CsvChunk {
    final int fileIndex;
    final long chunkSeq;
    final byte[] data;
    final int length;
    final long startingLineNumber;
    final long recordCount;

    CsvChunk(
        int fileIndex,
        long chunkSeq,
        byte[] data,
        int length,
        long startingLineNumber,
        long recordCount) {
      this.fileIndex = fileIndex;
      this.chunkSeq = chunkSeq;
      this.data = data;
      this.length = length;
      this.startingLineNumber = startingLineNumber;
      this.recordCount = recordCount;
    }
  }

  CsvChunkSplitter(File csvFile, char delimiter, int targetChunkBytes) throws IOException {
    this.csvFile = csvFile;
    this.delimiter = delimiter;
    this.targetChunkBytes = Math.max(1, targetChunkBytes);
    boolean supported =
        isAsciiCompatibleCharset(Charset.defaultCharset())
            && delimiter < 128
            && delimiter != '\r'
            && delimiter != '\n'
            && delimiter != '"'
            && delimiter != '\\';
    this.requiresFallback = !supported;
    if (!requiresFallback) {
      this.in =
          new BOMInputStream(
              new BufferedInputStream(new FileInputStream(csvFile), FILE_STREAM_BUFFER_BYTES));
    }
  }

  static boolean isAsciiCompatibleCharset(Charset charset) {
    if (charset.equals(StandardCharsets.UTF_8)
        || charset.equals(StandardCharsets.US_ASCII)
        || charset.equals(StandardCharsets.ISO_8859_1)) {
      return true;
    }
    String name = charset.name().toLowerCase(Locale.ROOT);
    return name.equals("windows-1252") || name.equals("cp1252");
  }

  boolean requiresFallback() {
    return requiresFallback;
  }

  /**
   * Reads and parses the CSV header record using Commons CSV 1.6. Must be called once before {@link
   * #nextChunk(int, long)}.
   */
  HeaderResult readHeader() throws IOException {
    if (requiresFallback) {
      return new HeaderResult(null, true);
    }
    McfTextWriter.ChunkByteBuffer headerBuf = new McfTextWriter.ChunkByteBuffer(1024);
    int state = RECORD_START;
    boolean recordCompleted = false;

    while (!recordCompleted) {
      if (!ensureBuffered()) {
        if (state != RECORD_START) {
          recordCompleted = true;
        }
        break;
      }
      int sliceStart = readPos;
      while (readPos < readLen) {
        int b = readBuf[readPos++] & 0xFF;
        int nextState = step(state, b);
        if (nextState == DRAIN_TO_EOF) {
          return new HeaderResult(null, true);
        }
        if (nextState == RECORD_START && state != RECORD_START) {
          // Record ended on b == '\r' or '\n'. Keep CRLF paired if b == '\r'.
          headerBuf.write(readBuf, sliceStart, readPos - sliceStart);
          sliceStart = readPos;
          if (b == '\r') {
            consumeOptionalLf(headerBuf);
            sliceStart = readPos;
          }
          state = RECORD_START;
          recordCompleted = true;
          break;
        }
        if (b == '\r' && state == RECORD_START) {
          // Empty line with CR; consume optional LF.
          headerBuf.write(readBuf, sliceStart, readPos - sliceStart);
          sliceStart = readPos;
          consumeOptionalLf(headerBuf);
          sliceStart = readPos;
        }
        state = nextState;
      }
      if (!recordCompleted && readPos > sliceStart) {
        headerBuf.write(readBuf, sliceStart, readPos - sliceStart);
      }
    }

    if (!recordCompleted || headerBuf.length() == 0) {
      return new HeaderResult(null, false);
    }

    CSVFormat headerFormat =
        CSVFormat.DEFAULT
            .withDelimiter((char) delimiter)
            .withEscape('\\')
            .withHeader()
            .withAllowMissingColumnNames()
            .withSkipHeaderRecord()
            .withIgnoreEmptyLines()
            .withIgnoreSurroundingSpaces();
    try (CSVParser hp =
        CSVParser.parse(
            new InputStreamReader(
                new ByteArrayInputStream(headerBuf.rawBuf(), 0, headerBuf.length()),
                Charset.defaultCharset()),
            headerFormat)) {
      return new HeaderResult(hp.getHeaderMap(), false);
    }
  }

  /**
   * Reads the next body chunk ending cleanly on a CSV record boundary (or EOF). Returns {@code
   * null} when no more data records remain.
   */
  CsvChunk nextChunk(int fileIndex, long chunkSeq) throws IOException {
    if (requiresFallback || (eof && readPos >= readLen)) {
      return null;
    }

    int initCap = Math.min(targetChunkBytes + 64 * 1024, 8 * 1024 * 1024);
    McfTextWriter.ChunkByteBuffer chunkBuf =
        new McfTextWriter.ChunkByteBuffer(Math.max(1024, initCap));
    long startingLineNumber = 1L + totalDataRecordsRead;
    long recordsInChunk = 0;
    int state = RECORD_START;

    while (true) {
      if (!ensureBuffered()) {
        if (state != RECORD_START) {
          recordsInChunk++;
        }
        break;
      }
      int sliceStart = readPos;
      boolean splitNow = false;
      while (readPos < readLen) {
        int b = readBuf[readPos++] & 0xFF;
        if (state == DRAIN_TO_EOF) {
          continue;
        }
        int nextState = step(state, b);
        if (nextState == RECORD_START && state != RECORD_START) {
          recordsInChunk++;
          if (b == '\r') {
            chunkBuf.write(readBuf, sliceStart, readPos - sliceStart);
            sliceStart = readPos;
            consumeOptionalLf(chunkBuf);
            sliceStart = readPos;
          }
          state = RECORD_START;
          if (chunkBuf.length() + (readPos - sliceStart) >= targetChunkBytes) {
            chunkBuf.write(readBuf, sliceStart, readPos - sliceStart);
            sliceStart = readPos;
            splitNow = true;
            break;
          }
          continue;
        }
        if (b == '\r' && state == RECORD_START) {
          chunkBuf.write(readBuf, sliceStart, readPos - sliceStart);
          sliceStart = readPos;
          consumeOptionalLf(chunkBuf);
          sliceStart = readPos;
        }
        state = nextState;
      }
      if (readPos > sliceStart) {
        chunkBuf.write(readBuf, sliceStart, readPos - sliceStart);
      }
      if (splitNow) {
        break;
      }
    }

    if (recordsInChunk == 0 || chunkBuf.length() == 0) {
      return null;
    }
    totalDataRecordsRead += recordsInChunk;
    return new CsvChunk(
        fileIndex,
        chunkSeq,
        chunkBuf.rawBuf(),
        chunkBuf.length(),
        startingLineNumber,
        recordsInChunk);
  }

  private int step(int state, int b) {
    switch (state) {
      case RECORD_START:
        if (b == '\n' || b == '\r') {
          return RECORD_START; // ignoreEmptyLines skips bare EOL at record start.
        }
        if (b == delimiter) {
          return FIELD_START;
        }
        if (b == '"') {
          return IN_QUOTED;
        }
        if (b == '\\') {
          return IN_UNQUOTED_ESCAPE;
        }
        if (isNonEolAsciiWhitespace(b)) {
          return FIELD_START;
        }
        if (isPotentialUtf8WhitespaceLead(b)) {
          return DRAIN_TO_EOF;
        }
        return IN_UNQUOTED;

      case FIELD_START:
        if (b == '\n' || b == '\r') {
          return RECORD_START;
        }
        if (b == delimiter) {
          return FIELD_START;
        }
        if (b == '"') {
          return IN_QUOTED;
        }
        if (b == '\\') {
          return IN_UNQUOTED_ESCAPE;
        }
        if (isNonEolAsciiWhitespace(b)) {
          return FIELD_START;
        }
        if (isPotentialUtf8WhitespaceLead(b)) {
          return DRAIN_TO_EOF;
        }
        return IN_UNQUOTED;

      case IN_UNQUOTED:
        if (b == '\n' || b == '\r') {
          return RECORD_START;
        }
        if (b == delimiter) {
          return FIELD_START;
        }
        if (b == '\\') {
          return IN_UNQUOTED_ESCAPE;
        }
        return IN_UNQUOTED;

      case IN_UNQUOTED_ESCAPE:
        // Commons CSV readEscape() consumes any single character (including \r or \n) as data.
        return IN_UNQUOTED;

      case IN_QUOTED:
        if (b == '\\') {
          return IN_QUOTED_ESCAPE;
        }
        if (b == '"') {
          return AFTER_QUOTE;
        }
        return IN_QUOTED;

      case IN_QUOTED_ESCAPE:
        return IN_QUOTED;

      case AFTER_QUOTE:
        if (b == '"') {
          return IN_QUOTED; // Doubled quote "" inside encapsulated token.
        }
        if (b == delimiter) {
          return FIELD_START;
        }
        if (b == '\n' || b == '\r') {
          return RECORD_START;
        }
        if (isNonEolAsciiWhitespace(b)) {
          return AFTER_QUOTE_WS;
        }
        return DRAIN_TO_EOF;

      case AFTER_QUOTE_WS:
        if (b == delimiter) {
          return FIELD_START;
        }
        if (b == '\n' || b == '\r') {
          return RECORD_START;
        }
        if (isNonEolAsciiWhitespace(b)) {
          return AFTER_QUOTE_WS;
        }
        return DRAIN_TO_EOF;

      default:
        return DRAIN_TO_EOF;
    }
  }

  private boolean isNonEolAsciiWhitespace(int b) {
    return b != delimiter
        && (b == ' ' || b == '\t' || b == '\f' || b == 0x0B || (b >= 0x1C && b <= 0x1F));
  }

  private static boolean isPotentialUtf8WhitespaceLead(int b) {
    // Lead bytes of non-ASCII Unicode characters where Character.isWhitespace(char) is true
    // (U+1680 -> 0xE1, U+2000..U+205F -> 0xE2, U+3000 -> 0xE3).
    return b == 0xE1 || b == 0xE2 || b == 0xE3;
  }

  private void consumeOptionalLf(McfTextWriter.ChunkByteBuffer out) throws IOException {
    if (ensureBuffered() && (readBuf[readPos] & 0xFF) == '\n') {
      out.write('\n');
      readPos++;
    }
  }

  private boolean ensureBuffered() throws IOException {
    if (readPos < readLen) {
      return true;
    }
    if (eof || in == null) {
      return false;
    }
    int n = in.read(readBuf, 0, readBuf.length);
    if (n <= 0) {
      eof = true;
      readPos = 0;
      readLen = 0;
      return false;
    }
    readPos = 0;
    readLen = n;
    return true;
  }

  File getCsvFile() {
    return csvFile;
  }

  @Override
  public void close() throws IOException {
    if (in != null) {
      in.close();
      in = null;
    }
  }
}
