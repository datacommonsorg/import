// Copyright 2021 Google LLC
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

package org.datacommons.util;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Iterator;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.apache.commons.io.input.BOMInputStream;
import org.datacommons.proto.Mcf;

// Converts a Template MCF file and an associated CSV into instance MCF.
//
// NOTE: Sets the location file in LogWrapper (at different times to point to TMCF and CSV).
// TODO: Add more column info in generated MCF, even when values are missing.
public class TmcfCsvParser implements AutoCloseable {
  public static boolean TEST_mode = false;
  private static final int FILE_BUFFER_BYTES = 256 * 1024;

  // We track the line number using a private variable instead of using
  // csvparser.getCurrentLineNumber() because that function does not increment
  // the line number for the last line that does not end in a newline.
  private long currentLineNumber;
  private CompiledTmcf.BoundTmcf boundTmcf;
  private CSVParser csvParser;
  private Iterator<CSVRecord> recordIterator;
  private LogWrapper logCtx;

  // Build a parser given a TMCF file, CSV file, CSV delimiter and a log context.
  public static TmcfCsvParser init(
      String tmcfFile, String csvFile, char delimiter, LogWrapper logCtx)
      throws IOException, InterruptedException {
    CompiledTmcf compiledTmcf = CompiledTmcf.compile(tmcfFile, logCtx);
    return init(compiledTmcf, csvFile, delimiter, logCtx);
  }

  /**
   * Build a parser from a pre-compiled {@link CompiledTmcf}, avoiding re-parsing the TMCF for every
   * CSV file.
   */
  public static TmcfCsvParser init(
      CompiledTmcf compiledTmcf, String csvFile, char delimiter, LogWrapper logCtx)
      throws IOException, InterruptedException {
    // Strip out any BOM characters (from old Excel CSVs), using platform default charset.
    Reader reader =
        new InputStreamReader(
            new BOMInputStream(
                new BufferedInputStream(
                    Files.newInputStream(Paths.get(csvFile)), FILE_BUFFER_BYTES)),
            Charset.defaultCharset());

    CSVParser csvParser =
        CSVParser.parse(
            reader,
            CSVFormat.DEFAULT
                .withDelimiter(delimiter)
                .withEscape('\\')
                .withHeader()
                .withAllowMissingColumnNames()
                .withSkipHeaderRecord()
                .withIgnoreEmptyLines()
                .withIgnoreSurroundingSpaces());

    CompiledTmcf.BoundTmcf boundTmcf;
    try {
      boundTmcf = compiledTmcf.bindToHeader(csvParser.getHeaderMap(), csvFile, delimiter, logCtx);
    } catch (IOException | InterruptedException | RuntimeException e) {
      csvParser.close();
      throw e;
    }
    if (boundTmcf == null) {
      csvParser.close();
      return null;
    }

    TmcfCsvParser parser = new TmcfCsvParser();
    parser.boundTmcf = boundTmcf;
    parser.csvParser = csvParser;
    parser.recordIterator = csvParser.iterator();
    parser.logCtx = logCtx;
    parser.currentLineNumber = 1L;
    return parser;
  }

  /**
   * Build a parser over an in-memory CSV body chunk (already split on safe record boundaries with
   * header already stripped and validated into {@code boundTmcf}).
   *
   * @param boundTmcf header-bound compiled TMCF
   * @param chunkBytes raw CSV body bytes in platform default charset
   * @param length valid byte count in {@code chunkBytes}
   * @param startingLineNumber line counter BEFORE incrementing for the first record in this chunk
   *     (1 for the first chunk right after header; {@code 1 + priorRecords} for subsequent chunks)
   * @param logCtx worker-local {@link ChunkLog} or shared {@link LogWrapper}
   */
  public static TmcfCsvParser initForChunk(
      CompiledTmcf.BoundTmcf boundTmcf,
      byte[] chunkBytes,
      int length,
      long startingLineNumber,
      LogWrapper logCtx)
      throws IOException {
    Reader reader =
        new InputStreamReader(
            new ByteArrayInputStream(chunkBytes, 0, length), Charset.defaultCharset());
    CSVParser csvParser =
        CSVParser.parse(
            reader,
            CSVFormat.DEFAULT
                .withDelimiter(boundTmcf.getDelimiter())
                .withEscape('\\')
                .withIgnoreEmptyLines()
                .withIgnoreSurroundingSpaces());

    TmcfCsvParser parser = new TmcfCsvParser();
    parser.boundTmcf = boundTmcf;
    parser.csvParser = csvParser;
    parser.recordIterator = csvParser.iterator();
    parser.logCtx = logCtx;
    parser.currentLineNumber = startingLineNumber;
    return parser;
  }

  // Parse the next row from the CSV. Returns null on EOF.
  public Mcf.McfGraph parseNextRow() throws IOException, InterruptedException {
    if (!recordIterator.hasNext()) {
      return null;
    }
    long prevLineNumber = currentLineNumber;
    currentLineNumber++;
    return boundTmcf.parseRecord(recordIterator.next(), prevLineNumber, logCtx);
  }

  /** Returns the 1-based line number of the most recently parsed CSV row. */
  public long getCurrentLineNumber() {
    return currentLineNumber;
  }

  @Override
  public void close() throws IOException {
    if (csvParser != null) {
      csvParser.close();
      csvParser = null;
    }
  }
}
