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

import static org.junit.Assert.*;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.apache.commons.io.input.BOMInputStream;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class CsvChunkSplitterTest {
  @Rule public TemporaryFolder testFolder = new TemporaryFolder();

  private static final class ParsedRow {
    final long lineNumber;
    final boolean consistent;
    final List<String> cells;

    ParsedRow(long lineNumber, boolean consistent, List<String> cells) {
      this.lineNumber = lineNumber;
      this.consistent = consistent;
      this.cells = cells;
    }

    @Override
    public boolean equals(Object o) {
      if (!(o instanceof ParsedRow)) return false;
      ParsedRow other = (ParsedRow) o;
      return lineNumber == other.lineNumber
          && consistent == other.consistent
          && cells.equals(other.cells);
    }

    @Override
    public String toString() {
      return "Row{line=" + lineNumber + ", consistent=" + consistent + ", cells=" + cells + "}";
    }
  }

  private List<ParsedRow> parseSequential(File csvFile, char delimiter) throws IOException {
    List<ParsedRow> rows = new ArrayList<>();
    try (CSVParser parser =
        CSVParser.parse(
            new InputStreamReader(
                new BOMInputStream(Files.newInputStream(csvFile.toPath())),
                Charset.defaultCharset()),
            CSVFormat.DEFAULT
                .withDelimiter(delimiter)
                .withEscape('\\')
                .withHeader()
                .withAllowMissingColumnNames()
                .withSkipHeaderRecord()
                .withIgnoreEmptyLines()
                .withIgnoreSurroundingSpaces())) {
      long lineNumber = 1;
      for (CSVRecord record : parser) {
        lineNumber++;
        List<String> cells = new ArrayList<>(record.size());
        for (int i = 0; i < record.size(); i++) {
          cells.add(record.get(i));
        }
        rows.add(new ParsedRow(lineNumber, record.isConsistent(), cells));
      }
    }
    return rows;
  }

  private List<ParsedRow> parseChunked(File csvFile, char delimiter, int chunkBytes)
      throws IOException {
    List<ParsedRow> rows = new ArrayList<>();
    int chunkCount = 0;
    try (CsvChunkSplitter splitter = new CsvChunkSplitter(csvFile, delimiter, chunkBytes)) {
      CsvChunkSplitter.HeaderResult header = splitter.readHeader();
      assertFalse(header.requiresFallback);
      assertNotNull(header.headerMap);
      int expectedCols = header.headerMap.size();

      CSVFormat bodyFormat =
          CSVFormat.DEFAULT
              .withDelimiter(delimiter)
              .withEscape('\\')
              .withIgnoreEmptyLines()
              .withIgnoreSurroundingSpaces();

      CsvChunkSplitter.CsvChunk chunk;
      long seq = 0;
      while ((chunk = splitter.nextChunk(0, seq++)) != null) {
        chunkCount++;
        long lineNumber = chunk.startingLineNumber;
        long seenInChunk = 0;
        try (CSVParser parser =
            CSVParser.parse(
                new InputStreamReader(
                    new ByteArrayInputStream(chunk.data, 0, chunk.length),
                    Charset.defaultCharset()),
                bodyFormat)) {
          for (CSVRecord record : parser) {
            lineNumber++;
            seenInChunk++;
            List<String> cells = new ArrayList<>(record.size());
            for (int i = 0; i < record.size(); i++) {
              cells.add(record.get(i));
            }
            rows.add(new ParsedRow(lineNumber, record.size() == expectedCols, cells));
          }
        }
        assertEquals(
            "Chunk record count must match Commons CSV records parsed",
            chunk.recordCount,
            seenInChunk);
      }
    }
    assertTrue("Expected at least 1 chunk", chunkCount >= 1);
    return rows;
  }

  @Test
  public void complexQuotingEscapesNewlinesAndUnevenColumns_exactEquivalenceAcrossChunkSizes()
      throws IOException {
    String csv =
        "colA,colB,colC,colD\n"
            + "1,\"simple\",3,4\n"
            + "\n" // empty line (ignored)
            + "2,\"quoted\nwith\nnewlines\",3,4\n"
            + "3,\"escaped \\\"quotes\\\" and \\\\ backslash\",3,4\n"
            + "4,\"doubled \"\"quotes\"\" inside\",3,4\n"
            + "5,unquoted\"quote\"mid,3,4\n"
            + "6,escaped\\nliteral,3,4\n"
            + "7,escaped\\\nnewline,3,4\n"
            + "8,escaped\\\\,3,4\n"
            + "9,only_two_cols\n" // inconsistent (fewer)
            + "10,a,b,c,extra_col\n" // inconsistent (more)
            + "   \n" // whitespace-only line (NOT ignored by ignoreEmptyLines!)
            + "11,  \"spaced quote\"  , trailing , \"\"\n"
            + "12,last_row_no_newline,3,4";

    File file = testFolder.newFile("gnarly.csv");
    Files.writeString(file.toPath(), csv, StandardCharsets.UTF_8);

    List<ParsedRow> expected = parseSequential(file, ',');
    // Test multiple tiny chunk sizes to force splits at every conceivable boundary.
    for (int chunkBytes : Arrays.asList(1, 7, 17, 32, 64, 128, 4096)) {
      List<ParsedRow> actual = parseChunked(file, ',', chunkBytes);
      assertEquals("Mismatch at chunkBytes=" + chunkBytes, expected, actual);
    }
  }

  @Test
  public void utf8BomAndCrlfAndTrailingEmptyLines_exactEquivalence() throws IOException {
    File file = testFolder.newFile("bom_crlf.csv");
    String body =
        "Year,Place,Value\r\n"
            + "2020,\"geoId/06\r\nmultiline\",100\r\n"
            + "\r\n"
            + "\r\n"
            + "2021,geoId/01,200\r\n"
            + "2022,\"a \\\"b\\\" \\\\\",300\r\n"
            + "\r\n";
    try (FileOutputStream fos = new FileOutputStream(file)) {
      // UTF-8 BOM: EF BB BF
      fos.write(new byte[] {(byte) 0xEF, (byte) 0xBB, (byte) 0xBF});
      fos.write(body.getBytes(StandardCharsets.UTF_8));
    }

    List<ParsedRow> expected = parseSequential(file, ',');
    for (int chunkBytes : Arrays.asList(5, 19, 50, 1024)) {
      List<ParsedRow> actual = parseChunked(file, ',', chunkBytes);
      assertEquals("Mismatch at chunkBytes=" + chunkBytes, expected, actual);
    }
  }

  @Test
  public void tsvDelimiterWithSpaces_exactEquivalence() throws IOException {
    String tsv = "a\tb\tc\n" + "1\t\"hello\tworld\"\t3\n" + "2\t  spaced value  \t4\n" + "3\t\t5\n";
    File file = testFolder.newFile("data.tsv");
    Files.writeString(file.toPath(), tsv, StandardCharsets.UTF_8);

    List<ParsedRow> expected = parseSequential(file, '\t');
    for (int chunkBytes : Arrays.asList(8, 20, 1024)) {
      List<ParsedRow> actual = parseChunked(file, '\t', chunkBytes);
      assertEquals("Mismatch at chunkBytes=" + chunkBytes, expected, actual);
    }
  }

  @Test
  public void emptyFileAndHeaderOnlyFile_handledCleanly() throws IOException {
    File empty = testFolder.newFile("empty.csv");
    Files.writeString(empty.toPath(), "", StandardCharsets.UTF_8);
    try (CsvChunkSplitter splitter = new CsvChunkSplitter(empty, ',', 64)) {
      CsvChunkSplitter.HeaderResult header = splitter.readHeader();
      assertFalse(header.requiresFallback);
      assertNull(header.headerMap);
      assertNull(splitter.nextChunk(0, 0));
    }

    File headerOnly = testFolder.newFile("header_only.csv");
    Files.writeString(headerOnly.toPath(), "a,b,c\n\n", StandardCharsets.UTF_8);
    try (CsvChunkSplitter splitter = new CsvChunkSplitter(headerOnly, ',', 64)) {
      CsvChunkSplitter.HeaderResult header = splitter.readHeader();
      assertNotNull(header.headerMap);
      assertEquals(3, header.headerMap.size());
      assertNull(splitter.nextChunk(0, 0));
    }
  }
}
