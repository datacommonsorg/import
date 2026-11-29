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

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.datacommons.proto.Debug;
import org.datacommons.proto.Mcf;
import org.datacommons.util.LogWrapper;
import org.datacommons.util.McfParser;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class McfChunkSplitterTest {
  @Rule public TemporaryFolder testFolder = new TemporaryFolder();

  @Test
  public void multiNodeWithCommentsBlankLinesAndCrlf_exactNodeAndLineNumberMatch()
      throws IOException {
    String mcf =
        "# Leading comment\n"
            + "// Another comment\n"
            + "\n"
            + "Node: dcid:PlaceA\r\n"
            + "typeOf: dcid:Place\r\n"
            + "name: \"Alpha\"\r\n"
            + "\r\n"
            + "# Mid-file comment\n"
            + "Node: LocalB\n"
            + "typeOf: dcid:StatisticalVariable\n"
            + "measuredProperty: dcid:count\n"
            + "populationType: dcid:Person\n"
            + "Node: \"MalformedQuotedNode\"\n" // Must NOT split before malformed Node line!
            + "name: \"StillOnLocalB\"\n"
            + "\n"
            + "  Node : dcid:PlaceC\n"
            + "typeOf: dcid:City\n"
            + "containedInPlace: l:LocalB\n"
            + "// trailing comment\n"
            + "Node: dcid:PlaceD\n"
            + "typeOf: dcid:State\n"
            + "name: \"Delta\"";

    File file = testFolder.newFile("sample.mcf");
    Files.writeString(file.toPath(), mcf, StandardCharsets.UTF_8);

    // Sequential reference parse.
    LogWrapper seqLog = new LogWrapper(Debug.Log.newBuilder());
    List<Mcf.McfGraph> expectedNodes = new ArrayList<>();
    try (McfParser parser =
        McfParser.init(Mcf.McfType.INSTANCE_MCF, file.getPath(), false, seqLog)) {
      Mcf.McfGraph g;
      while ((g = parser.parseNextNode()) != null) {
        expectedNodes.add(g);
      }
    }
    assertEquals(4, expectedNodes.size());

    // Chunked parse across tiny chunk sizes.
    for (int chunkBytes : Arrays.asList(1, 25, 60, 120, 4096)) {
      LogWrapper chunkLog = new LogWrapper(Debug.Log.newBuilder());
      List<Mcf.McfGraph> actualNodes = new ArrayList<>();
      int chunks = 0;
      try (McfChunkSplitter splitter = new McfChunkSplitter(file, chunkBytes)) {
        McfChunkSplitter.McfChunk chunk;
        long seq = 0;
        while ((chunk = splitter.nextChunk(0, seq++)) != null) {
          chunks++;
          try (McfParser parser =
              McfParser.initFromChunk(
                  Mcf.McfType.INSTANCE_MCF,
                  chunk.fileName,
                  chunk.data,
                  chunk.length,
                  chunk.startingLineNumber,
                  false,
                  chunkLog)) {
            Mcf.McfGraph g;
            while ((g = parser.parseNextNode()) != null) {
              actualNodes.add(g);
            }
          }
        }
      }
      if (chunkBytes <= 60) {
        assertTrue("Expected multiple chunks for chunkBytes=" + chunkBytes, chunks > 1);
      }
      assertEquals("Node list mismatch at chunkBytes=" + chunkBytes, expectedNodes, actualNodes);
      assertEquals(
          "Log entries mismatch at chunkBytes=" + chunkBytes,
          seqLog.getLog().getEntriesList(),
          chunkLog.getLog().getEntriesList());
    }
  }
}
