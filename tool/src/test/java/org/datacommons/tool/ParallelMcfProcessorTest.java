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

import com.google.protobuf.util.JsonFormat;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Set;
import org.apache.logging.log4j.LogManager;
import org.datacommons.proto.Debug;
import org.datacommons.proto.Mcf;
import org.datacommons.util.FileGroup;
import org.datacommons.util.LogWrapper;
import org.datacommons.util.McfParser;
import org.datacommons.util.McfUtil;
import org.datacommons.util.SummaryReportGenerator;
import org.datacommons.util.TmcfCsvParser;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class ParallelMcfProcessorTest {
  @Rule public TemporaryFolder testFolder = new TemporaryFolder();

  private boolean prevTmcfTestMode;
  private boolean prevSummaryTestMode;
  private boolean prevLogTestMode;

  @Before
  public void setUp() {
    prevTmcfTestMode = TmcfCsvParser.TEST_mode;
    prevSummaryTestMode = SummaryReportGenerator.TEST_mode;
    prevLogTestMode = LogWrapper.TEST_MODE;
    TmcfCsvParser.TEST_mode = true;
    SummaryReportGenerator.TEST_mode = true;
    LogWrapper.TEST_MODE = false;
  }

  @After
  public void tearDown() {
    TmcfCsvParser.TEST_mode = prevTmcfTestMode;
    SummaryReportGenerator.TEST_mode = prevSummaryTestMode;
    LogWrapper.TEST_MODE = prevLogTestMode;
  }

  private Args buildArgs(File[] inputFiles, Path outputDir, int numThreads) throws IOException {
    Files.createDirectories(outputDir);
    Args args = new Args();
    args.doExistenceChecks = false;
    args.resolutionMode = Args.ResolutionMode.LOCAL;
    args.doCoordinatesResolution = false;
    args.doStatChecks = true;
    args.generateSummaryReport = true;
    args.generateOptimizedGraph = false;
    args.includeRuntimeMetadata = false;
    args.checkObservationAbout = false;
    args.numThreads = numThreads;
    args.outputDir = outputDir;
    args.fileGroup =
        FileGroup.build(
            inputFiles, null, ',', LogManager.getLogger(ParallelMcfProcessorTest.class));
    args.outputFiles = new HashMap<>();
    for (Args.OutputFileType type : Args.OutputFileType.values()) {
      args.outputFiles.put(type, outputDir.resolve(type.name().toLowerCase() + ".mcf"));
    }
    return args;
  }

  private static Debug.Log parseReport(Path reportPath) throws IOException {
    String json = Files.readString(reportPath, StandardCharsets.UTF_8);
    Debug.Log.Builder b = Debug.Log.newBuilder();
    JsonFormat.parser().merge(json, b);
    return b.build();
  }

  private static String normalizedMcf(Path mcfPath) throws IOException {
    Mcf.McfGraph g =
        McfParser.parseInstanceMcfFile(mcfPath.toString(), false, new LogWrapper(null));
    return McfUtil.serializeMcfGraph(g, true);
  }

  @Test
  public void multiFileStandaloneMcf_inMemoryN1_inMemoryN8_andStreamingN8_allMatchExactly()
      throws Exception {
    // File 1: independent schema nodes, duplicate node part 1, multi-hop l: target, complex value,
    // and a parse error (verifying Pass 2 does NOT double-log parse errors!).
    File mcf1 = testFolder.newFile("schema_a.mcf");
    StringBuilder s1 = new StringBuilder();
    s1.append("# Header comment\n");
    for (int i = 0; i < 40; i++) {
      s1.append("Node: dcid:UniqueNode_").append(i).append('\n');
      s1.append("typeOf: dcid:Place\n");
      s1.append("name: \"Place ").append(i).append("\"\n\n");
    }
    // Cross-file duplicate node (part 1 of 3)
    s1.append("Node: dcid:SharedStatVar\n");
    s1.append("typeOf: dcid:StatisticalVariable\n");
    s1.append("populationType: dcid:Person\n");
    s1.append("measuredProperty: dcid:count\n");
    s1.append("age: [Years 18 24]\n\n");
    // Multi-hop local ref chain target (base node with DCID)
    s1.append("Node: LocalPlaceBase\n");
    s1.append("dcid: \"geoId/06\"\n");
    s1.append("typeOf: dcid:State\n\n");
    // Independent SVObs without explicit dcid (needs DcidGenerator on worker!)
    s1.append("Node: IndepObs1\n");
    s1.append("typeOf: dcid:StatVarObservation\n");
    s1.append("variableMeasured: dcid:Count_Person\n");
    s1.append("observationAbout: dcid:geoId/01\n");
    s1.append("observationDate: \"2020\"\n");
    s1.append("value: 42\n\n");
    // Intentional malformed line to verify exact single-logging (no double log in 2-pass!).
    s1.append("BadLineWithoutColon\n");
    Files.writeString(mcf1.toPath(), s1.toString(), StandardCharsets.UTF_8);

    // File 2: duplicate node part 2, another StatVar with same complex value [Years 18 24],
    // middle node of l: chain, and an orphan l: ref node!
    File mcf2 = testFolder.newFile("schema_b.mcf");
    StringBuilder s2 = new StringBuilder();
    s2.append("Node: dcid:SharedStatVar\n");
    s2.append("typeOf: dcid:StatisticalVariable\n");
    s2.append("name: \"Shared Person Count 18-24\"\n");
    s2.append("populationType: dcid:Person\n");
    s2.append("measuredProperty: dcid:count\n");
    s2.append("age: [Years 18 24]\n\n");

    s2.append("Node: dcid:SecondStatVar\n");
    s2.append("typeOf: dcid:StatisticalVariable\n");
    s2.append("populationType: dcid:Person\n");
    s2.append("measuredProperty: dcid:count\n");
    s2.append("age: [Years 18 24]\n\n"); // Generates duplicate complex value node Years18To24!

    // Links to LocalPlaceBase via l:
    s2.append("Node: LinkedObs\n");
    s2.append("typeOf: dcid:StatVarObservation\n");
    s2.append("variableMeasured: dcid:Count_Person\n");
    s2.append("observationAbout: l:LocalPlaceBase\n");
    s2.append("observationDate: \"2021\"\n");
    s2.append("value: 100\n\n");

    // Duplicate SVObs without DCID split across File 2 & File 3
    s2.append("Node: SplitObs\n");
    s2.append("typeOf: dcid:StatVarObservation\n");
    s2.append("variableMeasured: dcid:Count_Person\n");
    s2.append("observationAbout: dcid:geoId/06\n\n");

    // Orphan local reference -> must land in failed_instance_mcf_nodes.mcf!
    s2.append("Node: OrphanNode\n");
    s2.append("typeOf: dcid:StatVarObservation\n");
    s2.append("variableMeasured: dcid:Count_Person\n");
    s2.append("observationAbout: l:NonExistentPlace\n");
    s2.append("observationDate: \"2022\"\n");
    s2.append("value: 7\n\n");
    Files.writeString(mcf2.toPath(), s2.toString(), StandardCharsets.UTF_8);

    // File 3: duplicate node part 3 + rest of SplitObs + more independent nodes.
    File mcf3 = testFolder.newFile("schema_c.mcf");
    StringBuilder s3 = new StringBuilder();
    s3.append("Node: dcid:SharedStatVar\n");
    s3.append("description: \"Merged from file 3\"\n\n");

    s3.append("Node: SplitObs\n");
    s3.append("observationDate: \"2022\"\n");
    s3.append("value: 250\n\n");

    for (int i = 40; i < 65; i++) {
      s3.append("Node: dcid:UniqueNode_").append(i).append('\n');
      s3.append("typeOf: dcid:Place\n");
      s3.append("name: \"Place ").append(i).append("\"\n\n");
    }
    Files.writeString(mcf3.toPath(), s3.toString(), StandardCharsets.UTF_8);

    File[] inputs = new File[] {mcf1, mcf2, mcf3};
    Path outMem1 = testFolder.newFolder("out_mem_n1").toPath();
    Path outMem8 = testFolder.newFolder("out_mem_n8").toPath();
    Path outStream8 = testFolder.newFolder("out_stream_n8").toPath();

    // 1. In-memory n=1 (high threshold)
    Args aMem1 = buildArgs(inputs, outMem1, 1);
    assertEquals(
        Integer.valueOf(0), Processor.process(aMem1, 4096, 1024 * 1024, 100L * 1024 * 1024));

    // 2. In-memory n=8 (tiny 150B chunks, high threshold)
    Args aMem8 = buildArgs(inputs, outMem8, 8);
    assertEquals(Integer.valueOf(0), Processor.process(aMem8, 4096, 150, 100L * 1024 * 1024));

    // 3. 2-pass bounded-memory streaming n=8 (threshold forced to 512 bytes, tiny 150B chunks!)
    Args aStream8 = buildArgs(inputs, outStream8, 8);
    assertEquals(Integer.valueOf(0), Processor.process(aStream8, 4096, 150, 512L));

    // Compare normalized resolved instance_mcf_nodes.mcf across all 3 runs!
    String mcfMem1 = normalizedMcf(outMem1.resolve("instance_mcf_nodes.mcf"));
    String mcfMem8 = normalizedMcf(outMem8.resolve("instance_mcf_nodes.mcf"));
    String mcfStream8 = normalizedMcf(outStream8.resolve("instance_mcf_nodes.mcf"));
    assertEquals("In-memory n=1 vs n=8 resolved MCF mismatch", mcfMem1, mcfMem8);
    assertEquals("In-memory n=1 vs Streaming n=8 resolved MCF mismatch", mcfMem1, mcfStream8);

    // Compare failed_instance_mcf_nodes.mcf across all 3 runs!
    String failMem1 = normalizedMcf(outMem1.resolve("failed_instance_mcf_nodes.mcf"));
    String failMem8 = normalizedMcf(outMem8.resolve("failed_instance_mcf_nodes.mcf"));
    String failStream8 = normalizedMcf(outStream8.resolve("failed_instance_mcf_nodes.mcf"));
    assertEquals("In-memory n=1 vs n=8 failed MCF mismatch", failMem1, failMem8);
    assertEquals("In-memory n=1 vs Streaming n=8 failed MCF mismatch", failMem1, failStream8);

    // Compare summary_report.csv across all 3 runs!
    String csvMem1 =
        Files.readString(outMem1.resolve("summary_report.csv"), StandardCharsets.UTF_8);
    String csvMem8 =
        Files.readString(outMem8.resolve("summary_report.csv"), StandardCharsets.UTF_8);
    String csvStream8 =
        Files.readString(outStream8.resolve("summary_report.csv"), StandardCharsets.UTF_8);
    assertEquals(csvMem1, csvMem8);
    assertEquals(csvMem1, csvStream8);

    // Compare report.json levelSummary & entries!
    Debug.Log logMem1 = parseReport(outMem1.resolve("report.json"));
    Debug.Log logMem8 = parseReport(outMem8.resolve("report.json"));
    Debug.Log logStream8 = parseReport(outStream8.resolve("report.json"));
    assertEquals(logMem1.getLevelSummaryMap(), logMem8.getLevelSummaryMap());
    assertEquals(logMem1.getLevelSummaryMap(), logStream8.getLevelSummaryMap());

    // Exact parse error count = 1 (NOT double-logged in 2-pass streaming!).
    assertEquals(
        1L,
        logStream8
            .getLevelSummaryMap()
            .get("LEVEL_ERROR")
            .getCountersMap()
            .get("MCF_MalformedColonLessLine")
            .longValue());
    assertEquals(
        1L,
        logStream8
            .getLevelSummaryMap()
            .get("LEVEL_ERROR")
            .getCountersMap()
            .get("Resolution_OrphanLocalReference_observationAbout")
            .longValue());

    // Entries sets must match across all 3 runs!
    Set<Debug.Log.Entry> entriesMem1 = new HashSet<>(logMem1.getEntriesList());
    Set<Debug.Log.Entry> entriesMem8 = new HashSet<>(logMem8.getEntriesList());
    Set<Debug.Log.Entry> entriesStream8 = new HashSet<>(logStream8.getEntriesList());
    assertEquals(entriesMem1, entriesMem8);
    assertEquals(entriesMem1, entriesStream8);

    // Verify duplicate Years18To24 complex value node appears only ONCE in output!
    String rawStreamMcf =
        Files.readString(outStream8.resolve("instance_mcf_nodes.mcf"), StandardCharsets.UTF_8);
    int firstIdx = rawStreamMcf.indexOf("Node: Years18To24\n");
    assertTrue("Expected complex value node Years18To24", firstIdx >= 0);
    assertEquals(
        "Years18To24 should only be emitted once",
        -1,
        rawStreamMcf.indexOf("Node: Years18To24\n", firstIdx + 1));
  }

  @Test
  public void mcfTextWriter_matchesMcfUtilSerializeGraphCharForChar() throws IOException {
    String mcf =
        "Node: dcid:TestNode\n"
            + "typeOf: dcid:Place\n"
            + "name: \"Hello World\"\n"
            + "population: 12345\n"
            + "containedInPlace: dcid:country/USA, l:LocalParent\n\n"
            + "Node: LocalParent\n"
            + "typeOf: dcid:Country\n"
            + "isoCode: \"US\"\n";
    Mcf.McfGraph graph = McfParser.parseInstanceMcfString(mcf, false, new LogWrapper(null));
    String expected = McfUtil.serializeMcfGraph(graph, false);
    StringBuilder actual = new StringBuilder();
    McfTextWriter.appendGraph(actual, graph);
    assertEquals(expected, actual.toString());
  }
}
