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
import java.util.List;
import org.apache.logging.log4j.LogManager;
import org.datacommons.proto.Debug;
import org.datacommons.util.FileGroup;
import org.datacommons.util.LogWrapper;
import org.datacommons.util.SummaryReportGenerator;
import org.datacommons.util.TmcfCsvParser;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class ParallelTableProcessorTest {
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

  private Args buildArgs(
      File[] inputFiles,
      Path outputDir,
      int numThreads,
      Args.ResolutionMode resolutionMode,
      boolean doStatChecks,
      boolean generateSummaryReport,
      boolean generateOptimizedGraph)
      throws IOException {
    Files.createDirectories(outputDir);
    Args args = new Args();
    args.doExistenceChecks = false;
    args.resolutionMode = resolutionMode;
    args.doCoordinatesResolution = false;
    args.doStatChecks = doStatChecks;
    args.generateSummaryReport = generateSummaryReport;
    args.generateOptimizedGraph = generateOptimizedGraph;
    args.includeRuntimeMetadata = false;
    args.checkObservationAbout = false;
    args.numThreads = numThreads;
    args.outputDir = outputDir;
    args.fileGroup =
        FileGroup.build(
            inputFiles, null, ',', LogManager.getLogger(ParallelTableProcessorTest.class));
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

  @Test
  public void singleAndMultiCsv_n1MatchesN8ByteForByteAndExactLogOrder() throws Exception {
    File tmcf = testFolder.newFile("obs.tmcf");
    String tmcfContent =
        "Node: E:Obs->E0\n"
            + "typeOf: dcid:StatVarObservation\n"
            + "variableMeasured: C:Obs->SV\n"
            + "observationAbout: C:Obs->Place\n"
            + "observationDate: C:Obs->Date\n"
            + "value: C:Obs->Value\n"
            + "unit: C:Obs->Unit\n"
            + "measurementMethod: dcid:TestMethod\n";
    Files.writeString(tmcf.toPath(), tmcfContent, StandardCharsets.UTF_8);

    // Build 3 CSV files with >30 empty unit cells (testing 30-entry cap across chunks),
    // inconsistent column rows, inconsistent SVObs values, and multi-place/SV data.
    File csv1 = testFolder.newFile("part1.csv");
    File csv2 = testFolder.newFile("part2.csv");
    File csv3 = testFolder.newFile("part3.csv");

    StringBuilder sb1 = new StringBuilder("SV,Place,Date,Value,Unit\n");
    for (int i = 0; i < 120; i++) {
      String place = "dcid:geoId/0" + (1 + (i % 6));
      String sv = (i % 2 == 0) ? "dcid:Count_Person" : "dcid:Count_Household";
      String date = String.format("%04d-%02d", 2000 + (i / 12), 1 + (i % 12));
      String unit = (i % 3 == 0) ? "" : "dcid:Person";
      if (i == 15 || i == 77) {
        sb1.append("bad_inconsistent_row_only_two_cols,oops\n");
      }
      sb1.append(sv)
          .append(',')
          .append(place)
          .append(',')
          .append(date)
          .append(',')
          .append(100 + i)
          .append(',')
          .append(unit)
          .append('\n');
    }
    // Intentional inconsistent duplicate SVObs (same key as i=0, different value!).
    sb1.append("dcid:Count_Person,dcid:geoId/01,2000-01,99999,\n");
    Files.writeString(csv1.toPath(), sb1.toString(), StandardCharsets.UTF_8);

    StringBuilder sb2 = new StringBuilder("SV,Place,Date,Value,Unit\n");
    for (int i = 0; i < 80; i++) {
      String place = "dcid:geoId/1" + (i % 5);
      String date = String.format("%04d-%02d", 2015 + (i / 12), 1 + (i % 12));
      sb2.append("dcid:Count_Person,")
          .append(place)
          .append(',')
          .append(date)
          .append(',')
          .append(500 + i)
          .append(',')
          .append((i % 2 == 0) ? "" : "dcid:Person")
          .append('\n');
    }
    Files.writeString(csv2.toPath(), sb2.toString(), StandardCharsets.UTF_8);

    // Header-only CSV (0 data rows).
    Files.writeString(csv3.toPath(), "SV,Place,Date,Value,Unit\n", StandardCharsets.UTF_8);

    File[] inputs = new File[] {tmcf, csv1, csv2, csv3};
    Path outN1 = testFolder.newFolder("out_n1").toPath();
    Path outN8 = testFolder.newFolder("out_n8").toPath();

    Args args1 = buildArgs(inputs, outN1, 1, Args.ResolutionMode.LOCAL, true, true, true);
    Args args8 = buildArgs(inputs, outN8, 8, Args.ResolutionMode.LOCAL, true, true, true);

    // Tiny chunk size (300 bytes) forces dozens of parallel chunks per CSV!
    assertEquals(Integer.valueOf(0), Processor.process(args1, 300, 300, 64L * 1024 * 1024));
    assertEquals(Integer.valueOf(0), Processor.process(args8, 300, 300, 64L * 1024 * 1024));

    // 1. Output MCF files must be 100% byte-identical!
    for (String mcfName : List.of("table_mcf_nodes_part1.mcf", "table_mcf_nodes_part2.mcf")) {
      byte[] b1 = Files.readAllBytes(outN1.resolve(mcfName));
      byte[] b8 = Files.readAllBytes(outN8.resolve(mcfName));
      assertArrayEquals("MCF bytes differ for " + mcfName, b1, b8);
    }
    // Header-only part3 should NOT have created a table MCF file in LOCAL mode.
    assertFalse(Files.exists(outN1.resolve("table_mcf_nodes_part3.mcf")));
    assertFalse(Files.exists(outN8.resolve("table_mcf_nodes_part3.mcf")));

    // 2. summary_report.csv must be 100% byte-identical!
    assertEquals(
        Files.readString(outN1.resolve("summary_report.csv"), StandardCharsets.UTF_8),
        Files.readString(outN8.resolve("summary_report.csv"), StandardCharsets.UTF_8));

    // 3. report.json counters, entries (IN EXACT ORDER!), and statsCheckSummary must match!
    Debug.Log log1 = parseReport(outN1.resolve("report.json"));
    Debug.Log log8 = parseReport(outN8.resolve("report.json"));
    assertEquals(1, log1.getCommandArgs().getNumThreads());
    assertEquals(8, log8.getCommandArgs().getNumThreads());
    assertEquals(log1.getLevelSummaryMap(), log8.getLevelSummaryMap());
    assertEquals(log1.getEntriesList(), log8.getEntriesList());
    assertEquals(log1.getStatsCheckSummaryList(), log8.getStatsCheckSummaryList());

    // Verify expected counters actually fired.
    assertEquals(
        2L,
        log8.getLevelSummaryMap()
            .get("LEVEL_ERROR")
            .getCountersMap()
            .get("CSV_InconsistentRows")
            .longValue());
    assertEquals(
        1L,
        log8.getLevelSummaryMap()
            .get("LEVEL_ERROR")
            .getCountersMap()
            .get("Sanity_InconsistentSvObsValues")
            .longValue());
    long emptyUnitCount =
        log8.getLevelSummaryMap()
            .get("LEVEL_WARNING")
            .getCountersMap()
            .get("StrSplit_EmptyToken_unit");
    assertTrue("Expected >30 empty unit warnings, got " + emptyUnitCount, emptyUnitCount > 30);
    // Exactly 30 exemplar entries kept for StrSplit_EmptyToken_unit.
    long emptyUnitEntries =
        log8.getEntriesList().stream()
            .filter(e -> "StrSplit_EmptyToken_unit".equals(e.getCounterKey()))
            .count();
    assertEquals(30L, emptyUnitEntries);

    // 4. Optimized graph .pb files produced for both runs.
    assertTrue(Files.size(outN1.resolve("part1_optimized_graph.pb")) > 0);
    assertTrue(Files.size(outN8.resolve("part1_optimized_graph.pb")) > 0);
  }

  @Test
  public void statChecksDisabledWithSummaryReportEnabled_doesNotThrowNpe() throws Exception {
    File tmcf = testFolder.newFile("simple.tmcf");
    Files.writeString(
        tmcf.toPath(),
        "Node: E:T->E0\n"
            + "typeOf: dcid:StatVarObservation\n"
            + "variableMeasured: dcid:Count_Person\n"
            + "observationAbout: C:T->Place\n"
            + "observationDate: C:T->Date\n"
            + "value: C:T->Val\n",
        StandardCharsets.UTF_8);

    File csv = testFolder.newFile("simple.csv");
    Files.writeString(
        csv.toPath(),
        "Place,Date,Val\ndcid:geoId/06,2020,10\ndcid:geoId/01,2020,20\n",
        StandardCharsets.UTF_8);

    Path outDir = testFolder.newFolder("out_no_stats").toPath();
    Args args =
        buildArgs(
            new File[] {tmcf, csv},
            outDir,
            4,
            Args.ResolutionMode.LOCAL,
            /* doStatChecks= */ false,
            /* generateSummaryReport= */ true,
            /* generateOptimizedGraph= */ false);

    assertEquals(Integer.valueOf(0), Processor.process(args, 32, 32, 64L * 1024 * 1024));
    assertTrue(Files.exists(outDir.resolve("report.json")));
    assertTrue(Files.exists(outDir.resolve("summary_report.html")));
    assertTrue(Files.exists(outDir.resolve("summary_report.csv")));
    assertTrue(Files.exists(outDir.resolve("table_mcf_nodes_simple.mcf")));
  }

  @Test
  public void resolutionNoneAndFatalHeader_preserveExactContract() throws Exception {
    File tmcf = testFolder.newFile("none.tmcf");
    Files.writeString(
        tmcf.toPath(),
        "Node: E:T->E0\n"
            + "typeOf: dcid:StatVarObservation\n"
            + "variableMeasured: dcid:Count_Person\n"
            + "observationAbout: C:T->Place\n"
            + "observationDate: C:T->Date\n"
            + "value: C:T->Val\n",
        StandardCharsets.UTF_8);

    // CSV with only an inconsistent row in NONE mode must still open/create the output file.
    File csv = testFolder.newFile("none.csv");
    Files.writeString(csv.toPath(), "Place,Date,Val\nonly_one_col\n", StandardCharsets.UTF_8);

    Path outNone = testFolder.newFolder("out_none").toPath();
    Args argsNone =
        buildArgs(
            new File[] {tmcf, csv}, outNone, 4, Args.ResolutionMode.NONE, false, false, false);
    assertEquals(Integer.valueOf(0), Processor.process(argsNone, 32, 32, 64L * 1024 * 1024));
    assertTrue(Files.exists(outNone.resolve("table_mcf_nodes_none.mcf")));

    // Fatal TMCF missing column must abort with -1 and NOT write LEVEL_INFO counters.
    File badCsv = testFolder.newFile("missing_col.csv");
    Files.writeString(badCsv.toPath(), "Place,Date\ndcid:geoId/06,2020\n", StandardCharsets.UTF_8);
    Path outFatal = testFolder.newFolder("out_fatal").toPath();
    Args argsFatal =
        buildArgs(
            new File[] {tmcf, badCsv}, outFatal, 4, Args.ResolutionMode.LOCAL, false, false, false);
    assertEquals(Integer.valueOf(-1), Processor.process(argsFatal, 32, 32, 64L * 1024 * 1024));
    Debug.Log fatalLog = parseReport(outFatal.resolve("report.json"));
    assertFalse(fatalLog.getLevelSummaryMap().containsKey("LEVEL_INFO"));
    assertEquals(
        1L,
        fatalLog
            .getLevelSummaryMap()
            .get("LEVEL_FATAL")
            .getCountersMap()
            .get("CSV_TmcfCheckFailure")
            .longValue());
  }

  @Test
  public void entityRefsDcidPropComplexValuesAndFailedNodes_n1MatchesN8Exactly() throws Exception {
    File tmcf = testFolder.newFile("entities.tmcf");
    String tmcfContent =
        "Node: E:Ent->E0\n"
            + "typeOf: dcid:Place\n"
            + "dcid: C:Ent->PlaceDcid\n"
            + "name: C:Ent->PlaceName\n\n"
            + "Node: E:Ent->E1\n"
            + "typeOf: dcid:StatVarObservation\n"
            + "variableMeasured: dcid:Count_Person\n"
            + "observationAbout: E:Ent->E0\n"
            + "observationDate: C:Ent->Date\n"
            + "value: C:Ent->Val\n\n"
            + "Node: E:Ent->E2\n"
            + "typeOf: dcid:StatisticalVariable\n"
            + "dcid: C:Ent->SvDcid\n"
            + "populationType: dcid:Person\n"
            + "measuredProperty: dcid:count\n"
            + "statType: dcid:measuredValue\n"
            + "age: C:Ent->AgeRange\n\n"
            + "Node: E:Ent->E3\n"
            + "typeOf: dcid:Place\n"
            + "isoCode: C:Ent->Iso\n";
    Files.writeString(tmcf.toPath(), tmcfContent, StandardCharsets.UTF_8);

    File csv = testFolder.newFile("entities.csv");
    StringBuilder sb = new StringBuilder("PlaceDcid,PlaceName,Date,Val,SvDcid,AgeRange,Iso\n");
    for (int i = 0; i < 60; i++) {
      // Every 10th row has empty PlaceDcid -> triggers CSV_EmptyDcidReferences and skips E0.
      String placeDcid = (i % 10 == 5) ? "" : ("geoId/" + String.format("%05d", i));
      String svDcid = "TestSv_" + i;
      String ageRange = (i % 3 == 0) ? "\"[Years 18 24]\"" : "\"[Years 25 34]\"";
      sb.append(placeDcid)
          .append(",\"Place ")
          .append(i)
          .append("\",")
          .append(2000 + i)
          .append(',')
          .append(10 + i)
          .append(',')
          .append(svDcid)
          .append(',')
          .append(ageRange)
          .append(",US-")
          .append(i)
          .append('\n');
    }
    Files.writeString(csv.toPath(), sb.toString(), StandardCharsets.UTF_8);

    File[] inputs = new File[] {tmcf, csv};
    Path out1 = testFolder.newFolder("ent_n1").toPath();
    Path out8 = testFolder.newFolder("ent_n8").toPath();

    Args a1 = buildArgs(inputs, out1, 1, Args.ResolutionMode.LOCAL, false, false, false);
    Args a8 = buildArgs(inputs, out8, 8, Args.ResolutionMode.LOCAL, false, false, false);

    assertEquals(Integer.valueOf(0), Processor.process(a1, 200, 200, 64L * 1024 * 1024));
    assertEquals(Integer.valueOf(0), Processor.process(a8, 200, 200, 64L * 1024 * 1024));

    assertArrayEquals(
        Files.readAllBytes(out1.resolve("table_mcf_nodes_entities.mcf")),
        Files.readAllBytes(out8.resolve("table_mcf_nodes_entities.mcf")));
    assertArrayEquals(
        Files.readAllBytes(out1.resolve("failed_table_mcf_nodes_entities.mcf")),
        Files.readAllBytes(out8.resolve("failed_table_mcf_nodes_entities.mcf")));

    Debug.Log log1 = parseReport(out1.resolve("report.json"));
    Debug.Log log8 = parseReport(out8.resolve("report.json"));
    assertEquals(log1.getLevelSummaryMap(), log8.getLevelSummaryMap());
    assertEquals(log1.getEntriesList(), log8.getEntriesList());
  }

  @Test
  public void computeMaxInFlightChunks_boundedForLargeThreadCountsAndSmallHeaps() {
    assertEquals(
        8,
        ParallelTableProcessor.computeMaxInFlightChunks(
            4, 8L * 1024 * 1024 * 1024, 2 * 1024 * 1024));
    // Huge -n=300 on 2 GB heap with 4 MB chunks must stay tightly bounded.
    int cappedSmallHeap =
        ParallelTableProcessor.computeMaxInFlightChunks(
            300, 2L * 1024 * 1024 * 1024, 4 * 1024 * 1024);
    assertTrue(
        "Expected bounded window <= "
            + ParallelTableProcessor.MAX_IN_FLIGHT_CHUNKS
            + ", got "
            + cappedSmallHeap,
        cappedSmallHeap <= ParallelTableProcessor.MAX_IN_FLIGHT_CHUNKS);
    assertTrue("Expected window >= 4, got " + cappedSmallHeap, cappedSmallHeap >= 4);
    // Huge -n=300 on 384 GB heap is capped at MAX_IN_FLIGHT_CHUNKS (24).
    assertEquals(
        ParallelTableProcessor.MAX_IN_FLIGHT_CHUNKS,
        ParallelTableProcessor.computeMaxInFlightChunks(
            300, 384L * 1024 * 1024 * 1024, 2 * 1024 * 1024));
    // Multi-entity TMCF scales input chunk size down proportionally (e.g. 4 entities -> 512 KB).
    assertEquals(
        512 * 1024,
        ParallelTableProcessor.computeEffectiveChunkBytes(
            2 * 1024 * 1024, 4, 24L * 1024 * 1024 * 1024));
    // Tight 256 MB heap scales 2 MB chunk down to 512 KB.
    assertEquals(
        512 * 1024,
        ParallelTableProcessor.computeEffectiveChunkBytes(2 * 1024 * 1024, 1, 256L * 1024 * 1024));
    // Explicit tiny test chunk size is preserved verbatim.
    assertEquals(
        300, ParallelTableProcessor.computeEffectiveChunkBytes(300, 4, 256L * 1024 * 1024));
  }

  @Test
  public void spilledConsistencyCheck_matchesInMemoryAndCleansSpillDir() throws Exception {
    File tmcf = testFolder.newFile("spill.tmcf");
    Files.writeString(
        tmcf.toPath(),
        "Node: E:Spill->E0\n"
            + "typeOf: dcid:StatVarObservation\n"
            + "variableMeasured: dcid:Count_Person\n"
            + "observationAbout: C:Spill->Place\n"
            + "observationDate: C:Spill->Date\n"
            + "value: C:Spill->Val\n",
        StandardCharsets.UTF_8);

    // 45 distinct places + 40 inconsistent duplicates (> MAX_MESSAGES_PER_COUNTER = 30) to exercise
    // partitioned spill, top-30 exemplar ordering, remaining long counter increment, and exact
    // retroactive deductions on NumRowSuccesses/NumNodeSuccesses/NumPVSuccesses.
    File csv = testFolder.newFile("spill.csv");
    StringBuilder sb = new StringBuilder("Place,Date,Val\n");
    for (int i = 0; i < 45; i++) {
      sb.append("dcid:geoId/")
          .append(String.format("%05d", i))
          .append(",2020,")
          .append(100 + i)
          .append('\n');
    }
    for (int i = 0; i < 40; i++) {
      sb.append("dcid:geoId/")
          .append(String.format("%05d", i))
          .append(",2020,")
          .append(900 + i)
          .append('\n');
    }
    Files.writeString(csv.toPath(), sb.toString(), StandardCharsets.UTF_8);

    Path outMem = testFolder.newFolder("spill_inmem").toPath();
    Path outSpill = testFolder.newFolder("spill_disk").toPath();

    String prevThreshold = System.getProperty("dc.import.consistencySpillThreshold");
    String prevParts = System.getProperty("dc.import.consistencySpillPartitions");
    try {
      // Run 1: in-memory baseline (-n=1).
      System.clearProperty("dc.import.consistencySpillThreshold");
      System.clearProperty("dc.import.consistencySpillPartitions");
      Args aMem =
          buildArgs(
              new File[] {tmcf, csv}, outMem, 1, Args.ResolutionMode.LOCAL, true, false, false);
      assertEquals(Integer.valueOf(0), Processor.process(aMem, 128, 128, 64L * 1024 * 1024));

      // Run 2: forced disk spill (-n=4, threshold=5, 4 partitions).
      System.setProperty("dc.import.consistencySpillThreshold", "5");
      System.setProperty("dc.import.consistencySpillPartitions", "4");
      Args aSpill =
          buildArgs(
              new File[] {tmcf, csv}, outSpill, 4, Args.ResolutionMode.LOCAL, true, false, false);
      assertEquals(Integer.valueOf(0), Processor.process(aSpill, 128, 128, 64L * 1024 * 1024));
    } finally {
      if (prevThreshold == null) {
        System.clearProperty("dc.import.consistencySpillThreshold");
      } else {
        System.setProperty("dc.import.consistencySpillThreshold", prevThreshold);
      }
      if (prevParts == null) {
        System.clearProperty("dc.import.consistencySpillPartitions");
      } else {
        System.setProperty("dc.import.consistencySpillPartitions", prevParts);
      }
    }

    Debug.Log logMem = parseReport(outMem.resolve("report.json"));
    Debug.Log logSpill = parseReport(outSpill.resolve("report.json"));
    assertEquals(logMem.getLevelSummaryMap(), logSpill.getLevelSummaryMap());
    assertEquals(logMem.getEntriesList(), logSpill.getEntriesList());
    assertEquals(
        45L,
        logSpill
            .getLevelSummaryMap()
            .get("LEVEL_INFO")
            .getCountersMap()
            .get("NumRowSuccesses")
            .longValue());
    assertEquals(
        40L,
        logSpill
            .getLevelSummaryMap()
            .get("LEVEL_ERROR")
            .getCountersMap()
            .get("Sanity_InconsistentSvObsValues")
            .longValue());

    // Verify no leftover temp spill directory remains inside outputDir.
    try (var children = Files.list(outSpill)) {
      assertTrue(
          children.noneMatch(p -> p.getFileName().toString().startsWith(".dc_import_spill_")));
    }
  }
}
