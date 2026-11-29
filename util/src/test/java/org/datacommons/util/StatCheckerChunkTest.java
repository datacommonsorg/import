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

package org.datacommons.util;

import static org.junit.Assert.*;

import java.io.IOException;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.datacommons.proto.Debug;
import org.datacommons.proto.Mcf;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class StatCheckerChunkTest {
  @Rule public TemporaryFolder testFolder = new TemporaryFolder();

  @Test
  public void chunkedMatchesSequentialByteForByteAcrossChunkSizes() throws Exception {
    List<Mcf.McfGraph> rows = buildDiverseRows();

    // Sequential baseline using legacy extractStatsFromGraph + checkSvObsInGraph.
    Debug.Log.Builder seqLogBuilder = Debug.Log.newBuilder();
    LogWrapper seqLog = new LogWrapper(seqLogBuilder);
    StatChecker seqChecker = new StatChecker(seqLog, null);
    int seqRowSuccess = 0;
    for (Mcf.McfGraph row : rows) {
      seqChecker.extractStatsFromGraph(row);
      if (seqChecker.checkSvObsInGraph(row)) {
        seqRowSuccess++;
      }
    }
    seqChecker.check();
    String seqCsv = writeCsv(seqChecker.getSVSummaryMap());
    Debug.Log seqBuilt = seqLog.getLog();

    // Test multiple chunk sizes (1, 7, 31, and full-batch) AND parallel chunk construction!
    for (int chunkSize : new int[] {1, 7, 31, rows.size()}) {
      Debug.Log.Builder chunkLogBuilder = Debug.Log.newBuilder();
      LogWrapper chunkLog = new LogWrapper(chunkLogBuilder);
      StatChecker chunkChecker = new StatChecker(chunkLog, null);
      chunkChecker.setSpillDirectory(testFolder.getRoot().toPath());

      // Build chunks in parallel (simulating WP2 worker pool), then merge in strict input order!
      List<List<Integer>> slices = new ArrayList<>();
      for (int start = 0; start < rows.size(); start += chunkSize) {
        int end = Math.min(rows.size(), start + chunkSize);
        List<Integer> idxs = new ArrayList<>(end - start);
        for (int i = start; i < end; i++) {
          idxs.add(i);
        }
        slices.add(idxs);
      }

      ExecutorService pool = Executors.newFixedThreadPool(4);
      List<Future<ChunkStats>> futures = new ArrayList<>(slices.size());
      try {
        for (List<Integer> slice : slices) {
          Callable<ChunkStats> task =
              () -> {
                ChunkStats cs = chunkChecker.newChunkStats();
                for (int idx : slice) {
                  Mcf.McfGraph g = rows.get(idx);
                  cs.addRow(g, "diverse.csv", idx + 1L, true, g.getNodesCount(), countPvs(g));
                }
                return cs;
              };
          futures.add(pool.submit(task));
        }
        int chunkRowSuccess = 0;
        for (Future<ChunkStats> f : futures) {
          boolean[] passed = chunkChecker.mergeChunk(f.get(), chunkLog);
          for (boolean ok : passed) {
            if (ok) chunkRowSuccess++;
          }
        }
        StatChecker.ConsistencyAdjustments adj = chunkChecker.finalizeConsistencyCheck(chunkLog);
        chunkChecker.check();

        String chunkCsv = writeCsv(chunkChecker.getSVSummaryMap());
        Debug.Log chunkBuilt = chunkLog.getLog();

        assertEquals("chunkSize=" + chunkSize, seqRowSuccess, chunkRowSuccess - adj.failedRows);
        assertEquals("CSV mismatch for chunkSize=" + chunkSize, seqCsv, chunkCsv);
        assertEquals(
            "Level summary mismatch for chunkSize=" + chunkSize,
            seqBuilt.getLevelSummaryMap(),
            chunkBuilt.getLevelSummaryMap());
        assertEquals(
            "Entries mismatch for chunkSize=" + chunkSize,
            seqBuilt.getEntriesList(),
            chunkBuilt.getEntriesList());
        assertEquals(
            "StatsCheckSummary mismatch for chunkSize=" + chunkSize,
            seqBuilt.getStatsCheckSummaryList(),
            chunkBuilt.getStatsCheckSummaryList());
      } finally {
        pool.shutdownNow();
      }
    }
  }

  @Test
  public void concurrentUnfinalizedBucketDoesNotDropSelectedPlaceFromLaterChunk() throws Exception {
    // Regression test for concurrent chunk construction before bucket finalization:
    // Chunk 0 has 5 geoId places (A..E) which fill bucket geoId7.
    // Chunk 1 is built concurrently BEFORE Chunk 0 merges, and has F, G, H, I, J, A.
    // After merging Chunk 0 then Chunk 1, A's observation in Chunk 1 MUST be retained!
    Debug.Log.Builder logBuilder = Debug.Log.newBuilder();
    LogWrapper lw = new LogWrapper(logBuilder);
    StatChecker sc = new StatChecker(lw, null);

    ChunkStats c0 = sc.newChunkStats();
    ChunkStats c1 =
        sc.newChunkStats(); // Built before c0 merges -> bucket geoId7 not yet finalized!

    String[] chunk0Places = {"geoId/01", "geoId/02", "geoId/03", "geoId/04", "geoId/05"};
    for (int i = 0; i < chunk0Places.length; i++) {
      c0.addRow(
          buildObs(chunk0Places[i], "Count_Person", "2020", "100", "", "", "", "", "c.csv", i + 1),
          "c.csv",
          i + 1,
          true,
          1,
          5);
    }

    String[] chunk1Places = {
      "geoId/06", "geoId/07", "geoId/08", "geoId/09", "geoId/10", "geoId/01"
    };
    for (int i = 0; i < chunk1Places.length; i++) {
      c1.addRow(
          buildObs(chunk1Places[i], "Count_Person", "2021", "110", "", "", "", "", "c.csv", 10 + i),
          "c.csv",
          10 + i,
          true,
          1,
          5);
    }

    sc.mergeChunk(c0, lw);
    sc.mergeChunk(c1, lw);

    Map<String, PlaceSeriesSummary> placeMap = sc.getPlaceSeriesSummaryMap();
    assertEquals(Set.of(chunk0Places), placeMap.keySet());
    PlaceSeriesSummary geo01 = placeMap.get("geoId/01");
    assertNotNull(geo01);
    PlaceSeriesSummary.SeriesSummary series =
        geo01.getSvSeriesSummaryMap().get("Count_Person").values().iterator().next();
    assertEquals("2020 | 2021", series.getDatesString());
    assertEquals("100 | 110", series.getValueString());
  }

  @Test
  public void parallelCheckPreservesFirstTenPerCounterOrder() throws Exception {
    // Create > 64 series (triggering parallel check()) across 15 places x 6 SVs = 90 series,
    // each having a >500% fluctuation so the 10-entry cap on statsCheckSummary is exercised!
    List<Mcf.McfGraph> rows = new ArrayList<>();
    int line = 1;
    for (int p = 0; p < 15; p++) {
      String place = "typeless/p" + p; // typeless namespace cap is 25, so all 15 are sample places
      for (int s = 0; s < 6; s++) {
        String sv = "SV_" + s;
        rows.add(buildObs(place, sv, "2019", "10", "", "", "", "", "par.csv", line++));
        rows.add(
            buildObs(place, sv, "2020", "100", "", "", "", "", "par.csv", line++)); // +900% (>500%)
      }
    }

    Debug.Log.Builder logBuilder = Debug.Log.newBuilder();
    LogWrapper lw = new LogWrapper(logBuilder);
    StatChecker sc = new StatChecker(lw, null);
    ChunkStats cs = sc.newChunkStats();
    for (int i = 0; i < rows.size(); i++) {
      Mcf.McfGraph g = rows.get(i);
      cs.addRow(g, "par.csv", i + 1, true, 1, 5);
    }
    sc.mergeChunk(cs, lw);
    sc.check();

    Debug.Log log = lw.getLog();
    assertEquals(90L, TestUtil.getCounter(log, "StatsCheck_MaxPercentFluctuationGreaterThan500"));
    assertEquals(10, log.getStatsCheckSummaryCount());

    // Verify exact order matches HashMap iteration order of placeSeriesSummaryMap -> sv -> series.
    List<String> expectedOrder = new ArrayList<>();
    for (Map.Entry<String, PlaceSeriesSummary> pe : sc.getPlaceSeriesSummaryMap().entrySet()) {
      for (Map.Entry<String, Map<Long, PlaceSeriesSummary.SeriesSummary>> se :
          pe.getValue().getSvSeriesSummaryMap().entrySet()) {
        for (PlaceSeriesSummary.SeriesSummary ss : se.getValue().values()) {
          if (expectedOrder.size() < 10) {
            expectedOrder.add(
                ss.getValidationResult().getPlaceDcid()
                    + "|"
                    + ss.getValidationResult().getStatVarDcid());
          }
        }
      }
    }
    List<String> actualOrder = new ArrayList<>();
    for (Debug.StatValidationResult r : log.getStatsCheckSummaryList()) {
      actualOrder.add(r.getPlaceDcid() + "|" + r.getStatVarDcid());
    }
    assertEquals(expectedOrder, actualOrder);
  }

  private static List<Mcf.McfGraph> buildDiverseRows() {
    List<Mcf.McfGraph> rows = new ArrayList<>();
    int line = 1;
    // 1. Multiple places in geoId (2-digit and 5-digit -> different length buckets), nuts, and
    // typeless namespaces; multiple SVs including negative-only SV (tests Double.MIN_VALUE quirk)
    // and NaN-poisoned SV, plus multiple measurementMethods/units/scalingFactors/obsPeriods.
    for (int i = 0; i < 8; i++) {
      String place = String.format("geoId/%02d", i + 1);
      rows.add(
          buildObs(
              place,
              "Count_Person",
              "2018",
              String.valueOf(100 + i),
              "CensusA",
              "P1Y",
              "1",
              "Person",
              "d.csv",
              line++));
      rows.add(
          buildObs(
              place,
              "Count_Person",
              "2019",
              String.valueOf(105 + i),
              "CensusB",
              "P1Y",
              "100",
              "Person",
              "d.csv",
              line++));
      rows.add(
          buildObs(
              place,
              "Count_Person",
              "2020",
              String.valueOf(110 + i),
              "",
              "",
              "",
              "",
              "d.csv",
              line++));
      // Negative-only SV: maxValue stays Double.MIN_VALUE -> NaN
      rows.add(
          buildObs(
              place,
              "Temp_Anomaly",
              "2020",
              String.valueOf(-2.5 - i),
              "NOAA",
              "P1M",
              "",
              "Celsius",
              "d.csv",
              line++));
    }
    // 2. Duplicate date sawtooth + consistency conflict on geoId/01
    rows.add(
        buildObs(
            "geoId/01",
            "Count_Person",
            "2019",
            "999",
            "CensusB",
            "P1Y",
            "100",
            "Person",
            "d.csv",
            line++));
    // 3. Data hole on geoId/02 (2018, 2019, 2020, then 2025)
    rows.add(buildObs("geoId/02", "Count_Person", "2025", "120", "", "", "", "", "d.csv", line++));
    // 4. NaN value poisoning min/max on SV_NaN
    rows.add(
        buildObs("nuts/DE1", "SV_NaN", "2020", "42.0", "Eurostat", "", "", "", "d.csv", line++));
    rows.add(
        buildObs("nuts/DE1", "SV_NaN", "2021", "NaN", "Eurostat", "", "", "", "d.csv", line++));
    // 5. Type inconsistency + invalid date + >500% fluctuation on typeless/X
    rows.add(buildObs("typeless/X", "SV_Mixed", "2020", "10", "", "", "", "", "d.csv", line++));
    rows.add(buildTextObs("typeless/X", "SV_Mixed", "2021", "Suppressed", "d.csv", line++));
    rows.add(
        buildObs("typeless/Y", "SV_BadDate", "2020:99", "10", "", "", "", "", "d.csv", line++));
    rows.add(buildObs("typeless/Z", "SV_Spike", "2019", "10", "", "", "", "", "d.csv", line++));
    rows.add(buildObs("typeless/Z", "SV_Spike", "2020", "200", "", "", "", "", "d.csv", line++));
    return rows;
  }

  private static Mcf.McfGraph buildObs(
      String place,
      String sv,
      String date,
      String value,
      String mm,
      String period,
      String sf,
      String unit,
      String file,
      long line) {
    Mcf.McfGraph.PropertyValues.Builder node = Mcf.McfGraph.PropertyValues.newBuilder();
    node.putPvs(
        Vocabulary.TYPE_OF,
        McfUtil.newValues(Mcf.ValueType.RESOLVED_REF, Vocabulary.STAT_VAR_OBSERVATION_TYPE));
    node.putPvs(Vocabulary.OBSERVATION_ABOUT, McfUtil.newValues(Mcf.ValueType.RESOLVED_REF, place));
    node.putPvs(Vocabulary.VARIABLE_MEASURED, McfUtil.newValues(Mcf.ValueType.RESOLVED_REF, sv));
    node.putPvs(Vocabulary.OBSERVATION_DATE, McfUtil.newValues(Mcf.ValueType.TEXT, date));
    node.putPvs(Vocabulary.VALUE, McfUtil.newValues(Mcf.ValueType.NUMBER, value));
    if (!mm.isEmpty()) {
      node.putPvs(Vocabulary.MEASUREMENT_METHOD, McfUtil.newValues(Mcf.ValueType.RESOLVED_REF, mm));
    }
    if (!period.isEmpty()) {
      node.putPvs(Vocabulary.OBSERVATION_PERIOD, McfUtil.newValues(Mcf.ValueType.TEXT, period));
    }
    if (!sf.isEmpty()) {
      node.putPvs(Vocabulary.SCALING_FACTOR, McfUtil.newValues(Mcf.ValueType.NUMBER, sf));
    }
    if (!unit.isEmpty()) {
      node.putPvs(Vocabulary.UNIT, McfUtil.newValues(Mcf.ValueType.RESOLVED_REF, unit));
    }
    node.addLocationsBuilder().setFile(file).setLineNumber(line);
    return Mcf.McfGraph.newBuilder()
        .setType(Mcf.McfType.INSTANCE_MCF)
        .putNodes("n_" + line, node.build())
        .build();
  }

  private static Mcf.McfGraph buildTextObs(
      String place, String sv, String date, String value, String file, long line) {
    Mcf.McfGraph.PropertyValues.Builder node = Mcf.McfGraph.PropertyValues.newBuilder();
    node.putPvs(
        Vocabulary.TYPE_OF,
        McfUtil.newValues(Mcf.ValueType.RESOLVED_REF, Vocabulary.STAT_VAR_OBSERVATION_TYPE));
    node.putPvs(Vocabulary.OBSERVATION_ABOUT, McfUtil.newValues(Mcf.ValueType.RESOLVED_REF, place));
    node.putPvs(Vocabulary.VARIABLE_MEASURED, McfUtil.newValues(Mcf.ValueType.RESOLVED_REF, sv));
    node.putPvs(Vocabulary.OBSERVATION_DATE, McfUtil.newValues(Mcf.ValueType.TEXT, date));
    node.putPvs(Vocabulary.VALUE, McfUtil.newValues(Mcf.ValueType.TEXT, value));
    node.addLocationsBuilder().setFile(file).setLineNumber(line);
    return Mcf.McfGraph.newBuilder()
        .setType(Mcf.McfType.INSTANCE_MCF)
        .putNodes("n_" + line, node.build())
        .build();
  }

  private static int countPvs(Mcf.McfGraph g) {
    int pvs = 0;
    for (Mcf.McfGraph.PropertyValues n : g.getNodesMap().values()) {
      pvs += n.getPvsCount();
    }
    return pvs;
  }

  private static String writeCsv(Map<String, SummaryReportGenerator.StatVarSummary> map)
      throws IOException {
    StringWriter sw = new StringWriter();
    CSVReportWriter.writeRecords(map, sw);
    return sw.toString();
  }
}
