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

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import org.datacommons.proto.Debug;
import org.datacommons.proto.Mcf;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class SummaryReportGeneratorTest {
  @Rule public TemporaryFolder testFolder = new TemporaryFolder();

  @After
  public void resetTestMode() {
    SummaryReportGenerator.TEST_mode = false;
    PlaceSeriesSummary.TEST_mode = false;
  }

  @Test
  public void handlesNullAndEmptySummaryMapsWithoutNpe() throws Exception {
    Debug.Log log =
        Debug.Log.newBuilder()
            .setCommandArgs(Debug.CommandArgs.newBuilder().setStatChecks(false))
            .build();

    // Test both null maps (simulating --stat-checks=false with --summary-report=true) and empty
    // maps, in both normal and TEST_mode.
    for (boolean testMode : new boolean[] {false, true}) {
      SummaryReportGenerator.TEST_mode = testMode;
      Path nullDir = testFolder.newFolder("null_" + testMode).toPath();
      SummaryReportGenerator.generateReportSummary(nullDir, log, null, null, null);
      String html =
          Files.readString(
              nullDir.resolve(SummaryReportGenerator.SUMMARY_REPORT_HTML), StandardCharsets.UTF_8);
      String csv =
          Files.readString(
              nullDir.resolve(SummaryReportGenerator.SUMMARY_REPORT_CSV), StandardCharsets.UTF_8);
      assertTrue(html.contains("<h1>Summary Report</h1>"));
      assertTrue(html.contains("</html>"));
      assertTrue(csv.startsWith("StatVar,NumPlaces,NumObservations"));

      Path emptyDir = testFolder.newFolder("empty_" + testMode).toPath();
      SummaryReportGenerator.generateReportSummary(
          emptyDir, log, Collections.emptyMap(), Collections.emptyMap(), null);
      assertTrue(Files.exists(emptyDir.resolve(SummaryReportGenerator.SUMMARY_REPORT_HTML)));
      assertTrue(Files.exists(emptyDir.resolve(SummaryReportGenerator.SUMMARY_REPORT_CSV)));
    }
  }

  @Test
  public void parallelSvgRenderingMatchesSingleThreadedExactlyInTestMode() throws Exception {
    Debug.Log.Builder logBuilder =
        Debug.Log.newBuilder().setCommandArgs(Debug.CommandArgs.newBuilder().setStatChecks(true));
    LogWrapper lw = new LogWrapper(logBuilder);
    StatChecker sc = new StatChecker(lw, null);

    // Generate 4 places x 20 SVs = 80 series (80 JFreeChart SVGs).
    ChunkStats cs = sc.newChunkStats();
    int line = 1;
    for (int p = 0; p < 4; p++) {
      String place = "geoId/0" + (p + 1);
      for (int s = 0; s < 20; s++) {
        String sv = String.format("Count_TestVar_%02d", s);
        for (int y = 2015; y <= 2020; y++) {
          Mcf.McfGraph.PropertyValues.Builder node = Mcf.McfGraph.PropertyValues.newBuilder();
          node.putPvs(
              Vocabulary.TYPE_OF,
              McfUtil.newValues(Mcf.ValueType.RESOLVED_REF, Vocabulary.STAT_VAR_OBSERVATION_TYPE));
          node.putPvs(
              Vocabulary.OBSERVATION_ABOUT, McfUtil.newValues(Mcf.ValueType.RESOLVED_REF, place));
          node.putPvs(
              Vocabulary.VARIABLE_MEASURED, McfUtil.newValues(Mcf.ValueType.RESOLVED_REF, sv));
          node.putPvs(
              Vocabulary.OBSERVATION_DATE,
              McfUtil.newValues(Mcf.ValueType.TEXT, String.valueOf(y)));
          node.putPvs(
              Vocabulary.VALUE,
              McfUtil.newValues(Mcf.ValueType.NUMBER, String.valueOf((p + 1) * 100 + s * 10 + y)));
          node.addLocationsBuilder().setFile("chart.csv").setLineNumber(line);
          Mcf.McfGraph g =
              Mcf.McfGraph.newBuilder()
                  .setType(Mcf.McfType.INSTANCE_MCF)
                  .putNodes("n_" + line, node.build())
                  .build();
          cs.addRow(g, "chart.csv", line++, true, 1, 5);
        }
      }
    }
    sc.mergeChunk(cs, lw);
    sc.check();

    SummaryReportGenerator.TEST_mode = true;
    String prevThreads = System.getProperty(SummaryReportGenerator.CHART_RENDER_THREADS_PROP);
    try {
      Path singleDir = testFolder.newFolder("svg_single").toPath();
      System.setProperty(SummaryReportGenerator.CHART_RENDER_THREADS_PROP, "1");
      long t1Start = System.nanoTime();
      SummaryReportGenerator.generateReportSummary(
          singleDir, lw.getLog(), sc.getSVSummaryMap(), sc.getPlaceSeriesSummaryMap(), null);
      double singleMs = (System.nanoTime() - t1Start) / 1e6;

      Path parallelDir = testFolder.newFolder("svg_parallel").toPath();
      System.setProperty(SummaryReportGenerator.CHART_RENDER_THREADS_PROP, "8");
      long t8Start = System.nanoTime();
      SummaryReportGenerator.generateReportSummary(
          parallelDir, lw.getLog(), sc.getSVSummaryMap(), sc.getPlaceSeriesSummaryMap(), null);
      double parallelMs = (System.nanoTime() - t8Start) / 1e6;

      String singleHtml =
          Files.readString(
              singleDir.resolve(SummaryReportGenerator.SUMMARY_REPORT_HTML),
              StandardCharsets.UTF_8);
      String parallelHtml =
          Files.readString(
              parallelDir.resolve(SummaryReportGenerator.SUMMARY_REPORT_HTML),
              StandardCharsets.UTF_8);
      String singleCsv =
          Files.readString(
              singleDir.resolve(SummaryReportGenerator.SUMMARY_REPORT_CSV), StandardCharsets.UTF_8);
      String parallelCsv =
          Files.readString(
              parallelDir.resolve(SummaryReportGenerator.SUMMARY_REPORT_CSV),
              StandardCharsets.UTF_8);

      assertTrue("HTML should contain rendered SVGs", parallelHtml.contains("<svg "));
      assertEquals(singleHtml, parallelHtml);
      assertEquals(singleCsv, parallelCsv);
      System.err.printf(
          "[SummaryReportGenerator 80 SVGs] 1-thread=%.1f ms, 8-threads=%.1f ms%n",
          singleMs, parallelMs);

      // Verify bounded lookahead window stays <= min(MAX_CHART_LOOKAHEAD, 4 * threads) even when
      // total series (80) exceeds window size (e.g. 4 threads -> window 16).
      System.setProperty(SummaryReportGenerator.CHART_RENDER_THREADS_PROP, "4");
      try (SummaryReportGenerator.ChartLookup lookup =
          SummaryReportGenerator.createStreamingChartLookup(sc.getPlaceSeriesSummaryMap())) {
        assertEquals(16, lookup.getWindowSize());
        assertEquals(16, lookup.getInFlightCount());
        int fetched = 0;
        for (PlaceSeriesSummary ps : sc.getPlaceSeriesSummaryMap().values()) {
          for (var seriesMap : ps.getSvSeriesSummaryMap().values()) {
            for (PlaceSeriesSummary.SeriesSummary s : seriesMap.values()) {
              String svg = lookup.getChart(s);
              assertTrue(svg.contains("<svg "));
              assertTrue(lookup.getInFlightCount() <= lookup.getWindowSize());
              fetched++;
              if (fetched == 25) {
                break;
              }
            }
            if (fetched == 25) break;
          }
          if (fetched == 25) break;
        }
        assertEquals(25, fetched);
      }
    } finally {
      if (prevThreads == null) {
        System.clearProperty(SummaryReportGenerator.CHART_RENDER_THREADS_PROP);
      } else {
        System.setProperty(SummaryReportGenerator.CHART_RENDER_THREADS_PROP, prevThreads);
      }
    }
  }
}
