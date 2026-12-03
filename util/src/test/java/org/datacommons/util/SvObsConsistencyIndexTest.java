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

import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.datacommons.proto.Debug;
import org.datacommons.proto.Mcf;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class SvObsConsistencyIndexTest {
  @Rule public TemporaryFolder testFolder = new TemporaryFolder();

  @Test
  public void fingerprintMatchesLegacyGuavaHasherLayout() {
    SvObsConsistencyIndex.FingerprintBuffer fastBuf = new SvObsConsistencyIndex.FingerprintBuffer();
    String[][] testCases = {
      {"geoId/06", "Count_Person", "", "", "", "", "2020"},
      {"", "", "", "", "", "", ""},
      {"country/FRA", "Count_Person", "Census", "P1Y", "100", "USD", "2020-01-01"},
      // Non-ASCII UTF-8 (2-byte, 3-byte, and 4-byte surrogate pair where charLen != byteLen)
      {"place/Café", "SV_中文", "m😀ethod", "P1M", "1", "€", "2021-05"},
      // Long strings exceeding initial 256-byte scratch buffer
      {"p/".concat("a".repeat(500)), "sv/".concat("é".repeat(300)), "", "", "", "", "2022"},
    };

    for (String[] tc : testCases) {
      Hasher legacy = Hashing.farmHashFingerprint64().newHasher();
      for (String val : tc) {
        legacy.putString(val, StandardCharsets.UTF_8).putInt(val.length());
      }
      long expected = legacy.hash().asLong();
      long actual = fastBuf.compute(tc[0], tc[1], tc[2], tc[3], tc[4], tc[5], tc[6]);
      assertEquals(expected, actual);
    }
  }

  @Test
  public void floatEqualsEdgeCasesInMemoryAndSpill() throws IOException {
    for (int threshold : new int[] {10_000, 0}) {
      Debug.Log.Builder logBuilder = Debug.Log.newBuilder();
      LogWrapper log = new LogWrapper(logBuilder);
      StringDictionary placeDict = new StringDictionary();
      StringDictionary svDict = new StringDictionary();
      StringDictionary dateDict = new StringDictionary();
      StringDictionary fileDict = new StringDictionary();

      SvObsConsistencyIndex index =
          new SvObsConsistencyIndex(placeDict, svDict, dateDict, fileDict, threshold, 16);
      index.setSpillDirectory(testFolder.getRoot().toPath());

      int p = placeDict.getOrAdd("geoId/06");
      int sv = svDict.getOrAdd("Count_Person");
      int d = dateDict.getOrAdd("2020");
      int f = fileDict.getOrAdd("edge.csv");

      // NaN vs NaN -> Float.equals is TRUE (consistent)
      index.checkOrSpill(
          100L,
          SvObsConsistencyIndex.floatToCanonicalBits(Float.NaN),
          0,
          p,
          sv,
          d,
          f,
          1,
          1,
          5,
          true,
          log);
      index.checkOrSpill(
          100L,
          SvObsConsistencyIndex.floatToCanonicalBits(Float.intBitsToFloat(0x7fc00001)),
          1,
          p,
          sv,
          d,
          f,
          2,
          1,
          5,
          true,
          log);
      // NaN vs 1.0f -> inconsistent
      index.checkOrSpill(
          100L,
          SvObsConsistencyIndex.floatToCanonicalBits(1.0f),
          2,
          p,
          sv,
          d,
          f,
          3,
          1,
          5,
          true,
          log);

      // +0.0f vs -0.0f -> Float.equals is FALSE (inconsistent!)
      index.checkOrSpill(
          200L,
          SvObsConsistencyIndex.floatToCanonicalBits(0.0f),
          3,
          p,
          sv,
          d,
          f,
          4,
          1,
          5,
          true,
          log);
      index.checkOrSpill(
          200L,
          SvObsConsistencyIndex.floatToCanonicalBits(-0.0f),
          4,
          p,
          sv,
          d,
          f,
          5,
          1,
          5,
          true,
          log);

      // -0.0f vs -0.0f -> consistent
      index.checkOrSpill(
          300L,
          SvObsConsistencyIndex.floatToCanonicalBits(-0.0f),
          5,
          p,
          sv,
          d,
          f,
          6,
          1,
          5,
          true,
          log);
      index.checkOrSpill(
          300L,
          SvObsConsistencyIndex.floatToCanonicalBits(-0.0f),
          6,
          p,
          sv,
          d,
          f,
          7,
          1,
          5,
          true,
          log);

      // +Infinity vs -Infinity -> inconsistent
      index.checkOrSpill(
          400L,
          SvObsConsistencyIndex.floatToCanonicalBits(Float.POSITIVE_INFINITY),
          7,
          p,
          sv,
          d,
          f,
          8,
          1,
          5,
          true,
          log);
      index.checkOrSpill(
          400L,
          SvObsConsistencyIndex.floatToCanonicalBits(Float.NEGATIVE_INFINITY),
          8,
          p,
          sv,
          d,
          f,
          9,
          1,
          5,
          true,
          log);

      index.finalizeConsistencyCheck(log);
      Debug.Log built = log.getLog();
      assertEquals(
          "threshold=" + threshold,
          3L,
          TestUtil.getCounter(built, SvObsConsistencyIndex.COUNTER_KEY));
      assertEquals(3, built.getEntriesCount());
      assertTrue(built.getEntries(0).getUserMessage().contains("value1: NaN, value2: 1.0"));
      assertTrue(built.getEntries(1).getUserMessage().contains("value1: 0.0, value2: -0.0"));
      assertTrue(
          built.getEntries(2).getUserMessage().contains("value1: Infinity, value2: -Infinity"));
      if (index.getSpillDir() != null) {
        assertFalse(Files.exists(index.getSpillDir()));
      }
    }
  }

  @Test
  public void booleanNumberValueDoesNotThrowNpe() throws IOException {
    Debug.Log.Builder log = Debug.Log.newBuilder();
    LogWrapper lw = new LogWrapper(log);
    StatChecker sc = new StatChecker(lw, null);
    String mcf =
        "Node: BoolObs1\n"
            + "typeOf: dcs:StatVarObservation\n"
            + "variableMeasured: dcid:IsActive\n"
            + "value: true\n"
            + "observationAbout: dcid:geoId/06\n"
            + "observationDate: \"2020\"\n"
            + "\n"
            + "Node: BoolObs2\n"
            + "typeOf: dcs:StatVarObservation\n"
            + "variableMeasured: dcid:IsActive\n"
            + "value: false\n"
            + "observationAbout: dcid:geoId/06\n"
            + "observationDate: \"2020\"\n";
    Mcf.McfGraph graph = McfParser.parseInstanceMcfString(mcf, false, lw);

    assertTrue(sc.checkSvObsInGraph(graph));
    ChunkStats cs = sc.newChunkStats();
    cs.addRow(graph, "bool.csv", 1, true, 2, 10);
    boolean[] res = sc.mergeChunk(cs, lw);
    assertEquals(1, res.length);
    assertTrue(res[0]);
    StatChecker.ConsistencyAdjustments adj = sc.finalizeConsistencyCheck(lw);
    assertEquals(0, adj.inconsistentObsCount);
  }

  @Test
  public void inMemoryAndForcedSpillProduceIdenticalResultsAndAdjustments() throws IOException {
    // Compare pure in-memory (threshold=100_000) vs forced mid-run spill (threshold=100) vs
    // immediate spill (threshold=0).
    RunResult inMem = runComplexWorkload(100_000, 16);
    RunResult midSpill = runComplexWorkload(100, 16);
    RunResult fullSpill = runComplexWorkload(0, 16);

    assertFalse(inMem.spilled);
    assertTrue(midSpill.spilled);
    assertTrue(fullSpill.spilled);
    assertNotNull(midSpill.spillDir);
    assertNotNull(fullSpill.spillDir);
    assertTrue(midSpill.spillDir.startsWith(testFolder.getRoot().toPath()));
    assertFalse("Spill dir must be deleted after finalize", Files.exists(midSpill.spillDir));
    assertFalse("Spill dir must be deleted after finalize", Files.exists(fullSpill.spillDir));

    for (RunResult spill : List.of(midSpill, fullSpill)) {
      assertEquals(inMem.inconsistentCounter, spill.inconsistentCounter);
      assertEquals(inMem.netSuccessRows, spill.netSuccessRows);
      assertEquals(inMem.netSuccessNodes, spill.netSuccessNodes);
      assertEquals(inMem.netSuccessPvs, spill.netSuccessPvs);
      assertEquals(30, inMem.entries.size());
      assertEquals(inMem.entries, spill.entries);
    }
  }

  @Test
  public void parallelSpillFinalizationMatchesSequentialAndInMemoryExactly() throws IOException {
    String prev = System.getProperty(SvObsConsistencyIndex.SPILL_FINALIZE_THREADS_PROP);
    try {
      RunResult inMem = runComplexWorkload(100_000, 16);

      System.setProperty(SvObsConsistencyIndex.SPILL_FINALIZE_THREADS_PROP, "1");
      RunResult seqSpill = runComplexWorkload(100, 16);

      System.setProperty(SvObsConsistencyIndex.SPILL_FINALIZE_THREADS_PROP, "4");
      RunResult parMidSpill = runComplexWorkload(100, 16);
      RunResult parFullSpill = runComplexWorkload(0, 16);

      for (RunResult r : List.of(seqSpill, parMidSpill, parFullSpill)) {
        assertTrue(r.spilled);
        assertFalse("Spill dir must be deleted after finalize", Files.exists(r.spillDir));
        assertEquals(inMem.inconsistentCounter, r.inconsistentCounter);
        assertEquals(inMem.netSuccessRows, r.netSuccessRows);
        assertEquals(inMem.netSuccessNodes, r.netSuccessNodes);
        assertEquals(inMem.netSuccessPvs, r.netSuccessPvs);
        assertEquals(30, r.entries.size());
        assertEquals(inMem.entries, r.entries);
      }
    } finally {
      if (prev == null) {
        System.clearProperty(SvObsConsistencyIndex.SPILL_FINALIZE_THREADS_PROP);
      } else {
        System.setProperty(SvObsConsistencyIndex.SPILL_FINALIZE_THREADS_PROP, prev);
      }
    }
  }

  @Test
  public void resolveFinalizeThreads_respectsHeapAndPropertyCaps() {
    String prev = System.getProperty(SvObsConsistencyIndex.SPILL_FINALIZE_THREADS_PROP);
    try {
      System.clearProperty(SvObsConsistencyIndex.SPILL_FINALIZE_THREADS_PROP);
      // Sub-1GB heaps force 1 thread to stay ultra-compact.
      assertEquals(
          1, SvObsConsistencyIndex.resolveFinalizeThreads(16, 512L * 1024 * 1024, 128, 100_000));
      // 4 GB heap caps default at 4 threads even when configuredMaxThreads=16.
      assertEquals(
          4,
          SvObsConsistencyIndex.resolveFinalizeThreads(
              16, 4L * 1024 * 1024 * 1024, 128, 2_000_000));
      // Respects explicit -n=1.
      assertEquals(
          1,
          SvObsConsistencyIndex.resolveFinalizeThreads(1, 16L * 1024 * 1024 * 1024, 128, 100_000));
      // Explicit system property overrides auto cap (still bounded by nonEmptyPartitions).
      System.setProperty(SvObsConsistencyIndex.SPILL_FINALIZE_THREADS_PROP, "6");
      assertEquals(
          6, SvObsConsistencyIndex.resolveFinalizeThreads(1, 512L * 1024 * 1024, 128, 100_000));
      assertEquals(
          3, SvObsConsistencyIndex.resolveFinalizeThreads(1, 512L * 1024 * 1024, 3, 100_000));
    } finally {
      if (prev == null) {
        System.clearProperty(SvObsConsistencyIndex.SPILL_FINALIZE_THREADS_PROP);
      } else {
        System.setProperty(SvObsConsistencyIndex.SPILL_FINALIZE_THREADS_PROP, prev);
      }
    }
  }

  @Test
  public void systemPropertySpillThresholdIsHonored() throws IOException {
    String prev = System.getProperty(SvObsConsistencyIndex.SPILL_THRESHOLD_PROP);
    try {
      System.setProperty(SvObsConsistencyIndex.SPILL_THRESHOLD_PROP, "10");
      Debug.Log.Builder log = Debug.Log.newBuilder();
      LogWrapper lw = new LogWrapper(log);
      StatChecker sc = new StatChecker(lw, null);
      sc.setSpillDirectory(testFolder.getRoot().toPath());

      ChunkStats cs = sc.newChunkStats();
      for (int i = 0; i < 25; i++) {
        Mcf.McfGraph g = buildSingleObsGraph("geoId/0" + i, "SV1", "2020", "10.0", "f.csv", i + 1);
        cs.addRow(g, "f.csv", i + 1, true, 1, 5);
      }
      sc.mergeChunk(cs, lw);
      assertTrue(sc.hasConsistencySpilled());
      Path dir = sc.getConsistencyIndex().getSpillDir();
      assertNotNull(dir);
      assertTrue(Files.exists(dir));

      sc.finalizeConsistencyCheck(lw);
      assertFalse(Files.exists(dir));
    } finally {
      if (prev == null) {
        System.clearProperty(SvObsConsistencyIndex.SPILL_THRESHOLD_PROP);
      } else {
        System.setProperty(SvObsConsistencyIndex.SPILL_THRESHOLD_PROP, prev);
      }
    }
  }

  @Test
  public void fiveMillionObservationsSpillStressTest() throws IOException {
    final int totalObs = 5_000_000;
    final int distinctKeys = 4_000_000;
    final int expectedConflicts = 500;
    final int spillThreshold = 200_000;

    Debug.Log.Builder logBuilder = Debug.Log.newBuilder();
    LogWrapper log = new LogWrapper(logBuilder);
    StringDictionary placeDict = new StringDictionary(4096);
    StringDictionary svDict = new StringDictionary(64);
    StringDictionary dateDict = new StringDictionary(64);
    StringDictionary fileDict = new StringDictionary(4);

    // Pre-register a small dictionary simulating 1,000 places x 10 SVs x 40 dates.
    for (int i = 0; i < 1000; i++) {
      placeDict.getOrAdd("geoId/" + String.format("%05d", i));
    }
    for (int i = 0; i < 10; i++) {
      svDict.getOrAdd("Count_Var_" + i);
    }
    for (int i = 0; i < 40; i++) {
      dateDict.getOrAdd(String.valueOf(1980 + i));
    }
    int fileId = fileDict.getOrAdd("stress_5m.csv");

    SvObsConsistencyIndex index =
        new SvObsConsistencyIndex(placeDict, svDict, dateDict, fileDict, spillThreshold, 128);
    Path spillParent = testFolder.newFolder("stress_spill").toPath();
    index.setSpillDirectory(spillParent);

    Runtime rt = Runtime.getRuntime();
    System.gc();
    long heapBefore = rt.totalMemory() - rt.freeMemory();
    long t0 = System.nanoTime();

    // Feed 5,000,000 observations (2 SVObs per row = 2,500,000 rows).
    // Keys 0..3,999,999 are distinct (value = 100.0f).
    // Keys 4,000,000..4,999,999 repeat keys 0..999,999; the first 500 odd-index repeats conflict
    // with distinct rows (value = 200.0f).
    int injectedConflicts = 0;
    int inlineFailedRows = 0;
    for (int i = 0; i < totalObs; i++) {
      long rowSeq = i / 2;
      long key =
          (i < distinctKeys)
              ? (i + 1L) * 0x9E3779B97F4A7C15L
              : ((i - distinctKeys) + 1L) * 0x9E3779B97F4A7C15L;
      float val = 100.0f;
      if (i >= distinctKeys && injectedConflicts < expectedConflicts && (i % 2 == 0)) {
        val = 200.0f;
        injectedConflicts++;
      }
      boolean ok =
          index.checkOrSpill(
              key,
              SvObsConsistencyIndex.floatToCanonicalBits(val),
              rowSeq,
              i % 1000,
              i % 10,
              i % 40,
              fileId,
              rowSeq + 1,
              2,
              12,
              true,
              log);
      if (!ok) {
        inlineFailedRows++;
      }
    }
    long tIngest = System.nanoTime();
    assertTrue(index.hasSpilled());
    Path spillDir = index.getSpillDir();
    assertNotNull(spillDir);
    assertTrue(Files.exists(spillDir));

    StatChecker.ConsistencyAdjustments adj = index.finalizeConsistencyCheck(log);
    long tEnd = System.nanoTime();
    long heapAfter = rt.totalMemory() - rt.freeMemory();

    assertFalse("Spill directory must be cleaned up", Files.exists(spillDir));
    assertEquals(expectedConflicts, injectedConflicts);
    assertEquals(
        expectedConflicts, TestUtil.getCounter(log.getLog(), SvObsConsistencyIndex.COUNTER_KEY));
    assertEquals(30, log.getLog().getEntriesCount());
    assertEquals(expectedConflicts, inlineFailedRows + adj.failedRows);
    assertEquals(adj.failedRows * 2L, adj.failedNodes);
    assertEquals(adj.failedRows * 12L, adj.failedPvs);

    // Verify top-30 exemplars are strictly in ascending lineNumber order.
    long prevLine = -1;
    for (Debug.Log.Entry entry : log.getLog().getEntriesList()) {
      long line = entry.getLocation().getLineNumber();
      assertTrue("Exemplars must be in exact input order", line > prevLine);
      prevLine = line;
    }

    double ingestMs = (tIngest - t0) / 1e6;
    double finalizeMs = (tEnd - tIngest) / 1e6;
    double totalMs = (tEnd - t0) / 1e6;
    double heapDeltaMb = (heapAfter - heapBefore) / (1024.0 * 1024.0);
    System.err.printf(
        "[SvObsConsistencyIndex 5M stress] ingest=%.1f ms, finalize=%.1f ms, total=%.1f ms (%.2f M obs/s), heapDelta=%.1f MB%n",
        ingestMs, finalizeMs, totalMs, (totalObs / (totalMs / 1000.0)) / 1e6, heapDeltaMb);
  }

  private static final class RunResult {
    final long inconsistentCounter;
    final List<Debug.Log.Entry> entries;
    final long netSuccessRows;
    final long netSuccessNodes;
    final long netSuccessPvs;
    final boolean spilled;
    final Path spillDir;

    RunResult(
        long inconsistentCounter,
        List<Debug.Log.Entry> entries,
        long netSuccessRows,
        long netSuccessNodes,
        long netSuccessPvs,
        boolean spilled,
        Path spillDir) {
      this.inconsistentCounter = inconsistentCounter;
      this.entries = entries;
      this.netSuccessRows = netSuccessRows;
      this.netSuccessNodes = netSuccessNodes;
      this.netSuccessPvs = netSuccessPvs;
      this.spilled = spilled;
      this.spillDir = spillDir;
    }
  }

  private RunResult runComplexWorkload(int spillThreshold, int numPartitions) throws IOException {
    Debug.Log.Builder logBuilder = Debug.Log.newBuilder();
    LogWrapper lw = new LogWrapper(logBuilder);
    StatChecker sc = new StatChecker(lw, null, null, null, false, spillThreshold, numPartitions);
    sc.setSpillDirectory(testFolder.getRoot().toPath());

    long successRows = 0;
    long successNodes = 0;
    long successPvs = 0;

    // Chunk 1: 150 distinct baseline rows (crosses threshold=100 mid-chunk!), plus 12 Tier-1
    // conflicts BEFORE row 100, and 1 multi-SVObs row right across the boundary.
    ChunkStats c1 = sc.newChunkStats();
    int[] c1Nodes = new int[300];
    int[] c1Pvs = new int[300];
    boolean[] c1Mcf = new boolean[300];
    int rowIdx = 0;

    // 80 initial baseline rows (1 SVObs each, 5 PVs).
    for (int i = 0; i < 80; i++) {
      Mcf.McfGraph g = buildSingleObsGraph("geoId/" + i, "SV_A", "2020", "10.0", "f1.csv", i + 1);
      c1.addRow(g, "f1.csv", i + 1, true, 1, 5);
      c1Nodes[rowIdx] = 1;
      c1Pvs[rowIdx] = 5;
      c1Mcf[rowIdx] = true;
      rowIdx++;
    }
    // 12 conflicts before threshold=100 (all logged in Tier 1 for midSpill).
    for (int i = 0; i < 12; i++) {
      Mcf.McfGraph g = buildSingleObsGraph("geoId/" + i, "SV_A", "2020", "99.0", "f1.csv", 100 + i);
      boolean mcfPass = (i % 3 != 0); // some failed McfChecker
      c1.addRow(g, "f1.csv", 100 + i, mcfPass, 1, 5);
      c1Nodes[rowIdx] = 1;
      c1Pvs[rowIdx] = 5;
      c1Mcf[rowIdx] = mcfPass;
      rowIdx++;
    }
    // 19 more distinct baselines -> reaches 99 distinct.
    for (int i = 80; i < 99; i++) {
      Mcf.McfGraph g = buildSingleObsGraph("geoId/" + i, "SV_A", "2020", "10.0", "f1.csv", 200 + i);
      c1.addRow(g, "f1.csv", 200 + i, true, 1, 5);
      c1Nodes[rowIdx] = 1;
      c1Pvs[rowIdx] = 5;
      c1Mcf[rowIdx] = true;
      rowIdx++;
    }
    // Boundary multi-SVObs row: obs 1 conflicts in Tier 1 (key geoId/0), obs 2 is distinct #100,
    // obs 3 triggers spill (#101), obs 4 conflicts in Tier 2 (key geoId/1)!
    // Must decrement NumRowSuccesses ONLY ONCE (already failed in Tier 1 for midSpill!).
    Mcf.McfGraph boundaryGraph =
        buildMultiObsGraph(
            new String[][] {
              {"n1", "geoId/0", "SV_A", "2020", "77.0"},
              {"n2", "geoId/99", "SV_A", "2020", "10.0"},
              {"n3", "geoId/100", "SV_A", "2020", "10.0"},
              {"n4", "geoId/1", "SV_A", "2020", "88.0"}
            },
            "f1.csv",
            300);
    c1.addRow(boundaryGraph, "f1.csv", 300, true, 4, 20);
    c1Nodes[rowIdx] = 4;
    c1Pvs[rowIdx] = 20;
    c1Mcf[rowIdx] = true;
    rowIdx++;

    // More distinct baselines (geoId/101..160) after spill.
    for (int i = 101; i < 160; i++) {
      Mcf.McfGraph g = buildSingleObsGraph("geoId/" + i, "SV_A", "2020", "10.0", "f1.csv", 400 + i);
      c1.addRow(g, "f1.csv", 400 + i, true, 1, 5);
      c1Nodes[rowIdx] = 1;
      c1Pvs[rowIdx] = 5;
      c1Mcf[rowIdx] = true;
      rowIdx++;
    }

    boolean[] r1 = sc.mergeChunk(c1, lw);
    for (int i = 0; i < rowIdx; i++) {
      if (c1Mcf[i] && r1[i]) {
        successRows++;
        successNodes += c1Nodes[i];
        successPvs += c1Pvs[i];
      }
    }

    // Chunk 2: post-spill conflicts (including 2-SVObs rows where BOTH SVObs conflict in different
    // partitions, rows where mcfChecksPassed=false, exact duplicates that pass, and an extended
    // record with lineNumber > Integer.MAX_VALUE and large node/pv counts!).
    ChunkStats c2 = sc.newChunkStats();
    int[] c2Nodes = new int[200];
    int[] c2Pvs = new int[200];
    boolean[] c2Mcf = new boolean[200];
    int r2Idx = 0;

    // 25 multi-SVObs rows where BOTH SVObs conflict (50 conflicting obs, 25 rows).
    for (int i = 0; i < 25; i++) {
      Mcf.McfGraph mg =
          buildMultiObsGraph(
              new String[][] {
                {"a", "geoId/" + (20 + i), "SV_A", "2020", "555.0"},
                {"b", "geoId/" + (110 + i), "SV_A", "2020", "666.0"}
              },
              "f2.csv",
              1000L + i);
      boolean mcfPass = (i % 5 != 0);
      c2.addRow(mg, "f2.csv", 1000L + i, mcfPass, 2, 10);
      c2Nodes[r2Idx] = 2;
      c2Pvs[r2Idx] = 10;
      c2Mcf[r2Idx] = mcfPass;
      r2Idx++;
    }
    // 10 matching duplicates (must NOT fail).
    for (int i = 0; i < 10; i++) {
      Mcf.McfGraph g =
          buildSingleObsGraph("geoId/" + (101 + i), "SV_A", "2020", "10.0", "f2.csv", 2000 + i);
      c2.addRow(g, "f2.csv", 2000 + i, true, 1, 5);
      c2Nodes[r2Idx] = 1;
      c2Pvs[r2Idx] = 5;
      c2Mcf[r2Idx] = true;
      r2Idx++;
    }
    // Extended record test: lineNumber > Integer.MAX_VALUE and large node/pv counts.
    long hugeLine = (long) Integer.MAX_VALUE + 12345L;
    Mcf.McfGraph extGraph =
        buildSingleObsGraph("geoId/150", "SV_A", "2020", "999.0", "f2.csv", hugeLine);
    c2.addRow(extGraph, "f2.csv", hugeLine, true, 70_000, 140_000);
    c2Nodes[r2Idx] = 70_000;
    c2Pvs[r2Idx] = 140_000;
    c2Mcf[r2Idx] = true;
    r2Idx++;

    boolean[] r2 = sc.mergeChunk(c2, lw);
    for (int i = 0; i < r2Idx; i++) {
      if (c2Mcf[i] && r2[i]) {
        successRows++;
        successNodes += c2Nodes[i];
        successPvs += c2Pvs[i];
      }
    }

    boolean spilled = sc.hasConsistencySpilled();
    Path spillDir = sc.getConsistencyIndex().getSpillDir();
    StatChecker.ConsistencyAdjustments adj = sc.finalizeConsistencyCheck(lw);

    Debug.Log finalLog = lw.getLog();
    return new RunResult(
        TestUtil.getCounter(finalLog, SvObsConsistencyIndex.COUNTER_KEY),
        finalLog.getEntriesList(),
        successRows - adj.failedRows,
        successNodes - adj.failedNodes,
        successPvs - adj.failedPvs,
        spilled,
        spillDir);
  }

  private static Mcf.McfGraph buildSingleObsGraph(
      String place, String sv, String date, String value, String file, long line) {
    return buildMultiObsGraph(new String[][] {{"n0", place, sv, date, value}}, file, line);
  }

  private static Mcf.McfGraph buildMultiObsGraph(String[][] rows, String file, long line) {
    Mcf.McfGraph.Builder g = Mcf.McfGraph.newBuilder().setType(Mcf.McfType.INSTANCE_MCF);
    for (String[] row : rows) {
      Mcf.McfGraph.PropertyValues.Builder node = Mcf.McfGraph.PropertyValues.newBuilder();
      node.putPvs(
          Vocabulary.TYPE_OF,
          McfUtil.newValues(Mcf.ValueType.RESOLVED_REF, Vocabulary.STAT_VAR_OBSERVATION_TYPE));
      node.putPvs(
          Vocabulary.OBSERVATION_ABOUT, McfUtil.newValues(Mcf.ValueType.RESOLVED_REF, row[1]));
      node.putPvs(
          Vocabulary.VARIABLE_MEASURED, McfUtil.newValues(Mcf.ValueType.RESOLVED_REF, row[2]));
      node.putPvs(Vocabulary.OBSERVATION_DATE, McfUtil.newValues(Mcf.ValueType.TEXT, row[3]));
      node.putPvs(Vocabulary.VALUE, McfUtil.newValues(Mcf.ValueType.NUMBER, row[4]));
      node.addLocationsBuilder().setFile(file).setLineNumber(line);
      g.putNodes(row[0], node.build());
    }
    return g.build();
  }
}
