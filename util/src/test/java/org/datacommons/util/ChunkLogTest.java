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
import java.util.List;
import org.datacommons.proto.Debug;
import org.junit.Test;

public class ChunkLogTest {

  @Test
  public void mergeChunks_preservesFirst30EntriesInExactOrderAndTotals() {
    LogWrapper.TEST_MODE = false;
    LogWrapper parent = new LogWrapper(Debug.Log.newBuilder());

    ChunkLog c0 = parent.newChunkLog();
    for (int i = 1; i <= 12; i++) {
      c0.addEntry(Debug.Log.Level.LEVEL_WARNING, "WarnA", "msg-" + i, "f.csv", i);
    }
    c0.addEntry(Debug.Log.Level.LEVEL_ERROR, "ErrB", "err-1", "f.csv", 100);

    ChunkLog c1 = parent.newChunkLog();
    for (int i = 13; i <= 37; i++) {
      c1.addEntry(Debug.Log.Level.LEVEL_WARNING, "WarnA", "msg-" + i, "f.csv", i);
    }
    c1.addEntry(Debug.Log.Level.LEVEL_ERROR, "ErrB", "err-2", "f.csv", 200);

    ChunkLog c2 = parent.newChunkLog();
    for (int i = 38; i <= 100; i++) {
      c2.addEntry(Debug.Log.Level.LEVEL_WARNING, "WarnA", "msg-" + i, "f.csv", i);
    }

    // Merge strictly in order: c0 -> c1 -> c2.
    parent.mergeChunk(c0);
    assertFalse(parent.isCounterSaturated(Debug.Log.Level.LEVEL_WARNING, "WarnA"));

    parent.mergeChunk(c1);
    assertTrue(parent.isCounterSaturated(Debug.Log.Level.LEVEL_WARNING, "WarnA"));

    // A new chunk created after saturation should see isCounterSaturated == true immediately.
    ChunkLog c3 = parent.newChunkLog();
    assertTrue(c3.isCounterSaturated(Debug.Log.Level.LEVEL_WARNING, "WarnA"));
    c3.addEntry(Debug.Log.Level.LEVEL_WARNING, "WarnA", "msg-101", "f.csv", 101);

    parent.mergeChunk(c2);
    parent.mergeChunk(c3);

    Debug.Log log = parent.getLog();
    assertEquals(
        101L,
        log.getLevelSummaryMap().get("LEVEL_WARNING").getCountersMap().get("WarnA").longValue());
    assertEquals(
        2L, log.getLevelSummaryMap().get("LEVEL_ERROR").getCountersMap().get("ErrB").longValue());

    // Exact 30 WarnA entries in exact 1..30 order + 2 ErrB entries interleaved at exact positions.
    List<Debug.Log.Entry> entries = log.getEntriesList();
    assertEquals(32, entries.size());
    int warnIdx = 1;
    int errIdx = 1;
    for (int i = 0; i < entries.size(); i++) {
      Debug.Log.Entry e = entries.get(i);
      if ("WarnA".equals(e.getCounterKey())) {
        assertEquals("msg-" + warnIdx, e.getUserMessage());
        assertEquals(warnIdx, e.getLocation().getLineNumber());
        warnIdx++;
      } else {
        assertEquals("ErrB", e.getCounterKey());
        assertEquals("err-" + errIdx, e.getUserMessage());
        errIdx++;
      }
    }
    assertEquals(31, warnIdx);
    assertEquals(3, errIdx);
    // Verify ErrB #1 was at index 12 (right after c0's 12 WarnA entries).
    assertEquals("ErrB", entries.get(12).getCounterKey());
    assertEquals("err-1", entries.get(12).getUserMessage());
    // Verify ErrB #2 was at index 31 (after c1's 18 kept WarnA entries).
    assertEquals("ErrB", entries.get(31).getCounterKey());
    assertEquals("err-2", entries.get(31).getUserMessage());
  }

  @Test
  public void longCounters_exceedIntMaxValueWithoutOverflow() {
    LogWrapper parent = new LogWrapper(Debug.Log.newBuilder());
    long big1 = (long) Integer.MAX_VALUE + 500_000L;
    long big2 = 3_000_000_000L;

    parent.incrementInfoCounterBy("NumPVSuccesses", big1);
    ChunkLog chunk = parent.newChunkLog();
    chunk.incrementInfoCounterBy("NumPVSuccesses", big2);
    chunk.incrementWarningCounterBy("HugeWarn", big2);
    chunk.incrementCounterBy(Debug.Log.Level.LEVEL_INFO, "NumRowSuccesses", 5_000_000_000L);
    parent.mergeChunk(chunk);

    Debug.Log log = parent.getLog();
    assertEquals(
        big1 + big2,
        log.getLevelSummaryMap()
            .get("LEVEL_INFO")
            .getCountersMap()
            .get("NumPVSuccesses")
            .longValue());
    assertEquals(
        5_000_000_000L,
        log.getLevelSummaryMap()
            .get("LEVEL_INFO")
            .getCountersMap()
            .get("NumRowSuccesses")
            .longValue());
    assertEquals(
        big2,
        log.getLevelSummaryMap().get("LEVEL_WARNING").getCountersMap().get("HugeWarn").longValue());
  }

  @Test
  public void tooManyErrors_detectedAcrossMergedChunks() throws IOException {
    LogWrapper parent = new LogWrapper(Debug.Log.newBuilder());
    ChunkLog c0 = parent.newChunkLog();
    for (int i = 1; i <= 30; i++) {
      c0.addEntry(Debug.Log.Level.LEVEL_ERROR, "Err_" + i, "msg", "a.csv", i);
    }
    ChunkLog c1 = parent.newChunkLog();
    for (int i = 31; i <= 50; i++) {
      c1.addEntry(Debug.Log.Level.LEVEL_ERROR, "Err_" + i, "msg", "a.csv", i);
    }
    parent.mergeChunk(c0);
    parent.mergeChunk(c1);
    assertFalse(parent.hasTooManyFailures());
    assertTrue(parent.trackStatus(100, "rows"));

    ChunkLog c2 = parent.newChunkLog();
    c2.addEntry(Debug.Log.Level.LEVEL_ERROR, "Err_51", "msg", "a.csv", 51);
    parent.mergeChunk(c2);
    assertTrue(parent.hasTooManyFailures());
    assertFalse(parent.trackStatus(1, "rows"));
  }

  @Test
  public void existenceAndPostMergeEntries_forwardedToParentWithoutLoss() {
    LogWrapper parent = new LogWrapper(Debug.Log.newBuilder());
    ChunkLog chunk = parent.newChunkLog();
    // Existence_* counter logs forward directly to parent (safe for async/deferred callbacks).
    chunk.addEntry(
        Debug.Log.Level.LEVEL_WARNING, "Existence_MissingReference_unit", "missing", "a.csv", 5);
    parent.mergeChunk(chunk);

    // Late callback arriving after mergeChunk is also safely forwarded to parent.
    chunk.addEntry(
        Debug.Log.Level.LEVEL_ERROR,
        "Existence_MissingReference_observationAbout",
        "missing place",
        "a.csv",
        9);

    Debug.Log log = parent.getLog();
    assertEquals(
        1L,
        log.getLevelSummaryMap()
            .get("LEVEL_WARNING")
            .getCountersMap()
            .get("Existence_MissingReference_unit")
            .longValue());
    assertEquals(
        1L,
        log.getLevelSummaryMap()
            .get("LEVEL_ERROR")
            .getCountersMap()
            .get("Existence_MissingReference_observationAbout")
            .longValue());
    assertEquals(2, log.getEntriesCount());
  }

  @Test
  public void nullLogBuilder_doesNotThrow() {
    LogWrapper noOp = new LogWrapper(null);
    ChunkLog chunk = noOp.newChunkLog();
    chunk.addEntry(Debug.Log.Level.LEVEL_ERROR, "Err", "msg", "a.csv", 1);
    chunk.incrementInfoCounterBy("Info", 10L);
    noOp.mergeChunk(chunk);
    assertFalse(noOp.hasTooManyFailures());
    assertTrue(noOp.isCounterSaturated(Debug.Log.Level.LEVEL_ERROR, "Err"));
  }
}
