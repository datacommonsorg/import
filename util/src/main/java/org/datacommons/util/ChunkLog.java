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

import static org.datacommons.proto.Debug.Log.Level.*;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.datacommons.proto.Debug;
import org.datacommons.proto.LogLocation;

/**
 * Non-thread-safe worker-local {@link LogWrapper} buffer that performs zero disk I/O and avoids
 * shared contention during parallel chunk processing.
 *
 * <p>Counter increments are accumulated in per-level {@link HashMap}s using 1-element {@code
 * long[]} boxes (no boxing on hot increments), and at most {@link
 * LogWrapper#MAX_MESSAGES_PER_COUNTER} entries per {@code (level, counterKey)} are buffered in
 * exact call order. When merged sequentially by the committer via {@link
 * LogWrapper#mergeChunk(ChunkLog)}, both counter totals and the first 30 entries per counter match
 * single-threaded execution.
 *
 * <p>Asynchronous/deferred {@code Existence_*} logs (and any late callbacks arriving after {@link
 * #mergeInto(LogWrapper)} completes) are forwarded directly to the thread-safe parent {@link
 * LogWrapper} so no deferred entries are lost or raced.
 */
public class ChunkLog extends LogWrapper {
  private static final Debug.Log.Level[] LEVELS = Debug.Log.Level.values();
  private static final String EXISTENCE_COUNTER_PREFIX = "Existence_";

  static final class BufferedEntry {
    final Debug.Log.Level level;
    final String counter;
    final String message;
    final String file;
    final long lineNumber;

    BufferedEntry(
        Debug.Log.Level level, String counter, String message, String file, long lineNumber) {
      this.level = level;
      this.counter = counter;
      this.message = message;
      this.file = file;
      this.lineNumber = lineNumber;
    }
  }

  private final LogWrapper parent;
  private final boolean noOp;
  private volatile boolean merged = false;

  @SuppressWarnings("unchecked")
  private final HashMap<String, long[]>[] counters = new HashMap[LEVELS.length];

  @SuppressWarnings("unchecked")
  private final HashMap<String, int[]>[] bufferedCounts = new HashMap[LEVELS.length];

  private ArrayList<BufferedEntry> entries;

  public ChunkLog() {
    this(null);
  }

  public ChunkLog(LogWrapper parent) {
    super();
    this.parent = parent;
    this.noOp = parent != null && parent.isNoOp();
  }

  @Override
  protected boolean isNoOp() {
    return noOp;
  }

  LogWrapper getParent() {
    return parent;
  }

  private boolean shouldForwardToParent(String counter) {
    return parent != null
        && (merged || (counter != null && counter.startsWith(EXISTENCE_COUNTER_PREFIX)));
  }

  @Override
  public void addEntry(
      Debug.Log.Level level, String counter, String message, List<LogLocation.Location> locations) {
    if (noOp) return;
    if (locations != null && !locations.isEmpty()) {
      LogLocation.Location loc = locations.get(0);
      addEntry(level, counter, message, loc.getFile(), loc.getLineNumber());
    } else {
      addEntry(level, counter, message, "FileNotSet.idk", -1);
    }
  }

  @Override
  public void addEntry(
      Debug.Log.Level level, String counter, String message, String file, long lno) {
    if (noOp) return;
    String counterName = counter == null || counter.isEmpty() ? "MissingCounterName" : counter;
    if (shouldForwardToParent(counterName)) {
      parent.addEntry(level, counterName, message, file, lno);
      return;
    }

    incrementLocalCounter(level.getNumber(), counterName, 1L);

    if (parent != null && parent.isCounterSaturated(level, counterName)) {
      return;
    }

    int lvl = level.getNumber();
    HashMap<String, int[]> countMap = bufferedCounts[lvl];
    if (countMap == null) {
      countMap = new HashMap<>(4);
      bufferedCounts[lvl] = countMap;
    }
    int[] count = countMap.get(counterName);
    if (count == null) {
      count = new int[] {1};
      countMap.put(counterName, count);
    } else if (count[0] >= MAX_MESSAGES_PER_COUNTER) {
      return;
    } else {
      count[0]++;
    }

    if (entries == null) {
      entries = new ArrayList<>();
    }
    entries.add(new BufferedEntry(level, counterName, message, file, lno));
  }

  @Override
  public void incrementInfoCounterBy(String counter, int incr) {
    incrementCounterBy(LEVEL_INFO, counter, (long) incr);
  }

  @Override
  public void incrementInfoCounterBy(String counter, long incr) {
    incrementCounterBy(LEVEL_INFO, counter, incr);
  }

  @Override
  public void incrementWarningCounterBy(String counter, int incr) {
    incrementCounterBy(LEVEL_WARNING, counter, (long) incr);
  }

  @Override
  public void incrementWarningCounterBy(String counter, long incr) {
    incrementCounterBy(LEVEL_WARNING, counter, incr);
  }

  @Override
  public void incrementCounterBy(Debug.Log.Level level, String counter, long incr) {
    if (noOp) return;
    if (shouldForwardToParent(counter)) {
      parent.incrementCounterBy(level, counter, incr);
      return;
    }
    incrementLocalCounter(level.getNumber(), counter, incr);
  }

  private void incrementLocalCounter(int lvl, String counter, long incr) {
    HashMap<String, long[]> map = counters[lvl];
    if (map == null) {
      map = new HashMap<>(4);
      counters[lvl] = map;
    }
    long[] box = map.get(counter);
    if (box == null) {
      map.put(counter, new long[] {incr});
    } else {
      box[0] += incr;
    }
  }

  @Override
  public boolean isCounterSaturated(Debug.Log.Level level, String counterKey) {
    if (noOp) return true;
    String counterName =
        counterKey == null || counterKey.isEmpty() ? "MissingCounterName" : counterKey;
    if (parent != null && parent.isCounterSaturated(level, counterName)) {
      return true;
    }
    HashMap<String, int[]> countMap = bufferedCounts[level.getNumber()];
    if (countMap == null) {
      return false;
    }
    int[] count = countMap.get(counterName);
    return count != null && count[0] >= MAX_MESSAGES_PER_COUNTER;
  }

  @Override
  public boolean hasTooManyFailures() {
    if (noOp) return false;
    HashMap<String, long[]> fatals = counters[LEVEL_FATAL.getNumber()];
    if (fatals != null && !fatals.isEmpty()) {
      return true;
    }
    HashMap<String, long[]> errors = counters[LEVEL_ERROR.getNumber()];
    if (errors != null && errors.size() > MAX_ERROR_COUNTERS_LIMIT) {
      return true;
    }
    return parent != null && parent.hasTooManyFailures();
  }

  @Override
  public boolean trackStatus(long incCount, String thing) {
    return !hasTooManyFailures();
  }

  @Override
  public String summaryString() {
    int fatalCount =
        counters[LEVEL_FATAL.getNumber()] == null ? 0 : counters[LEVEL_FATAL.getNumber()].size();
    int errorCount =
        counters[LEVEL_ERROR.getNumber()] == null ? 0 : counters[LEVEL_ERROR.getNumber()].size();
    int warnCount =
        counters[LEVEL_WARNING.getNumber()] == null
            ? 0
            : counters[LEVEL_WARNING.getNumber()].size();
    return fatalCount + " fatal, " + errorCount + " error(s), " + warnCount + " warning(s)";
  }

  void mergeInto(LogWrapper target) {
    if (noOp || target == null || target.isNoOp()) {
      merged = true;
      return;
    }
    for (int i = 0; i < counters.length; i++) {
      HashMap<String, long[]> map = counters[i];
      if (map == null || map.isEmpty()) continue;
      Debug.Log.Level level = LEVELS[i];
      for (Map.Entry<String, long[]> entry : map.entrySet()) {
        target.incrementCounterBy(level, entry.getKey(), entry.getValue()[0]);
      }
    }
    if (entries != null && !entries.isEmpty()) {
      target.appendChunkEntriesLocked(entries);
    }
    merged = true;
  }
}
