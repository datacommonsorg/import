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

import static org.datacommons.proto.Debug.Log.Level.*;

import com.google.protobuf.InvalidProtocolBufferException;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.datacommons.proto.Debug;
import org.datacommons.proto.Debug.Log;
import org.datacommons.proto.Debug.StatValidationResult;
import org.datacommons.proto.LogLocation;

// The class that provides logging functionality.  This class is Thread Safe.
// This class can be heavily contended so it uses concurrent-hashmaps and atomic counters for
// the fast-path functions, and the object lock for slow-path functions.
public class LogWrapper {
  private static final Logger logger = LogManager.getLogger(LogWrapper.class);

  private static final long SECONDS_BETWEEN_STATUS = 30;
  public static final String REPORT_JSON = "report.json";
  public static final int MAX_ERROR_COUNTERS_LIMIT = 50;
  public static final int MAX_MESSAGES_PER_COUNTER = 30;

  public static boolean TEST_MODE = false;

  private final Path logPath;
  public final boolean persistLog;
  private Debug.Log.Builder log;

  // Update with lock, but read without object lock.
  private volatile Instant lastStatusAt;
  // Updated and read with object lock.
  private long countAtLastStatus = 0;
  private AtomicLong currentCount = new AtomicLong();
  // A copy of the counters that are updated into the Log before persisting.
  // The list is indexed by the Log.Level enum value.
  private final List<ConcurrentHashMap<String, LongAdder>> counterMaps;
  // Number of full entry messages stored per (level, counterKey), capped at
  // MAX_MESSAGES_PER_COUNTER.
  private final List<ConcurrentHashMap<String, AtomicInteger>> entryCountMaps;

  // Lightweight constructor for non-persisting worker-local subclasses (e.g. ChunkLog).
  protected LogWrapper() {
    this.log = null;
    this.persistLog = false;
    this.logPath = null;
    this.counterMaps = null;
    this.entryCountMaps = null;
  }

  public LogWrapper(Debug.Log.Builder log, Path outputDir) {
    this.log = log;
    this.persistLog = true;
    this.logPath = Paths.get(outputDir.toString(), REPORT_JSON);
    logger.info(
        "Report written periodically to {}", logPath.toAbsolutePath().normalize().toString());
    lastStatusAt = Instant.now();
    this.counterMaps = new ArrayList<>();
    this.entryCountMaps = new ArrayList<>();
    initCounterMap();
  }

  public LogWrapper(Debug.Log.Builder log) {
    this.log = log;
    this.persistLog = false;
    this.logPath = null;
    lastStatusAt = Instant.now();
    this.counterMaps = new ArrayList<>();
    this.entryCountMaps = new ArrayList<>();
    initCounterMap();
  }

  private void initCounterMap() {
    int num_levels = Debug.Log.Level.values().length;
    for (int i = 0; i < num_levels; i++) {
      counterMaps.add(new ConcurrentHashMap<>());
      entryCountMaps.add(new ConcurrentHashMap<>());
    }
  }

  protected boolean isNoOp() {
    return log == null;
  }

  public ChunkLog newChunkLog() {
    return new ChunkLog(this);
  }

  public void mergeChunk(ChunkLog chunk) {
    if (chunk == null) return;
    chunk.mergeInto(this);
  }

  public boolean isCounterSaturated(Debug.Log.Level level, String counterKey) {
    if (log == null || entryCountMaps == null) return true;
    String counterName =
        counterKey == null || counterKey.isEmpty() ? "MissingCounterName" : counterKey;
    AtomicInteger count = entryCountMaps.get(level.getNumber()).get(counterName);
    return count != null && count.get() >= MAX_MESSAGES_PER_COUNTER;
  }

  public boolean hasTooManyFailures() {
    if (counterMaps == null) return false;
    if (!counterMaps.get(LEVEL_FATAL.getNumber()).isEmpty()) {
      return true;
    }
    return counterMaps.get(LEVEL_ERROR.getNumber()).size() > MAX_ERROR_COUNTERS_LIMIT;
  }

  public void addEntry(
      Debug.Log.Level level, String counter, String message, List<LogLocation.Location> locations) {
    if (log == null) return;
    if (locations != null && !locations.isEmpty()) {
      LogLocation.Location loc = locations.get(0);
      addEntry(level, counter, message, loc.getFile(), loc.getLineNumber());
    } else {
      addEntry(level, counter, message, "FileNotSet.idk", -1);
    }
  }

  // Lock Note: This happens at the very end.
  public synchronized void addStatsCheckSummaryEntry(StatValidationResult statValidationResult) {
    if (log == null) return;
    log.addStatsCheckSummary(statValidationResult);
  }

  public void incrementInfoCounterBy(String counter, int incr) {
    incrementCounterBy(LEVEL_INFO, counter, (long) incr);
  }

  public void incrementInfoCounterBy(String counter, long incr) {
    incrementCounterBy(LEVEL_INFO, counter, incr);
  }

  public void incrementWarningCounterBy(String counter, int incr) {
    incrementCounterBy(LEVEL_WARNING, counter, (long) incr);
  }

  public void incrementWarningCounterBy(String counter, long incr) {
    incrementCounterBy(LEVEL_WARNING, counter, incr);
  }

  public void incrementCounterBy(Debug.Log.Level level, String counter, long incr) {
    if (log == null) return;
    ConcurrentHashMap<String, LongAdder> map = counterMaps.get(level.getNumber());
    LongAdder adder = map.get(counter);
    if (adder == null) {
      adder = map.computeIfAbsent(counter, k -> new LongAdder());
    }
    adder.add(incr);
  }

  // Updates status, provides message and return a boolean indicating if everything was successful.
  // If this returns false, we should bail.
  public boolean trackStatus(long incCount, String thing) throws IOException {
    Instant now = Instant.now();
    currentCount.addAndGet(incCount);
    if (Duration.between(lastStatusAt, now).getSeconds() >= SECONDS_BETWEEN_STATUS) {
      trackStatusLocked(now, incCount, thing);
    }
    return !loggedTooManyFailures();
  }

  // Lock Note: This should happen approx every SECONDS_BETWEEN_STATUS.
  public synchronized void trackStatusLocked(Instant now, long incCount, String thing)
      throws IOException {
    // Check again with the lock held.
    if (Duration.between(lastStatusAt, now).getSeconds() < SECONDS_BETWEEN_STATUS) {
      // Lost the race.
      return;
    }

    logger.info("{} {} [{}]", currentCount.get() - countAtLastStatus, thing, summaryString());
    if (persistLog) persistLog(true);
    lastStatusAt = now;
    countAtLastStatus = currentCount.get();
  }

  // Lock Note: This should only happen at the very end.
  public synchronized void persistLog() throws IOException {
    persistLog(false);
  }

  // Lock Note: Used only by tests.
  public synchronized Debug.Log getLog() {
    refreshCounters();
    return log.build();
  }

  /**
   * Sets the runtime metadata for this log.
   *
   * <p>This method should ideally be called before {@link #persistLog()} to ensure the runtime
   * metadata is included in the persisted log output.
   *
   * @param metadata The runtime metadata to set
   */
  public synchronized void setRuntimeMetadata(Debug.RuntimeMetadata metadata) {
    if (log != null && metadata != null) {
      log.setRuntimeMetadata(metadata);
    }
  }

  /**
   * Gets the runtime metadata from the log if it exists.
   *
   * @return Optional containing the runtime metadata if set, empty otherwise
   */
  public Optional<Debug.RuntimeMetadata> getRuntimeMetadata() {
    if (log != null && log.hasRuntimeMetadata()) {
      return Optional.of(log.getRuntimeMetadata());
    }
    return Optional.empty();
  }

  private void persistLog(boolean silent) throws IOException {
    refreshCounters();
    // Skip sorting in test mode to maintain deterministic output
    if (LogWrapper.TEST_MODE) {
      sortLogEntries();
    }

    File logFile = new File(logPath.toString());
    FileUtils.writeStringToFile(logFile, StringUtil.msgToJson(log.build()), StandardCharsets.UTF_8);
    if (!silent) {
      logger.info(
          "Wrote details to {} [{}]",
          logPath.toAbsolutePath().normalize().toString(),
          summaryString());
    }
  }

  // Lock Note: This should happen only on fatal errors.
  public synchronized String dumpLog() throws InvalidProtocolBufferException {
    refreshCounters();
    return StringUtil.msgToJson(log.build());
  }

  private boolean loggedTooManyFailures() {
    if (!counterMaps.get(LEVEL_FATAL.getNumber()).isEmpty()) {
      logger.error("Found a fatal failure. Quitting!");
      return true;
    }
    if (counterMaps.get(LEVEL_ERROR.getNumber()).size() > MAX_ERROR_COUNTERS_LIMIT) {
      logger.error("Found too many failure types. Quitting!");
      return true;
    }
    return false;
  }

  public String summaryString() {
    return counterMaps.get(LEVEL_FATAL.getNumber()).size()
        + " fatal, "
        + counterMaps.get(LEVEL_ERROR.getNumber()).size()
        + " error(s), "
        + counterMaps.get(LEVEL_WARNING.getNumber()).size()
        + " warning(s)";
  }

  private void refreshCounters() {
    log.clearLevelSummary();
    for (var level : Debug.Log.Level.values()) {
      if (counterMaps.get(level.getNumber()).isEmpty()) continue;
      var cset =
          log
              .getLevelSummaryMap()
              .getOrDefault(level.name(), Debug.Log.CounterSet.getDefaultInstance())
              .toBuilder();
      for (var kv : counterMaps.get(level.getNumber()).entrySet()) {
        cset.putCounters(kv.getKey(), kv.getValue().sum());
      }
      log.putLevelSummary(level.name(), cset.build());
    }
  }

  public void addEntry(
      Debug.Log.Level level, String counter, String message, String file, long lno) {
    if (log == null) return;
    String counterName = counter == null || counter.isEmpty() ? "MissingCounterName" : counter;
    incrementCounterBy(level, counterName, 1L);

    AtomicInteger storedCount = entryCountMaps.get(level.getNumber()).get(counterName);
    if (storedCount != null && storedCount.get() >= MAX_MESSAGES_PER_COUNTER) {
      return;
    }
    // Log only up to certain full messages per counter. This can spam the log for WARNING msgs.
    addEntryLocked(level, counterName, message, file, lno);
  }

  // Lock Note: This should only happen for a total of MAX_MESSAGES_PER_COUNTER x
  // MAX_ERROR_COUNTERS_LIMIT times.
  private synchronized void addEntryLocked(
      Debug.Log.Level level, String counter, String message, String file, long lno) {
    appendEntryUnderLock(level, counter, message, file, lno);
  }

  synchronized void appendChunkEntriesLocked(List<ChunkLog.BufferedEntry> entries) {
    if (log == null) return;
    for (int i = 0; i < entries.size(); i++) {
      ChunkLog.BufferedEntry e = entries.get(i);
      appendEntryUnderLock(e.level, e.counter, e.message, e.file, e.lineNumber);
    }
  }

  private void appendEntryUnderLock(
      Debug.Log.Level level, String counter, String message, String file, long lno) {
    ConcurrentHashMap<String, AtomicInteger> countMap = entryCountMaps.get(level.getNumber());
    AtomicInteger count = countMap.get(counter);
    if (count == null) {
      count = countMap.computeIfAbsent(counter, k -> new AtomicInteger());
    }
    if (count.get() >= MAX_MESSAGES_PER_COUNTER) {
      return;
    }
    count.incrementAndGet();

    Debug.Log.Entry.Builder e = log.addEntriesBuilder();
    e.setLevel(level);
    e.setUserMessage(message);
    e.setCounterKey(counter);

    LogLocation.Location.Builder l = e.getLocationBuilder();
    l.setFile(file);
    l.setLineNumber(lno);
  }

  private void sortLogEntries() {
    class SortByCounterKeyThenUserMessage implements Comparator<Log.Entry> {
      public int compare(Log.Entry a, Log.Entry b) {
        int counterKeyCompare = a.getCounterKey().compareTo(b.getCounterKey());
        // When counter keys are equivalent, sort by user message as secondary sort key
        if (counterKeyCompare == 0) {
          return a.getUserMessage().compareTo(b.getUserMessage());
        }
        return counterKeyCompare;
      }
    }

    List<Log.Entry.Builder> entriesBuilders = log.getEntriesBuilderList();
    List<Log.Entry> entries = new ArrayList<Log.Entry>();

    for (Debug.Log.Entry.Builder builder : entriesBuilders) {
      Log.Entry entry = builder.build();
      entries.add(entry);
    }

    Collections.sort(entries, new SortByCounterKeyThenUserMessage());
    log.clearEntries();
    log.addAllEntries(entries);
  }
}
