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

import com.google.common.hash.Hashing;
import java.io.Closeable;
import java.io.EOFException;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.PriorityQueue;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.datacommons.proto.Debug.Log.Level;

/**
 * Exact two-tier StatVarObservation value-consistency index:
 *
 * <ul>
 *   <li><b>Tier 1 (in-memory)</b>: Stores up to {@code spillThreshold} (default 2,000,000) distinct
 *       fingerprints in a {@link PrimitiveLongIntMap} (~32–48 MB max, zero disk I/O), detecting and
 *       logging {@code Sanity_InconsistentSvObsValues} immediately.
 *   <li><b>Tier 2 (partitioned disk spill)</b>: Automatically activates once distinct fingerprints
 *       exceed {@code spillThreshold}. Flushes Tier 1 baselines and streams subsequent observations
 *       into {@code P} (default 128) hash-partitioned binary files under a caller-provided parent
 *       directory (never {@code /tmp}). {@link #finalizeConsistencyCheck(LogWrapper)} scans one
 *       partition at a time reusing a single {@link PrimitiveLongIntMap}, emits the exact top-30
 *       exemplars in original input order, records the exact total error count, deletes all spill
 *       files in {@code finally}, and returns exact retroactive success-counter adjustments.
 * </ul>
 *
 * <p>This class is not thread-safe; callers must serialize access (e.g., via a single committer
 * thread or external synchronization).
 */
public final class SvObsConsistencyIndex implements Closeable {
  public static final String COUNTER_KEY = "Sanity_InconsistentSvObsValues";
  public static final String SPILL_THRESHOLD_PROP = "dc.import.consistencySpillThreshold";
  public static final String SPILL_PARTITIONS_PROP = "dc.import.consistencySpillPartitions";
  public static final String SPILL_FINALIZE_THREADS_PROP = "dc.import.spillFinalizeThreads";
  public static final int DEFAULT_SPILL_THRESHOLD = 2_000_000;
  public static final int DEFAULT_NUM_PARTITIONS = 128;
  private static final int DEFAULT_MAX_FINALIZE_THREADS = 4;

  private static final int WRITE_BUFFER_BYTES = 16 * 1024;
  private static final int READ_BUFFER_BYTES = 256 * 1024;
  private static final int MAX_RECORD_BYTES = 64;

  private static final byte TAG_BASELINE = 0x00;
  private static final byte TAG_OBS = 0x01;
  private static final byte FLAG_COUNTED_AS_SUCCESS = 0x02;
  private static final byte FLAG_EXTENDED = 0x04;

  /**
   * Reusable byte buffer for zero-allocation FarmHash64 fingerprinting matching {@code
   * StatChecker.checkSvObsValueInconsistency}'s exact byte layout.
   */
  public static final class FingerprintBuffer {
    private byte[] buf = new byte[256];

    /**
     * Computes the exact 64-bit FarmHash fingerprint of the 7 SVObs value-key properties in {@code
     * StatChecker.SVOBS_VALUE_KEY_PROPS} order: {@code observationAbout}, {@code variableMeasured},
     * {@code measurementMethod}, {@code observationPeriod}, {@code scalingFactor}, {@code unit},
     * {@code observationDate}.
     */
    public long compute(
        String observationAbout,
        String variableMeasured,
        String measurementMethod,
        String observationPeriod,
        String scalingFactor,
        String unit,
        String observationDate) {
      int pos = 0;
      pos = appendStringAndLen(pos, observationAbout);
      pos = appendStringAndLen(pos, variableMeasured);
      pos = appendStringAndLen(pos, measurementMethod);
      pos = appendStringAndLen(pos, observationPeriod);
      pos = appendStringAndLen(pos, scalingFactor);
      pos = appendStringAndLen(pos, unit);
      pos = appendStringAndLen(pos, observationDate);
      return Hashing.farmHashFingerprint64().hashBytes(buf, 0, pos).asLong();
    }

    private int appendStringAndLen(int pos, String s) {
      String str = s == null ? "" : s;
      int charLen = str.length();
      ensureCapacity(pos + charLen + 4);
      int startPos = pos;
      boolean ascii = true;
      for (int i = 0; i < charLen; i++) {
        char c = str.charAt(i);
        if (c < 0x80) {
          buf[pos++] = (byte) c;
        } else {
          ascii = false;
          break;
        }
      }
      if (!ascii) {
        pos = startPos;
        byte[] utf8 = str.getBytes(StandardCharsets.UTF_8);
        ensureCapacity(pos + utf8.length + 4);
        System.arraycopy(utf8, 0, buf, pos, utf8.length);
        pos += utf8.length;
      }
      // Match Guava Hasher.putInt(val.length()): little-endian UTF-16 char length.
      buf[pos++] = (byte) charLen;
      buf[pos++] = (byte) (charLen >>> 8);
      buf[pos++] = (byte) (charLen >>> 16);
      buf[pos++] = (byte) (charLen >>> 24);
      return pos;
    }

    private void ensureCapacity(int required) {
      if (required <= buf.length) {
        return;
      }
      int newLen = buf.length;
      while (newLen < required) {
        newLen <<= 1;
      }
      byte[] next = new byte[newLen];
      System.arraycopy(buf, 0, next, 0, buf.length);
      buf = next;
    }
  }

  private final StringDictionary placeDict;
  private final StringDictionary svDict;
  private final StringDictionary dateDict;
  private final StringDictionary fileDict;
  private final int spillThreshold;
  private final int numPartitions;
  private final int partitionMask;

  private Path spillParentDir;
  private int maxFinalizeThreads;
  private PrimitiveLongIntMap tier1Map;
  private boolean spilled;
  private boolean finalized;

  private Path spillDir;
  private Path[] partitionPaths;
  private PartitionWriter[] partitionWriters;
  private long[] partitionRecordCounts;
  private Thread shutdownHook;

  private long nextOrderSeq;
  private long tier1InconsistentCount;
  private long tier2InconsistentCount;

  public SvObsConsistencyIndex(
      StringDictionary placeDict,
      StringDictionary svDict,
      StringDictionary dateDict,
      StringDictionary fileDict) {
    this(
        placeDict,
        svDict,
        dateDict,
        fileDict,
        readIntProperty(SPILL_THRESHOLD_PROP, DEFAULT_SPILL_THRESHOLD, 0, Integer.MAX_VALUE),
        normalizePartitions(
            readIntProperty(SPILL_PARTITIONS_PROP, DEFAULT_NUM_PARTITIONS, 1, 1024)));
  }

  public SvObsConsistencyIndex(
      StringDictionary placeDict,
      StringDictionary svDict,
      StringDictionary dateDict,
      StringDictionary fileDict,
      int spillThreshold,
      int numPartitions) {
    if (spillThreshold < 0) {
      throw new IllegalArgumentException("spillThreshold must be >= 0: " + spillThreshold);
    }
    this.placeDict = placeDict;
    this.svDict = svDict;
    this.dateDict = dateDict;
    this.fileDict = fileDict;
    this.spillThreshold = spillThreshold;
    this.numPartitions = normalizePartitions(numPartitions);
    this.partitionMask = this.numPartitions - 1;
    this.tier1Map =
        spillThreshold > 0 ? new PrimitiveLongIntMap(Math.min(1024, spillThreshold)) : null;
  }

  public void setSpillDirectory(Path spillParentDir) {
    this.spillParentDir = spillParentDir;
  }

  /**
   * Configures the upper bound on worker threads used during {@link
   * #finalizeConsistencyCheck(LogWrapper)} when scanning spilled partitions (overridden by {@link
   * #SPILL_FINALIZE_THREADS_PROP}). Pass {@code 0} for auto-detection.
   */
  public void setMaxFinalizeThreads(int maxFinalizeThreads) {
    this.maxFinalizeThreads = Math.max(0, maxFinalizeThreads);
  }

  public boolean hasSpilled() {
    return spilled;
  }

  public Path getSpillDir() {
    return spillDir;
  }

  public long getTotalInconsistentCount() {
    return tier1InconsistentCount + tier2InconsistentCount;
  }

  /**
   * Canonicalizes a float to 32-bit int bits with exact {@link Float#equals(Object)} semantics
   * ({@code NaN == NaN}, {@code +0.0f != -0.0f}).
   */
  public static int floatToCanonicalBits(float value) {
    return Float.floatToIntBits(value);
  }

  /**
   * Records a numeric StatVarObservation and checks value consistency.
   *
   * <p>In Tier 1 (in-memory), inconsistencies are detected immediately, logged to {@code log}, and
   * this method returns {@code false}. Once spilled to Tier 2, observations are written to their
   * hash partition and this method returns {@code true}, with exact detection and retroactive row
   * adjustments produced by {@link #finalizeConsistencyCheck(LogWrapper)}.
   */
  public boolean checkOrSpill(
      long fp,
      int floatBits,
      long rowSeq,
      int placeId,
      int svId,
      int dateId,
      int fileId,
      long lineNumber,
      int rowNodeCount,
      int rowPvCount,
      boolean countedAsSuccess,
      LogWrapper log)
      throws IOException {
    long orderSeq = nextOrderSeq++;

    if (!spilled) {
      if (tier1Map != null) {
        if (tier1Map.size() < spillThreshold || tier1Map.containsKey(fp)) {
          int status = tier1Map.putIfAbsentOrCheck(fp, floatBits);
          if (status == PrimitiveLongIntMap.EXISTING_DIFFERENT) {
            tier1InconsistentCount++;
            logInconsistency(
                log,
                placeDict.get(placeId),
                svDict.get(svId),
                dateDict.get(dateId),
                tier1Map.getLastExistingValue(),
                floatBits,
                fileDict.get(fileId),
                lineNumber);
            return false;
          }
          return true;
        }
      }
      transitionToSpill();
    }

    int part = partitionOf(fp);
    partitionWriters[part].writeObs(
        fp,
        floatBits,
        orderSeq,
        rowSeq,
        placeId,
        svId,
        dateId,
        fileId,
        lineNumber,
        rowNodeCount,
        rowPvCount,
        countedAsSuccess);
    partitionRecordCounts[part]++;
    return true;
  }

  /**
   * Finalizes any spilled partitions, logs up to 30 total {@code Sanity_InconsistentSvObsValues}
   * exemplars in exact original input order, records the exact total error count, deletes the
   * temporary spill directory, and returns exact retroactive success-counter adjustments.
   */
  public StatChecker.ConsistencyAdjustments finalizeConsistencyCheck(LogWrapper log)
      throws IOException {
    if (finalized) {
      return StatChecker.ConsistencyAdjustments.ZERO;
    }
    finalized = true;
    if (!spilled) {
      return StatChecker.ConsistencyAdjustments.ZERO;
    }

    try {
      closePartitionWriters();

      int remainingExemplars =
          (int) Math.max(0L, LogWrapper.MAX_MESSAGES_PER_COUNTER - tier1InconsistentCount);

      int[] activePartitions = new int[numPartitions];
      int activeCount = 0;
      long maxPartRecords = 0;
      for (int p = 0; p < numPartitions; p++) {
        Path partPath = partitionPaths[p];
        if (partPath == null || partitionRecordCounts[p] == 0) {
          deleteFileQuietly(partPath);
          partitionPaths[p] = null;
          continue;
        }
        activePartitions[activeCount++] = p;
        if (partitionRecordCounts[p] > maxPartRecords) {
          maxPartRecords = partitionRecordCounts[p];
        }
      }

      if (activeCount == 0) {
        return StatChecker.ConsistencyAdjustments.ZERO;
      }

      final int totalActive = activeCount;
      int expectedPerPartition = (int) Math.min(1 << 24, Math.max(64L, maxPartRecords));
      int numWorkers =
          resolveFinalizeThreads(
              maxFinalizeThreads,
              Runtime.getRuntime().maxMemory(),
              totalActive,
              expectedPerPartition);

      List<WorkerOutcome> outcomes;
      AtomicInteger nextIdx = new AtomicInteger(0);
      AtomicBoolean abort = new AtomicBoolean(false);

      if (numWorkers <= 1) {
        outcomes =
            List.of(
                scanAssignedPartitions(
                    activePartitions,
                    totalActive,
                    nextIdx,
                    expectedPerPartition,
                    remainingExemplars,
                    abort));
      } else {
        ExecutorService executor =
            Executors.newFixedThreadPool(
                numWorkers,
                r -> {
                  Thread t = new Thread(r, "dc-consistency-finalizer");
                  t.setDaemon(true);
                  return t;
                });
        List<Future<WorkerOutcome>> futures = new ArrayList<>(numWorkers);
        try {
          for (int w = 0; w < numWorkers; w++) {
            futures.add(
                executor.submit(
                    () ->
                        scanAssignedPartitions(
                            activePartitions,
                            totalActive,
                            nextIdx,
                            expectedPerPartition,
                            remainingExemplars,
                            abort)));
          }
          outcomes = new ArrayList<>(numWorkers);
          for (Future<WorkerOutcome> f : futures) {
            outcomes.add(f.get());
          }
        } catch (InterruptedException e) {
          abort.set(true);
          Thread.currentThread().interrupt();
          throw new IOException("Interrupted while finalizing spilled consistency partitions", e);
        } catch (ExecutionException e) {
          abort.set(true);
          Throwable cause = e.getCause();
          if (cause instanceof IOException) {
            throw (IOException) cause;
          }
          if (cause instanceof RuntimeException) {
            throw (RuntimeException) cause;
          }
          if (cause instanceof Error) {
            throw (Error) cause;
          }
          throw new IOException("Failed while finalizing spilled consistency partitions", cause);
        } finally {
          abort.set(true);
          executor.shutdownNow();
          boolean interrupted = false;
          try {
            while (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
              // Wait until worker file handles close before outer finally deletes spillDir.
            }
          } catch (InterruptedException ie) {
            interrupted = true;
          }
          if (interrupted) {
            Thread.currentThread().interrupt();
          }
        }
      }

      PriorityQueue<Exemplar> topExemplars =
          remainingExemplars > 0
              ? new PriorityQueue<>(
                  remainingExemplars + 1,
                  Comparator.comparingLong((Exemplar e) -> e.orderSeq).reversed())
              : null;
      CompactLongRowSet globalFailedRowSet = outcomes.size() > 1 ? new CompactLongRowSet() : null;

      long failedRows = 0;
      long failedNodes = 0;
      long failedPvs = 0;
      long inconsistentInSpill = 0;

      for (int w = 0; w < outcomes.size(); w++) {
        WorkerOutcome out = outcomes.get(w);
        inconsistentInSpill += out.inconsistentCount;
        if (topExemplars != null && out.topExemplars != null) {
          for (Exemplar ex : out.topExemplars) {
            offerTopExemplar(topExemplars, remainingExemplars, ex);
          }
        }
        if (out.failedRowLen > 0) {
          if (globalFailedRowSet == null) {
            // Single worker already deduplicated rowSeq locally.
            failedRows += out.failedRowLen;
            for (int i = 0; i < out.failedRowLen; i++) {
              failedNodes += out.failedRowNodes[i];
              failedPvs += out.failedRowPvs[i];
            }
          } else {
            for (int i = 0; i < out.failedRowLen; i++) {
              if (globalFailedRowSet.add(out.failedRowSeqs[i])) {
                failedRows++;
                failedNodes += out.failedRowNodes[i];
                failedPvs += out.failedRowPvs[i];
              }
            }
          }
        }
      }

      tier2InconsistentCount = inconsistentInSpill;

      int loggedExemplars = 0;
      if (topExemplars != null && !topExemplars.isEmpty()) {
        List<Exemplar> ordered = new ArrayList<>(topExemplars);
        ordered.sort(Comparator.comparingLong(e -> e.orderSeq));
        for (Exemplar ex : ordered) {
          logInconsistency(
              log,
              placeDict.get(ex.placeId),
              svDict.get(ex.svId),
              dateDict.get(ex.dateId),
              ex.firstValBits,
              ex.secondValBits,
              fileDict.get(ex.fileId),
              ex.lineNumber);
          loggedExemplars++;
        }
      }

      long remainingCount = inconsistentInSpill - loggedExemplars;
      if (remainingCount > 0 && log != null) {
        incrementErrorCounterRemaining(log, COUNTER_KEY, remainingCount);
      }

      return new StatChecker.ConsistencyAdjustments(
          failedRows, failedNodes, failedPvs, inconsistentInSpill);
    } finally {
      close();
    }
  }

  static int resolveFinalizeThreads(
      int configuredMaxThreads,
      long maxHeapBytes,
      int nonEmptyPartitions,
      int expectedPerPartition) {
    if (nonEmptyPartitions <= 1) {
      return 1;
    }
    String raw = System.getProperty(SPILL_FINALIZE_THREADS_PROP);
    if (raw != null && !raw.isEmpty()) {
      try {
        int parsed = Integer.parseInt(raw.trim());
        return Math.max(1, Math.min(nonEmptyPartitions, parsed));
      } catch (NumberFormatException ignored) {
        // Fall through to auto-detection.
      }
    }
    if (maxHeapBytes > 0L && maxHeapBytes < 1024L * 1024L * 1024L) {
      return 1;
    }
    int base =
        configuredMaxThreads > 0
            ? Math.min(DEFAULT_MAX_FINALIZE_THREADS, configuredMaxThreads)
            : Math.min(
                DEFAULT_MAX_FINALIZE_THREADS,
                Math.max(1, Runtime.getRuntime().availableProcessors() / 2));
    long perThreadBytes =
        Math.max(
            1L, PrimitiveLongIntMap.estimateTableBytes(expectedPerPartition) + READ_BUFFER_BYTES);
    long heapBudget =
        maxHeapBytes > 0L ? Math.max(perThreadBytes, maxHeapBytes / 6L) : Long.MAX_VALUE;
    int heapAllowed = (int) Math.max(1L, Math.min(Integer.MAX_VALUE, heapBudget / perThreadBytes));
    return Math.max(1, Math.min(nonEmptyPartitions, Math.min(base, heapAllowed)));
  }

  private WorkerOutcome scanAssignedPartitions(
      int[] activePartitions,
      int activeCount,
      AtomicInteger nextIdx,
      int expectedPerPartition,
      int remainingExemplars,
      AtomicBoolean abort)
      throws IOException {
    WorkerOutcome outcome = new WorkerOutcome(remainingExemplars);
    PrimitiveLongIntMap partMap = new PrimitiveLongIntMap(expectedPerPartition);
    byte[] readBuf = new byte[READ_BUFFER_BYTES];

    int idx;
    while (!abort.get() && (idx = nextIdx.getAndIncrement()) < activeCount) {
      int p = activePartitions[idx];
      Path partPath = partitionPaths[p];
      if (partPath == null) {
        continue;
      }
      partMap.clear();
      long recordsRead = 0;
      try (PartitionReader reader = new PartitionReader(partPath, readBuf)) {
        while (reader.hasNext()) {
          if ((recordsRead++ & 4095L) == 0L && abort.get()) {
            return outcome;
          }
          byte tag = reader.readTag();
          if (tag == TAG_BASELINE) {
            long fp = reader.readLong();
            int bits = reader.readInt();
            partMap.put(fp, bits);
          } else {
            boolean countedAsSuccess = (tag & FLAG_COUNTED_AS_SUCCESS) != 0;
            boolean extended = (tag & FLAG_EXTENDED) != 0;
            long fp = reader.readLong();
            int bits = reader.readInt();
            long orderSeq;
            long rowSeq;
            int placeId;
            int svId;
            int dateId;
            int fileId;
            long lineNumber;
            int rowNodeCount;
            int rowPvCount;
            if (!extended) {
              orderSeq = reader.readInt() & 0xFFFFFFFFL;
              rowSeq = reader.readInt() & 0xFFFFFFFFL;
              placeId = reader.readInt();
              svId = reader.readUnsignedShort();
              dateId = reader.readUnsignedShort();
              fileId = reader.readUnsignedShort();
              lineNumber = reader.readInt();
              rowNodeCount = reader.readUnsignedShort();
              rowPvCount = reader.readUnsignedShort();
            } else {
              orderSeq = reader.readLong();
              rowSeq = reader.readLong();
              placeId = reader.readInt();
              svId = reader.readInt();
              dateId = reader.readInt();
              fileId = reader.readInt();
              lineNumber = reader.readLong();
              rowNodeCount = reader.readInt();
              rowPvCount = reader.readInt();
            }

            int status = partMap.putIfAbsentOrCheck(fp, bits);
            if (status == PrimitiveLongIntMap.EXISTING_DIFFERENT) {
              outcome.inconsistentCount++;
              if (outcome.topExemplars != null) {
                if (outcome.topExemplars.size() < remainingExemplars
                    || orderSeq < outcome.topExemplars.peek().orderSeq) {
                  offerTopExemplar(
                      outcome.topExemplars,
                      remainingExemplars,
                      new Exemplar(
                          orderSeq,
                          placeId,
                          svId,
                          dateId,
                          partMap.getLastExistingValue(),
                          bits,
                          fileId,
                          lineNumber));
                }
              }
              if (countedAsSuccess) {
                outcome.recordFailedRow(rowSeq, rowNodeCount, rowPvCount);
              }
            }
          }
        }
      }
      deleteFileQuietly(partPath);
    }
    return outcome;
  }

  private static void offerTopExemplar(
      PriorityQueue<Exemplar> heap, int maxSize, Exemplar candidate) {
    if (heap.size() < maxSize) {
      heap.add(candidate);
    } else if (candidate.orderSeq < heap.peek().orderSeq) {
      heap.poll();
      heap.add(candidate);
    }
  }

  private static final class WorkerOutcome {
    long inconsistentCount;
    final PriorityQueue<Exemplar> topExemplars;
    private CompactLongRowSet localFailedRowSet;
    long[] failedRowSeqs;
    int[] failedRowNodes;
    int[] failedRowPvs;
    int failedRowLen;

    WorkerOutcome(int remainingExemplars) {
      this.topExemplars =
          remainingExemplars > 0
              ? new PriorityQueue<>(
                  remainingExemplars + 1,
                  Comparator.comparingLong((Exemplar e) -> e.orderSeq).reversed())
              : null;
    }

    void recordFailedRow(long rowSeq, int rowNodeCount, int rowPvCount) {
      if (localFailedRowSet == null) {
        localFailedRowSet = new CompactLongRowSet();
      }
      if (!localFailedRowSet.add(rowSeq)) {
        return;
      }
      if (failedRowSeqs == null) {
        failedRowSeqs = new long[16];
        failedRowNodes = new int[16];
        failedRowPvs = new int[16];
      } else if (failedRowLen == failedRowSeqs.length) {
        int newLen = failedRowSeqs.length << 1;
        failedRowSeqs = Arrays.copyOf(failedRowSeqs, newLen);
        failedRowNodes = Arrays.copyOf(failedRowNodes, newLen);
        failedRowPvs = Arrays.copyOf(failedRowPvs, newLen);
      }
      failedRowSeqs[failedRowLen] = rowSeq;
      failedRowNodes[failedRowLen] = rowNodeCount;
      failedRowPvs[failedRowLen] = rowPvCount;
      failedRowLen++;
    }
  }

  @Override
  public void close() {
    closePartitionWritersQuietly();
    deleteSpillDirQuietly();
    Thread hook = shutdownHook;
    if (hook != null) {
      shutdownHook = null;
      try {
        Runtime.getRuntime().removeShutdownHook(hook);
      } catch (IllegalStateException ignored) {
        // JVM is already shutting down.
      }
    }
  }

  private void transitionToSpill() throws IOException {
    Path parent = spillParentDir != null ? spillParentDir : Path.of(".");
    Files.createDirectories(parent);
    Path dir = parent.resolve(".dc_import_spill_" + UUID.randomUUID());
    Files.createDirectory(dir);
    this.spillDir = dir;

    Thread hook = new Thread(this::deleteSpillDirQuietly, "dc-import-spill-cleanup");
    this.shutdownHook = hook;
    try {
      Runtime.getRuntime().addShutdownHook(hook);
    } catch (IllegalStateException ignored) {
      this.shutdownHook = null;
    }

    this.partitionPaths = new Path[numPartitions];
    this.partitionWriters = new PartitionWriter[numPartitions];
    this.partitionRecordCounts = new long[numPartitions];
    try {
      for (int p = 0; p < numPartitions; p++) {
        Path pPath = dir.resolve("part_" + p + ".bin");
        partitionPaths[p] = pPath;
        partitionWriters[p] = new PartitionWriter(pPath);
      }
      if (tier1Map != null) {
        IOException[] flushError = new IOException[1];
        tier1Map.forEach(
            (fp, bits) -> {
              if (flushError[0] != null) {
                return;
              }
              int part = partitionOf(fp);
              try {
                partitionWriters[part].writeBaseline(fp, bits);
                partitionRecordCounts[part]++;
              } catch (IOException e) {
                flushError[0] = e;
              }
            });
        if (flushError[0] != null) {
          throw flushError[0];
        }
        tier1Map = null; // Free Tier 1 map immediately.
      }
      this.spilled = true;
    } catch (IOException | RuntimeException e) {
      close();
      throw e;
    }
  }

  private int partitionOf(long fp) {
    return (int) ((fp ^ (fp >>> 32)) & partitionMask);
  }

  private void closePartitionWriters() throws IOException {
    if (partitionWriters == null) {
      return;
    }
    IOException firstErr = null;
    for (int i = 0; i < partitionWriters.length; i++) {
      PartitionWriter w = partitionWriters[i];
      if (w != null) {
        partitionWriters[i] = null;
        try {
          w.close();
        } catch (IOException e) {
          if (firstErr == null) {
            firstErr = e;
          }
        }
      }
    }
    if (firstErr != null) {
      throw firstErr;
    }
  }

  private void closePartitionWritersQuietly() {
    try {
      closePartitionWriters();
    } catch (IOException ignored) {
      // Best-effort cleanup.
    }
  }

  private void deleteSpillDirQuietly() {
    if (partitionPaths != null) {
      for (int i = 0; i < partitionPaths.length; i++) {
        deleteFileQuietly(partitionPaths[i]);
        partitionPaths[i] = null;
      }
    }
    Path dir = spillDir;
    if (dir != null) {
      try {
        if (Files.isDirectory(dir)) {
          try (var stream = Files.list(dir)) {
            stream.forEach(SvObsConsistencyIndex::deleteFileQuietly);
          }
        }
        Files.deleteIfExists(dir);
      } catch (IOException ignored) {
        // Best-effort cleanup.
      }
    }
  }

  private static void deleteFileQuietly(Path path) {
    if (path == null) {
      return;
    }
    try {
      Files.deleteIfExists(path);
    } catch (IOException ignored) {
      // Best-effort cleanup.
    }
  }

  private static void logInconsistency(
      LogWrapper log,
      String obsAbout,
      String varMeasured,
      String obsDate,
      int firstValBits,
      int secondValBits,
      String file,
      long lineNumber) {
    if (log == null) {
      return;
    }
    String message =
        "Found nodes with different values for the same StatVarObservation :: observationAbout: '"
            + obsAbout
            + "', variableMeasured: '"
            + varMeasured
            + "', observationDate: '"
            + obsDate
            + "', value1: "
            + Float.intBitsToFloat(firstValBits)
            + ", value2: "
            + Float.intBitsToFloat(secondValBits);
    log.addEntry(Level.LEVEL_ERROR, COUNTER_KEY, message, file, lineNumber);
  }

  private static void incrementErrorCounterRemaining(
      LogWrapper log, String counter, long remaining) {
    if (log != null && remaining > 0L) {
      log.incrementCounterBy(Level.LEVEL_ERROR, counter, remaining);
    }
  }

  private static int readIntProperty(String prop, int defaultValue, int min, int max) {
    String raw = System.getProperty(prop);
    if (raw == null || raw.isEmpty()) {
      return defaultValue;
    }
    try {
      int parsed = Integer.parseInt(raw.trim());
      return Math.max(min, Math.min(max, parsed));
    } catch (NumberFormatException e) {
      return defaultValue;
    }
  }

  private static int normalizePartitions(int requested) {
    int clamped = Math.max(1, Math.min(1024, requested));
    int p = 1;
    while ((p << 1) <= clamped) {
      p <<= 1;
    }
    return p;
  }

  private static final class Exemplar {
    final long orderSeq;
    final int placeId;
    final int svId;
    final int dateId;
    final int firstValBits;
    final int secondValBits;
    final int fileId;
    final long lineNumber;

    Exemplar(
        long orderSeq,
        int placeId,
        int svId,
        int dateId,
        int firstValBits,
        int secondValBits,
        int fileId,
        long lineNumber) {
      this.orderSeq = orderSeq;
      this.placeId = placeId;
      this.svId = svId;
      this.dateId = dateId;
      this.firstValBits = firstValBits;
      this.secondValBits = secondValBits;
      this.fileId = fileId;
      this.lineNumber = lineNumber;
    }
  }

  /** Chunked 65,536-bit set of {@code long} row sequence IDs for cross-partition row dedup. */
  private static final class CompactLongRowSet {
    private static final int WORDS_PER_CHUNK = 1024;
    private final HashMap<Long, long[]> chunks = new HashMap<>();

    boolean add(long rowSeq) {
      long high = rowSeq >>> 16;
      int low = (int) (rowSeq & 0xFFFFL);
      long[] bits = chunks.computeIfAbsent(high, k -> new long[WORDS_PER_CHUNK]);
      int wordIdx = low >>> 6;
      long bitMask = 1L << low;
      if ((bits[wordIdx] & bitMask) != 0L) {
        return false;
      }
      bits[wordIdx] |= bitMask;
      return true;
    }
  }

  private static final class PartitionWriter implements Closeable {
    private final OutputStream out;
    private final byte[] buf = new byte[WRITE_BUFFER_BYTES];
    private int pos;

    PartitionWriter(Path path) throws IOException {
      this.out = new FileOutputStream(path.toFile());
    }

    void writeBaseline(long fp, int floatBits) throws IOException {
      ensureSpace(13);
      buf[pos++] = TAG_BASELINE;
      putLong(fp);
      putInt(floatBits);
    }

    void writeObs(
        long fp,
        int floatBits,
        long orderSeq,
        long rowSeq,
        int placeId,
        int svId,
        int dateId,
        int fileId,
        long lineNumber,
        int rowNodeCount,
        int rowPvCount,
        boolean countedAsSuccess)
        throws IOException {
      boolean extended =
          (orderSeq & ~0xFFFFFFFFL) != 0L
              || (rowSeq & ~0xFFFFFFFFL) != 0L
              || (svId & ~0xFFFF) != 0
              || (dateId & ~0xFFFF) != 0
              || (fileId & ~0xFFFF) != 0
              || lineNumber < Integer.MIN_VALUE
              || lineNumber > Integer.MAX_VALUE
              || (rowNodeCount & ~0xFFFF) != 0
              || (rowPvCount & ~0xFFFF) != 0;
      byte tag = TAG_OBS;
      if (countedAsSuccess) {
        tag |= FLAG_COUNTED_AS_SUCCESS;
      }
      if (extended) {
        tag |= FLAG_EXTENDED;
      }

      if (!extended) {
        ensureSpace(39);
        buf[pos++] = tag;
        putLong(fp);
        putInt(floatBits);
        putInt((int) orderSeq);
        putInt((int) rowSeq);
        putInt(placeId);
        putShort(svId);
        putShort(dateId);
        putShort(fileId);
        putInt((int) lineNumber);
        putShort(rowNodeCount);
        putShort(rowPvCount);
      } else {
        ensureSpace(61);
        buf[pos++] = tag;
        putLong(fp);
        putInt(floatBits);
        putLong(orderSeq);
        putLong(rowSeq);
        putInt(placeId);
        putInt(svId);
        putInt(dateId);
        putInt(fileId);
        putLong(lineNumber);
        putInt(rowNodeCount);
        putInt(rowPvCount);
      }
    }

    private void ensureSpace(int needed) throws IOException {
      if (pos + needed > buf.length) {
        out.write(buf, 0, pos);
        pos = 0;
      }
    }

    private void putShort(int v) {
      buf[pos++] = (byte) (v >>> 8);
      buf[pos++] = (byte) v;
    }

    private void putInt(int v) {
      buf[pos++] = (byte) (v >>> 24);
      buf[pos++] = (byte) (v >>> 16);
      buf[pos++] = (byte) (v >>> 8);
      buf[pos++] = (byte) v;
    }

    private void putLong(long v) {
      buf[pos++] = (byte) (v >>> 56);
      buf[pos++] = (byte) (v >>> 48);
      buf[pos++] = (byte) (v >>> 40);
      buf[pos++] = (byte) (v >>> 32);
      buf[pos++] = (byte) (v >>> 24);
      buf[pos++] = (byte) (v >>> 16);
      buf[pos++] = (byte) (v >>> 8);
      buf[pos++] = (byte) v;
    }

    @Override
    public void close() throws IOException {
      try {
        if (pos > 0) {
          out.write(buf, 0, pos);
          pos = 0;
        }
      } finally {
        out.close();
      }
    }
  }

  private static final class PartitionReader implements Closeable {
    private final InputStream in;
    private final byte[] buf;
    private int pos;
    private int limit;
    private boolean eof;

    PartitionReader(Path path, byte[] sharedBuf) throws IOException {
      this.in = new FileInputStream(path.toFile());
      this.buf = sharedBuf;
      refill();
    }

    boolean hasNext() throws IOException {
      if (pos < limit) {
        return true;
      }
      if (eof) {
        return false;
      }
      refill();
      return pos < limit;
    }

    byte readTag() throws IOException {
      ensureAvailable(1);
      return buf[pos++];
    }

    int readUnsignedShort() throws IOException {
      ensureAvailable(2);
      int b0 = buf[pos++] & 0xFF;
      int b1 = buf[pos++] & 0xFF;
      return (b0 << 8) | b1;
    }

    int readInt() throws IOException {
      ensureAvailable(4);
      int b0 = buf[pos++] & 0xFF;
      int b1 = buf[pos++] & 0xFF;
      int b2 = buf[pos++] & 0xFF;
      int b3 = buf[pos++] & 0xFF;
      return (b0 << 24) | (b1 << 16) | (b2 << 8) | b3;
    }

    long readLong() throws IOException {
      ensureAvailable(8);
      long hi = readIntNoCheck() & 0xFFFFFFFFL;
      long lo = readIntNoCheck() & 0xFFFFFFFFL;
      return (hi << 32) | lo;
    }

    private int readIntNoCheck() {
      int b0 = buf[pos++] & 0xFF;
      int b1 = buf[pos++] & 0xFF;
      int b2 = buf[pos++] & 0xFF;
      int b3 = buf[pos++] & 0xFF;
      return (b0 << 24) | (b1 << 16) | (b2 << 8) | b3;
    }

    private void ensureAvailable(int needed) throws IOException {
      if (limit - pos >= needed) {
        return;
      }
      refill();
      if (limit - pos < needed) {
        throw new EOFException("Unexpected EOF reading spill partition record");
      }
    }

    private void refill() throws IOException {
      int remaining = limit - pos;
      if (remaining > 0 && pos > 0) {
        System.arraycopy(buf, pos, buf, 0, remaining);
      }
      pos = 0;
      limit = remaining;
      while (limit < buf.length && !eof) {
        int n = in.read(buf, limit, buf.length - limit);
        if (n < 0) {
          eof = true;
          break;
        }
        limit += n;
        if (limit >= MAX_RECORD_BYTES) {
          // One read usually fills the whole 64KB buffer; break to avoid extra syscalls on short
          // reads.
          break;
        }
      }
    }

    @Override
    public void close() throws IOException {
      in.close();
    }
  }
}
