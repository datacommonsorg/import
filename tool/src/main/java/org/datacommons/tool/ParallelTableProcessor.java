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

import java.io.BufferedOutputStream;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.Charset;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.io.FilenameUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.datacommons.proto.Mcf;
import org.datacommons.proto.Mcf.McfOptimizedGraph;
import org.datacommons.proto.Mcf.McfStatVarObsSeries;
import org.datacommons.util.ChunkLog;
import org.datacommons.util.CompiledTmcf;
import org.datacommons.util.ExistenceChecker;
import org.datacommons.util.ExternalIdResolver;
import org.datacommons.util.GraphUtils;
import org.datacommons.util.LogWrapper;
import org.datacommons.util.McfChecker;
import org.datacommons.util.McfMutator;
import org.datacommons.util.McfResolver;
import org.datacommons.util.McfUtil;
import org.datacommons.util.StatVarState;
import org.datacommons.util.TmcfCsvParser;
import org.datacommons.util.Vocabulary;

/**
 * Intra-file and multi-file parallel CSV/TMCF pipeline using a bounded Reader -> {@code n} Workers
 * -> Ordered Committer architecture.
 *
 * <p>All CSV files (single or multi-CSV) stream through the same bounded chunk pipeline, committing
 * serialized MCF bytes, {@link ChunkLog} entries/counters, and {@link StatsBridge} updates strictly
 * in deterministic {@code (fileIndex, chunkSeq)} input order.
 */
final class ParallelTableProcessor {
  private static final Logger logger = LogManager.getLogger(ParallelTableProcessor.class);
  private static final Charset DEFAULT_CHARSET = Charset.defaultCharset();
  private static final int WORKER_WRITER_BUFFER_CHARS = 32 * 1024;
  private static final int CANCEL_CHECK_INTERVAL = 256;
  static final int MAX_IN_FLIGHT_CHUNKS = 24;
  static final long DEFAULT_MAX_IN_FLIGHT_BYTES =
      Long.getLong("dc.import.maxInFlightBytes", 384L * 1024L * 1024L);
  private static final int BYTE_BUDGET_UNIT_BYTES = 64 * 1024;
  private static final int MIN_SCALED_CHUNK_BYTES = 256 * 1024;

  private final Args args;
  private final ExecutorService execService;
  private final LogWrapper logCtx;
  private final ExistenceChecker existenceChecker;
  private final ExternalIdResolver idResolver;
  private final StatVarState statVarState;
  private final StatsBridge statsBridge;
  private final int chunkBytes;

  // Aggregated across all completed CSV files so Processor emits final adjusted counts once
  // after finalizeConsistencyCheck().
  private boolean completedAnyCsv = false;
  private long totalRowSuccesses = 0;
  private long totalNodeSuccesses = 0;
  private long totalPvSuccesses = 0;

  ParallelTableProcessor(
      Args args,
      ExecutorService execService,
      LogWrapper logCtx,
      ExistenceChecker existenceChecker,
      ExternalIdResolver idResolver,
      StatVarState statVarState,
      StatsBridge statsBridge) {
    this(
        args,
        execService,
        logCtx,
        existenceChecker,
        idResolver,
        statVarState,
        statsBridge,
        CsvChunkSplitter.DEFAULT_CHUNK_BYTES);
  }

  ParallelTableProcessor(
      Args args,
      ExecutorService execService,
      LogWrapper logCtx,
      ExistenceChecker existenceChecker,
      ExternalIdResolver idResolver,
      StatVarState statVarState,
      StatsBridge statsBridge,
      int chunkBytes) {
    this.args = args;
    this.execService = execService;
    this.logCtx = logCtx;
    this.existenceChecker = existenceChecker;
    this.idResolver = idResolver;
    this.statVarState = statVarState;
    this.statsBridge = statsBridge;
    this.chunkBytes = Math.max(1, chunkBytes);
  }

  /**
   * Scales input chunk size down for multi-entity TMCFs (which amplify CSV bytes into multiple MCF
   * nodes per row) and tight JVM heaps, while preserving smaller explicitly configured chunk sizes
   * (e.g. tests or {@code -Ddc.import.csvChunkBytes}).
   */
  static int computeEffectiveChunkBytes(
      int configuredChunkBytes, int entityCount, long maxHeapBytes) {
    int configured = Math.max(1, configuredChunkBytes);
    int entities = Math.max(1, entityCount);
    int floor = Math.min(configured, MIN_SCALED_CHUNK_BYTES);
    int scaled = configured / entities;
    if (maxHeapBytes > 0L) {
      long heapScaled = maxHeapBytes / 512L;
      if (heapScaled < scaled) {
        scaled = (int) Math.max(1L, heapScaled);
      }
    }
    return Math.max(floor, Math.min(configured, scaled));
  }

  /** Computes the maximum total in-flight serialized byte budget for the chunk pipeline. */
  static long computeInFlightByteBudget(long maxHeapBytes) {
    long configuredMax = Math.max(16L * 1024L * 1024L, DEFAULT_MAX_IN_FLIGHT_BYTES);
    if (maxHeapBytes <= 0L) {
      return configuredMax;
    }
    long heapQuarter = Math.max(16L * 1024L * 1024L, maxHeapBytes / 4L);
    return Math.min(configuredMax, heapQuarter);
  }

  /**
   * Computes a bounded in-flight chunk window: at least 4, nominally {@code 2 * numThreads}, capped
   * at {@link #MAX_IN_FLIGHT_CHUNKS} (24) and by the in-flight byte budget so large {@code -n}
   * values or high-expansion templates cannot spike memory.
   */
  static int computeMaxInFlightChunks(int numThreads, long maxHeapBytes, int chunkBytes) {
    return computeMaxInFlightChunks(numThreads, maxHeapBytes, chunkBytes, 6);
  }

  static int computeMaxInFlightChunks(
      int numThreads, long maxHeapBytes, int chunkBytes, int expansionFactor) {
    int desired = Math.min(MAX_IN_FLIGHT_CHUNKS, Math.max(4, 2 * Math.max(1, numThreads)));
    long estBytesPerChunk =
        Math.max(1L, (long) Math.max(1, expansionFactor) * Math.max(1L, chunkBytes));
    long budgetBytes = computeInFlightByteBudget(maxHeapBytes);
    long budgetCap = Math.max(4L, budgetBytes / estBytesPerChunk);
    return Math.max(4, (int) Math.min(desired, budgetCap));
  }

  private static int bytesToBudgetUnits(long bytes, int maxUnits) {
    long units = (Math.max(1L, bytes) + BYTE_BUDGET_UNIT_BYTES - 1L) / BYTE_BUDGET_UNIT_BYTES;
    return (int) Math.max(1L, Math.min(maxUnits, units));
  }

  boolean hasCompletedAnyCsv() {
    return completedAnyCsv;
  }

  long getTotalRowSuccesses() {
    return totalRowSuccesses;
  }

  long getTotalNodeSuccesses() {
    return totalNodeSuccesses;
  }

  long getTotalPvSuccesses() {
    return totalPvSuccesses;
  }

  // ---- Mutator / Checker / Serializer seams for fast-path wiring ----

  private Mcf.McfGraph mutateRowGraph(Mcf.McfGraph parsedGraph, LogWrapper log) {
    return McfMutator.mutateIfNeeded(
        parsedGraph, log, /* isBaseDc= */ true, /* generateFallbacks= */ false);
  }

  private boolean checkRowGraph(Mcf.McfGraph graph, boolean wasMutated, LogWrapper log)
      throws IOException, InterruptedException {
    return McfChecker.checkPostMutate(
        graph,
        existenceChecker,
        statVarState,
        args.checkObservationAbout,
        args.allowNonNumericStatVarObservation,
        wasMutated,
        log);
  }

  private void formatGraph(Writer writer, Mcf.McfGraph graph) throws IOException {
    McfUtil.serializeMcfGraph(graph, writer, false);
  }

  // ---- Main CSV processing pipeline ----

  void processTables(CompiledTmcf compiledTmcf, List<File> csvFiles)
      throws IOException, Processor.DCTooManyFailuresException, InterruptedException {
    if (csvFiles.isEmpty()) {
      return;
    }
    if (args.numThreads <= 1) {
      processTablesSingleThreaded(compiledTmcf, csvFiles);
    } else {
      processTablesParallel(compiledTmcf, csvFiles);
    }
    if (existenceChecker != null) {
      existenceChecker.drainRemoteCalls();
    }
  }

  private void processTablesSingleThreaded(CompiledTmcf compiledTmcf, List<File> csvFiles)
      throws IOException, Processor.DCTooManyFailuresException, InterruptedException {
    char delimiter = args.fileGroup.delimiter();
    int entityCount = Math.max(1, compiledTmcf.getEntityCount());
    int effectiveChunkBytes =
        computeEffectiveChunkBytes(chunkBytes, entityCount, Runtime.getRuntime().maxMemory());
    int estOutputHint =
        (int)
            Math.max(
                4096L,
                Math.min(32L * 1024L * 1024L, (long) effectiveChunkBytes * 4L * entityCount));
    AtomicBoolean cancelled = new AtomicBoolean(false);
    CommitterState committer = new CommitterState();
    long seq = 0;

    try {
      for (int fileIdx = 0; fileIdx < csvFiles.size(); fileIdx++) {
        File csvFile = csvFiles.get(fileIdx);
        logger.info("Checking CSV " + csvFile.getPath());
        try (CsvChunkSplitter splitter =
            new CsvChunkSplitter(csvFile, delimiter, effectiveChunkBytes)) {
          CsvChunkSplitter.HeaderResult header = splitter.readHeader();
          if (header.requiresFallback) {
            CompletedChunk fallbackResult =
                processSequentialFallbackFile(seq++, fileIdx, csvFile, compiledTmcf, cancelled);
            committer.commit(fallbackResult);
            committer.commit(CompletedChunk.fileEnd(seq++, fileIdx, csvFile));
            continue;
          }
          ChunkLog headerLog = logCtx.newChunkLog();
          CompiledTmcf.BoundTmcf bound =
              compiledTmcf.bindToHeader(header.headerMap, csvFile.getPath(), delimiter, headerLog);
          if (bound == null) {
            committer.commit(CompletedChunk.headerFailure(seq++, fileIdx, csvFile, headerLog));
            return;
          }
          committer.commit(CompletedChunk.fileStart(seq++, fileIdx, csvFile, headerLog));

          CsvChunkSplitter.CsvChunk chunk;
          while ((chunk = splitter.nextChunk(fileIdx, seq)) != null) {
            CompletedChunk done =
                processCsvBodyChunk(
                    seq++,
                    fileIdx,
                    csvFile,
                    bound,
                    chunk,
                    effectiveChunkBytes,
                    entityCount,
                    estOutputHint,
                    cancelled);
            committer.commit(done);
          }
          committer.commit(CompletedChunk.fileEnd(seq++, fileIdx, csvFile));
        } catch (Processor.DCTooManyFailuresException | InterruptedException ex) {
          throw ex;
        } catch (Exception ex) {
          ex.printStackTrace();
          throw new Processor.DCTooManyFailuresException("Fatal error processing CSVs!");
        }
      }
    } finally {
      committer.closeQuietly();
    }
  }

  private void processTablesParallel(CompiledTmcf compiledTmcf, List<File> csvFiles)
      throws IOException, Processor.DCTooManyFailuresException, InterruptedException {
    char delimiter = args.fileGroup.delimiter();
    int entityCount = Math.max(1, compiledTmcf.getEntityCount());
    long maxHeapBytes = Runtime.getRuntime().maxMemory();
    int effectiveChunkBytes = computeEffectiveChunkBytes(chunkBytes, entityCount, maxHeapBytes);
    int maxInFlight =
        computeMaxInFlightChunks(
            args.numThreads, maxHeapBytes, effectiveChunkBytes, Math.max(6, 6 * entityCount));
    long budgetBytes = computeInFlightByteBudget(maxHeapBytes);
    int totalBudgetUnits =
        (int) Math.max(4L, Math.min(Integer.MAX_VALUE / 2, budgetBytes / BYTE_BUDGET_UNIT_BYTES));
    int initialEstOutBytes =
        (int)
            Math.max(
                4096L,
                Math.min(32L * 1024L * 1024L, (long) effectiveChunkBytes * 4L * entityCount));
    AtomicInteger estOutputBytes = new AtomicInteger(initialEstOutBytes);
    AtomicInteger observedChunkUnits =
        new AtomicInteger(
            bytesToBudgetUnits((long) initialEstOutBytes + effectiveChunkBytes, totalBudgetUnits));

    Semaphore inFlightPermits = new Semaphore(maxInFlight);
    Semaphore byteBudget = new Semaphore(totalBudgetUnits);
    LinkedBlockingQueue<CompletedChunk> completedQueue = new LinkedBlockingQueue<>();
    AtomicBoolean cancelled = new AtomicBoolean(false);
    AtomicReference<Throwable> readerFailure = new AtomicReference<>();

    Thread readerThread =
        new Thread(
            () -> {
              List<Future<?>> submitted = new ArrayList<>();
              long seq = 0;
              try {
                for (int fileIdx = 0; fileIdx < csvFiles.size() && !cancelled.get(); fileIdx++) {
                  File csvFile = csvFiles.get(fileIdx);
                  logger.info("Checking CSV " + csvFile.getPath());
                  try (CsvChunkSplitter splitter =
                      new CsvChunkSplitter(csvFile, delimiter, effectiveChunkBytes)) {
                    CsvChunkSplitter.HeaderResult header = splitter.readHeader();
                    if (header.requiresFallback) {
                      final long taskSeq = seq++;
                      final int fIdx = fileIdx;
                      final int reservedUnits =
                          Math.max(1, Math.min(totalBudgetUnits, observedChunkUnits.get()));
                      inFlightPermits.acquire();
                      boolean acquiredBytes = false;
                      try {
                        byteBudget.acquire(reservedUnits);
                        acquiredBytes = true;
                      } finally {
                        if (!acquiredBytes) {
                          inFlightPermits.release();
                        }
                      }
                      if (cancelled.get()) {
                        byteBudget.release(reservedUnits);
                        inFlightPermits.release();
                        break;
                      }
                      submitted.add(
                          execService.submit(
                              () ->
                                  runWorkerSafe(
                                      taskSeq,
                                      reservedUnits,
                                      cancelled,
                                      completedQueue,
                                      () ->
                                          processSequentialFallbackFile(
                                              taskSeq, fIdx, csvFile, compiledTmcf, cancelled))));
                      inFlightPermits.acquire();
                      if (cancelled.get()) {
                        inFlightPermits.release();
                        break;
                      }
                      completedQueue.put(CompletedChunk.fileEnd(seq++, fileIdx, csvFile));
                      continue;
                    }

                    ChunkLog headerLog = logCtx.newChunkLog();
                    CompiledTmcf.BoundTmcf bound =
                        compiledTmcf.bindToHeader(
                            header.headerMap, csvFile.getPath(), delimiter, headerLog);
                    if (bound == null) {
                      inFlightPermits.acquire();
                      if (cancelled.get()) {
                        inFlightPermits.release();
                        break;
                      }
                      completedQueue.put(
                          CompletedChunk.headerFailure(seq++, fileIdx, csvFile, headerLog));
                      break;
                    }

                    inFlightPermits.acquire();
                    if (cancelled.get()) {
                      inFlightPermits.release();
                      break;
                    }
                    completedQueue.put(
                        CompletedChunk.fileStart(seq++, fileIdx, csvFile, headerLog));

                    CsvChunkSplitter.CsvChunk chunk;
                    while (!cancelled.get() && (chunk = splitter.nextChunk(fileIdx, seq)) != null) {
                      final long taskSeq = seq++;
                      final int fIdx = fileIdx;
                      final CsvChunkSplitter.CsvChunk bodyChunk = chunk;
                      final int reservedUnits =
                          Math.max(1, Math.min(totalBudgetUnits, observedChunkUnits.get()));
                      final int outputHint = estOutputBytes.get();
                      inFlightPermits.acquire();
                      boolean acquiredBytes = false;
                      try {
                        byteBudget.acquire(reservedUnits);
                        acquiredBytes = true;
                      } finally {
                        if (!acquiredBytes) {
                          inFlightPermits.release();
                        }
                      }
                      if (cancelled.get()) {
                        byteBudget.release(reservedUnits);
                        inFlightPermits.release();
                        break;
                      }
                      submitted.add(
                          execService.submit(
                              () ->
                                  runWorkerSafe(
                                      taskSeq,
                                      reservedUnits,
                                      cancelled,
                                      completedQueue,
                                      () ->
                                          processCsvBodyChunk(
                                              taskSeq,
                                              fIdx,
                                              csvFile,
                                              bound,
                                              bodyChunk,
                                              effectiveChunkBytes,
                                              entityCount,
                                              outputHint,
                                              cancelled))));
                      // Periodically prune completed futures so the list stays small on huge files.
                      if (submitted.size() >= maxInFlight * 2) {
                        submitted.removeIf(Future::isDone);
                      }
                    }

                    if (!cancelled.get()) {
                      inFlightPermits.acquire();
                      if (cancelled.get()) {
                        inFlightPermits.release();
                        break;
                      }
                      completedQueue.put(CompletedChunk.fileEnd(seq++, fileIdx, csvFile));
                    }
                  }
                }
                completedQueue.put(CompletedChunk.pipelineEof(seq));
              } catch (InterruptedException e) {
                if (!cancelled.get()) {
                  readerFailure.compareAndSet(null, e);
                  cancelled.set(true);
                  completedQueue.offer(CompletedChunk.pipelineEof(seq));
                }
                Thread.currentThread().interrupt();
              } catch (Throwable t) {
                readerFailure.compareAndSet(null, t);
                cancelled.set(true);
                completedQueue.offer(CompletedChunk.pipelineEof(seq));
              } finally {
                if (cancelled.get()) {
                  for (Future<?> f : submitted) {
                    f.cancel(false);
                  }
                }
                // Wait for any already-running worker tasks to finish so no stragglers remain.
                for (Future<?> f : submitted) {
                  if (!f.isCancelled()) {
                    try {
                      f.get();
                    } catch (InterruptedException ie) {
                      Thread.currentThread().interrupt();
                    } catch (ExecutionException | RuntimeException ignored) {
                      // Worker exceptions are already reported via completedQueue.
                    }
                  }
                }
              }
            },
            "dc-csv-reader");
    readerThread.setDaemon(true);
    readerThread.start();

    CommitterState committer = new CommitterState();
    HashMap<Long, CompletedChunk> reorderBuffer = new HashMap<>(maxInFlight * 2);
    long nextExpectedSeq = 0;
    long totalSeqCount = -1L;
    boolean hasObservedChunk = false;

    try {
      while (totalSeqCount < 0 || nextExpectedSeq < totalSeqCount) {
        CompletedChunk item = completedQueue.take();
        if (item.kind == ChunkKind.PIPELINE_EOF) {
          Throwable rf = readerFailure.get();
          if (rf != null) {
            throw wrapWorkerError(rf);
          }
          totalSeqCount = item.seq;
        } else if (item.error != null) {
          cancelled.set(true);
          if (item.reservedByteUnits > 0) {
            byteBudget.release(item.reservedByteUnits);
          }
          inFlightPermits.release();
          throw wrapWorkerError(item.error);
        } else {
          reorderBuffer.put(item.seq, item);
        }

        while (reorderBuffer.containsKey(nextExpectedSeq)) {
          CompletedChunk next = reorderBuffer.remove(nextExpectedSeq++);
          try {
            committer.commit(next);
            if (next.kind == ChunkKind.DATA
                && next.inputBytes >= Math.max(1, effectiveChunkBytes / 4)) {
              int outBytes =
                  (next.successBytes != null ? next.successBytes.length() : 0)
                      + (next.failureBytes != null ? next.failureBytes.length() : 0);
              if (outBytes > 0) {
                long projectedOut =
                    Math.max(
                        (long) outBytes,
                        ((long) outBytes * effectiveChunkBytes) / Math.max(1, next.inputBytes));
                int hintedBuf =
                    (int)
                        Math.max(
                            4096L,
                            Math.min(
                                32L * 1024L * 1024L, projectedOut + (projectedOut >>> 3) + 4096L));
                // Account for serialized output buffer + ~25% ChunkStats overhead + input bytes.
                long totalRetained = projectedOut + (projectedOut >>> 2) + effectiveChunkBytes;
                int nextUnits = bytesToBudgetUnits(totalRetained, totalBudgetUnits);
                if (!hasObservedChunk) {
                  hasObservedChunk = true;
                  estOutputBytes.set(hintedBuf);
                  observedChunkUnits.set(nextUnits);
                } else {
                  int prevBuf = estOutputBytes.get();
                  estOutputBytes.set((int) (((long) prevBuf * 3L + hintedBuf) / 4L));
                  int prevUnits = observedChunkUnits.get();
                  observedChunkUnits.set(Math.max(1, (prevUnits * 3 + nextUnits) / 4));
                }
              }
            }
          } finally {
            if (next.reservedByteUnits > 0) {
              byteBudget.release(next.reservedByteUnits);
            }
            inFlightPermits.release();
          }
        }
      }
    } catch (Throwable t) {
      cancelled.set(true);
      readerThread.interrupt();
      if (t instanceof Processor.DCTooManyFailuresException) {
        throw (Processor.DCTooManyFailuresException) t;
      }
      if (t instanceof InterruptedException) {
        throw (InterruptedException) t;
      }
      if (t instanceof IOException) {
        throw (IOException) t;
      }
      if (t instanceof RuntimeException) {
        throw (RuntimeException) t;
      }
      throw new RuntimeException(t);
    } finally {
      cancelled.set(true);
      readerThread.interrupt();
      boolean interrupted = false;
      while (true) {
        try {
          readerThread.join();
          break;
        } catch (InterruptedException ie) {
          interrupted = true;
        }
      }
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
      committer.closeQuietly();
    }
  }

  private static Processor.DCTooManyFailuresException wrapWorkerError(Throwable t)
      throws InterruptedException {
    if (t instanceof Processor.DCTooManyFailuresException) {
      return (Processor.DCTooManyFailuresException) t;
    }
    if (t instanceof InterruptedException) {
      throw (InterruptedException) t;
    }
    t.printStackTrace();
    return new Processor.DCTooManyFailuresException("Fatal error processing CSVs!");
  }

  @FunctionalInterface
  private interface ChunkWork {
    CompletedChunk run() throws Exception;
  }

  private static void runWorkerSafe(
      long seq,
      int reservedByteUnits,
      AtomicBoolean cancelled,
      LinkedBlockingQueue<CompletedChunk> completedQueue,
      ChunkWork work) {
    if (cancelled.get()) {
      CompletedChunk c = CompletedChunk.cancelled(seq);
      c.reservedByteUnits = reservedByteUnits;
      completedQueue.offer(c);
      return;
    }
    try {
      CompletedChunk done = work.run();
      done.reservedByteUnits = reservedByteUnits;
      completedQueue.put(done);
    } catch (Throwable t) {
      cancelled.set(true);
      CompletedChunk err = CompletedChunk.error(seq, t);
      err.reservedByteUnits = reservedByteUnits;
      completedQueue.offer(err);
    }
  }

  private CompletedChunk processCsvBodyChunk(
      long seq,
      int fileIndex,
      File csvFile,
      CompiledTmcf.BoundTmcf bound,
      CsvChunkSplitter.CsvChunk chunk,
      int effectiveChunkBytes,
      int entityCount,
      int estOutputHint,
      AtomicBoolean cancelled)
      throws IOException, InterruptedException {
    ChunkLog chunkLog = logCtx.newChunkLog();
    int estBytes;
    if (chunk.length >= effectiveChunkBytes / 2) {
      estBytes = Math.max(4096, Math.min(estOutputHint, 32 * 1024 * 1024));
    } else {
      estBytes =
          (int)
              Math.max(
                  4096L,
                  Math.min(
                      (long) chunk.length * 4L * Math.max(1, entityCount), 32L * 1024L * 1024L));
    }
    try (TmcfCsvParser parser =
        TmcfCsvParser.initForChunk(
            bound, chunk.data, chunk.length, chunk.startingLineNumber, chunkLog)) {
      return processParserRows(
          parser,
          bound.getCsvFileName(),
          seq,
          fileIndex,
          csvFile,
          chunkLog,
          chunk.length,
          estBytes,
          cancelled);
    }
  }

  private CompletedChunk processSequentialFallbackFile(
      long seq, int fileIndex, File csvFile, CompiledTmcf compiledTmcf, AtomicBoolean cancelled)
      throws IOException, InterruptedException {
    ChunkLog chunkLog = logCtx.newChunkLog();
    try (TmcfCsvParser parser =
        TmcfCsvParser.init(compiledTmcf, csvFile.getPath(), args.fileGroup.delimiter(), chunkLog)) {
      if (parser == null) {
        return CompletedChunk.headerFailure(seq, fileIndex, csvFile, chunkLog);
      }
      return processParserRows(
          parser, csvFile.getName(), seq, fileIndex, csvFile, chunkLog, 0, 16 * 1024, cancelled);
    }
  }

  private CompletedChunk processParserRows(
      TmcfCsvParser parser,
      String csvFileName,
      long seq,
      int fileIndex,
      File csvFile,
      ChunkLog chunkLog,
      int inputBytes,
      int estOutputBytes,
      AtomicBoolean cancelled)
      throws IOException, InterruptedException {
    StatsBridge.ChunkAccumulator chunkStats = statsBridge.newChunkAccumulator();
    McfTextWriter.ChunkByteBuffer successBuf = null;
    BufferedWriter successWriter = null;
    McfTextWriter.ChunkByteBuffer failureBuf = null;
    BufferedWriter failureWriter = null;
    if (args.outputFiles != null) {
      successBuf = new McfTextWriter.ChunkByteBuffer(estOutputBytes);
      successWriter =
          new BufferedWriter(
              new OutputStreamWriter(successBuf, DEFAULT_CHARSET), WORKER_WRITER_BUFFER_CHARS);
    }

    Map<McfStatVarObsSeries.Key, McfStatVarObsSeries.Builder> chunkGroupedObs =
        args.generateOptimizedGraph ? new HashMap<>() : null;
    ArrayList<DeferredSvCheck> deferredSvChecks = null;
    long rowsProcessed = 0;
    boolean hasAnyRowInNoneMode = false;

    Mcf.McfGraph g;
    while ((g = parser.parseNextRow()) != null) {
      if ((rowsProcessed & (CANCEL_CHECK_INTERVAL - 1)) == 0 && cancelled.get()) {
        return CompletedChunk.cancelled(seq);
      }
      long rowLineNumber = parser.getCurrentLineNumber();
      Mcf.McfGraph mutated = mutateRowGraph(g, chunkLog);

      if (existenceChecker != null) {
        existenceChecker.addComplexValueNodes(mutated);
      }

      boolean wasMutated = (mutated != g);
      boolean mcfSuccess;
      Mcf.McfGraph svSubgraph = null;
      if (statVarState != null && hasStatVarNode(mutated)) {
        // Defer StatisticalVariable nodes to the ordered committer so StatVarState sees them in
        // exact deterministic input order (identical to -n=1).
        Mcf.McfGraph.Builder svBuilder = Mcf.McfGraph.newBuilder().setType(mutated.getType());
        Mcf.McfGraph.Builder nonSvBuilder = Mcf.McfGraph.newBuilder().setType(mutated.getType());
        for (Map.Entry<String, Mcf.McfGraph.PropertyValues> entry :
            mutated.getNodesMap().entrySet()) {
          if (isStatVarNode(entry.getValue())) {
            svBuilder.putNodes(entry.getKey(), entry.getValue());
          } else {
            nonSvBuilder.putNodes(entry.getKey(), entry.getValue());
          }
        }
        svSubgraph = svBuilder.build();
        Mcf.McfGraph nonSvGraph = nonSvBuilder.build();
        mcfSuccess =
            nonSvGraph.getNodesCount() == 0 || checkRowGraph(nonSvGraph, wasMutated, chunkLog);
      } else {
        mcfSuccess = checkRowGraph(mutated, wasMutated, chunkLog);
      }

      Mcf.McfGraph finalGraph;
      if (args.resolutionMode != Args.ResolutionMode.NONE) {
        McfResolver resolver = new McfResolver(mutated, args.verbose, idResolver, chunkLog);
        resolver.resolve();
        finalGraph = resolver.resolvedGraph();
        if (args.outputFiles != null) {
          if (finalGraph.getNodesCount() > 0) {
            formatGraph(successWriter, finalGraph);
          }
          Mcf.McfGraph failed = resolver.failedGraph();
          if (failed.getNodesCount() > 0) {
            if (failureBuf == null) {
              failureBuf = new McfTextWriter.ChunkByteBuffer(4096);
              failureWriter =
                  new BufferedWriter(
                      new OutputStreamWriter(failureBuf, DEFAULT_CHARSET),
                      WORKER_WRITER_BUFFER_CHARS);
            }
            formatGraph(failureWriter, failed);
          }
        }
      } else {
        finalGraph = mutated;
        if (args.outputFiles != null) {
          hasAnyRowInNoneMode = true;
          if (finalGraph.getNodesCount() > 0) {
            formatGraph(successWriter, finalGraph);
          }
        }
      }

      int nodeCount = finalGraph.getNodesCount();
      int pvCount = 0;
      if (nodeCount > 0) {
        for (Mcf.McfGraph.PropertyValues pvs : finalGraph.getNodesMap().values()) {
          pvCount += pvs.getPvsCount();
        }
      }
      int rowIndex = (int) rowsProcessed;
      chunkStats.addRow(finalGraph, csvFileName, rowLineNumber, mcfSuccess, nodeCount, pvCount);
      if (svSubgraph != null) {
        if (deferredSvChecks == null) {
          deferredSvChecks = new ArrayList<>();
        }
        deferredSvChecks.add(
            new DeferredSvCheck(rowIndex, svSubgraph, mcfSuccess, nodeCount, pvCount));
      }
      rowsProcessed++;

      if (chunkGroupedObs != null) {
        accumulateOptimizedObs(finalGraph, chunkGroupedObs);
      }
      if (chunkLog.hasTooManyFailures()) {
        break;
      }
    }

    if (successWriter != null) {
      successWriter.flush();
    }
    if (failureWriter != null) {
      failureWriter.flush();
    }

    return CompletedChunk.data(
        seq,
        fileIndex,
        csvFile,
        chunkLog,
        chunkStats,
        successBuf,
        failureBuf,
        hasAnyRowInNoneMode,
        rowsProcessed,
        inputBytes,
        chunkGroupedObs,
        deferredSvChecks);
  }

  private static boolean hasStatVarNode(Mcf.McfGraph graph) {
    for (Mcf.McfGraph.PropertyValues pvs : graph.getNodesMap().values()) {
      if (isStatVarNode(pvs)) {
        return true;
      }
    }
    return false;
  }

  private static boolean isStatVarNode(Mcf.McfGraph.PropertyValues pvs) {
    Mcf.McfGraph.Values types = pvs.getPvsOrDefault(Vocabulary.TYPE_OF, null);
    if (types == null) {
      return false;
    }
    for (int i = 0; i < types.getTypedValuesCount(); i++) {
      if (Vocabulary.STAT_VAR_TYPE.equals(
          McfUtil.stripNamespace(types.getTypedValues(i).getValue()))) {
        return true;
      }
    }
    return false;
  }

  private void accumulateOptimizedObs(
      Mcf.McfGraph graph,
      Map<McfStatVarObsSeries.Key, McfStatVarObsSeries.Builder> groupedObservations) {
    for (Map.Entry<String, Mcf.McfGraph.PropertyValues> entry : graph.getNodesMap().entrySet()) {
      Mcf.McfGraph.PropertyValues pv = entry.getValue();
      if (GraphUtils.isObservation(pv)) {
        try {
          McfStatVarObsSeries svo =
              GraphUtils.convertMcfGraphToMcfStatVarObsSeries(entry.getKey(), pv);
          McfStatVarObsSeries.Key key = svo.getKey();
          groupedObservations
              .computeIfAbsent(key, k -> McfStatVarObsSeries.newBuilder().setKey(k))
              .addAllSvObsList(svo.getSvObsListList());
        } catch (IllegalArgumentException e) {
          logger.warn("Skipping invalid observation: " + e.getMessage());
        }
      }
    }
  }

  // ---- FULL resolution Pass 1 (parallelized across chunks) ----

  void lookupExternalIdsFromTables(
      CompiledTmcf dummyCompiledTmcf, List<File> csvFiles, LogWrapper dummyLog)
      throws IOException, Processor.DCTooManyFailuresException, InterruptedException {
    if (csvFiles.isEmpty()) {
      return;
    }
    char delimiter = args.fileGroup.delimiter();
    if (args.numThreads <= 1) {
      for (File csvFile : csvFiles) {
        if (args.verbose) {
          logger.info("Reading external IDs from CSV " + csvFile.getPath());
        }
        try (TmcfCsvParser parser =
            TmcfCsvParser.init(dummyCompiledTmcf, csvFile.getPath(), delimiter, dummyLog)) {
          if (parser == null) continue;
          Mcf.McfGraph g;
          while ((g = parser.parseNextRow()) != null) {
            for (Mcf.McfGraph.PropertyValues node : g.getNodesMap().values()) {
              if (McfUtil.isResolvableType(node)) {
                idResolver.submitNode(node);
              }
            }
            if (!dummyLog.trackStatus(1, "rows processed")) {
              System.err.println("Too Many Errors ::\n" + dummyLog.dumpLog());
              throw new Processor.DCTooManyFailuresException("encountered too many failures");
            }
          }
        }
      }
      return;
    }

    int entityCount = Math.max(1, dummyCompiledTmcf.getEntityCount());
    long maxHeapBytes = Runtime.getRuntime().maxMemory();
    int effectiveChunkBytes = computeEffectiveChunkBytes(chunkBytes, entityCount, maxHeapBytes);
    int maxInFlight =
        computeMaxInFlightChunks(
            args.numThreads, maxHeapBytes, effectiveChunkBytes, Math.max(6, 6 * entityCount));
    Semaphore inFlightPermits = new Semaphore(maxInFlight);
    AtomicBoolean cancelled = new AtomicBoolean(false);
    AtomicReference<Throwable> firstError = new AtomicReference<>();
    List<Future<?>> futures = new ArrayList<>();

    try {
      for (int fileIdx = 0; fileIdx < csvFiles.size() && !cancelled.get(); fileIdx++) {
        File csvFile = csvFiles.get(fileIdx);
        if (args.verbose) {
          logger.info("Reading external IDs from CSV " + csvFile.getPath());
        }
        try (CsvChunkSplitter splitter =
            new CsvChunkSplitter(csvFile, delimiter, effectiveChunkBytes)) {
          CsvChunkSplitter.HeaderResult header = splitter.readHeader();
          if (header.requiresFallback) {
            inFlightPermits.acquire();
            futures.add(
                execService.submit(
                    () -> {
                      try {
                        if (cancelled.get()) return;
                        try (TmcfCsvParser parser =
                            TmcfCsvParser.init(
                                dummyCompiledTmcf, csvFile.getPath(), delimiter, dummyLog)) {
                          if (parser == null) return;
                          lookupExternalIdsFromParser(parser, dummyLog, cancelled);
                        }
                      } catch (Throwable t) {
                        firstError.compareAndSet(null, t);
                        cancelled.set(true);
                      } finally {
                        inFlightPermits.release();
                      }
                    }));
            continue;
          }
          CompiledTmcf.BoundTmcf bound =
              dummyCompiledTmcf.bindToHeader(
                  header.headerMap, csvFile.getPath(), delimiter, dummyLog);
          if (bound == null) {
            continue;
          }
          CsvChunkSplitter.CsvChunk chunk;
          long seq = 0;
          while (!cancelled.get() && (chunk = splitter.nextChunk(fileIdx, seq++)) != null) {
            final CsvChunkSplitter.CsvChunk bodyChunk = chunk;
            inFlightPermits.acquire();
            if (cancelled.get()) {
              inFlightPermits.release();
              break;
            }
            futures.add(
                execService.submit(
                    () -> {
                      try {
                        if (cancelled.get()) return;
                        ChunkLog chunkDummyLog = dummyLog.newChunkLog();
                        try (TmcfCsvParser parser =
                            TmcfCsvParser.initForChunk(
                                bound,
                                bodyChunk.data,
                                bodyChunk.length,
                                bodyChunk.startingLineNumber,
                                chunkDummyLog)) {
                          lookupExternalIdsFromParser(parser, dummyLog, cancelled);
                        }
                        dummyLog.mergeChunk(chunkDummyLog);
                      } catch (Throwable t) {
                        firstError.compareAndSet(null, t);
                        cancelled.set(true);
                      } finally {
                        inFlightPermits.release();
                      }
                    }));
            if (futures.size() >= maxInFlight * 2) {
              futures.removeIf(Future::isDone);
            }
          }
        }
      }

      for (Future<?> f : futures) {
        try {
          f.get();
        } catch (ExecutionException ex) {
          firstError.compareAndSet(null, ex.getCause());
        }
      }
      Throwable err = firstError.get();
      if (err != null) {
        if (err instanceof Processor.DCTooManyFailuresException) {
          throw (Processor.DCTooManyFailuresException) err;
        }
        if (err instanceof InterruptedException) {
          throw (InterruptedException) err;
        }
        err.printStackTrace();
        throw new Processor.DCTooManyFailuresException("Fatal error during resolution!");
      }
    } finally {
      cancelled.set(true);
      for (Future<?> f : futures) {
        f.cancel(false);
      }
    }
  }

  private void lookupExternalIdsFromParser(
      TmcfCsvParser parser, LogWrapper dummyLog, AtomicBoolean cancelled)
      throws IOException, InterruptedException, Processor.DCTooManyFailuresException {
    Mcf.McfGraph g;
    long rowsInBatch = 0;
    while (!cancelled.get() && (g = parser.parseNextRow()) != null) {
      for (Mcf.McfGraph.PropertyValues node : g.getNodesMap().values()) {
        if (McfUtil.isResolvableType(node)) {
          idResolver.submitNode(node);
        }
      }
      rowsInBatch++;
      if ((rowsInBatch & 255) == 0) {
        if (!dummyLog.trackStatus(rowsInBatch, "rows processed")) {
          System.err.println("Too Many Errors ::\n" + dummyLog.dumpLog());
          throw new Processor.DCTooManyFailuresException("encountered too many failures");
        }
        rowsInBatch = 0;
      }
    }
    if (rowsInBatch > 0 && !dummyLog.trackStatus(rowsInBatch, "rows processed")) {
      System.err.println("Too Many Errors ::\n" + dummyLog.dumpLog());
      throw new Processor.DCTooManyFailuresException("encountered too many failures");
    }
  }

  // ---- Ordered Committer state (single-threaded) ----

  private final class CommitterState {
    private int currentFileIndex = -1;
    private File currentCsvFile = null;
    private WriterPair currentWriterPair = null;
    private long fileRowSuccesses = 0;
    private long fileNodeSuccesses = 0;
    private long filePvSuccesses = 0;
    private long fileRowsProcessed = 0;
    private Map<McfStatVarObsSeries.Key, McfStatVarObsSeries.Builder> fileGroupedObs = null;

    void commit(CompletedChunk done)
        throws IOException, Processor.DCTooManyFailuresException, InterruptedException {
      if (done.kind == ChunkKind.CANCELLED) {
        return;
      }
      if (done.kind == ChunkKind.HEADER_FAILURE) {
        if (done.chunkLog != null) {
          logCtx.mergeChunk(done.chunkLog);
        }
        throw new Processor.DCTooManyFailuresException(
            "processTables encountered too many failures");
      }
      if (done.kind == ChunkKind.FILE_START) {
        openFileIfNeeded(done.fileIndex, done.csvFile);
        if (done.chunkLog != null) {
          logCtx.mergeChunk(done.chunkLog);
        }
        return;
      }
      if (done.kind == ChunkKind.FILE_END) {
        openFileIfNeeded(done.fileIndex, done.csvFile);
        finishCurrentFile();
        return;
      }

      // DATA chunk
      openFileIfNeeded(done.fileIndex, done.csvFile);
      if (done.chunkLog != null) {
        logCtx.mergeChunk(done.chunkLog);
      }
      if (done.deferredSvChecks != null) {
        for (int i = 0; i < done.deferredSvChecks.size(); i++) {
          DeferredSvCheck d = done.deferredSvChecks.get(i);
          boolean svOk = checkRowGraph(d.svGraph, /* wasMutated= */ true, logCtx);
          if (!svOk) {
            done.chunkStats.markRowFailed(d.rowIndex, d.nonSvSuccess, d.nodeCount, d.pvCount);
          }
        }
      }

      if (args.outputFiles != null && currentWriterPair != null) {
        if (done.hasAnyRowInNoneMode) {
          currentWriterPair.ensureSuccessOpened();
        }
        if (done.successBytes != null && done.successBytes.length() > 0) {
          currentWriterPair.writeSuccessBytes(
              done.successBytes.rawBuf(), done.successBytes.length());
        }
        if (done.failureBytes != null && done.failureBytes.length() > 0) {
          currentWriterPair.writeFailureBytes(
              done.failureBytes.rawBuf(), done.failureBytes.length());
        }
      }

      StatsBridge.RowSuccessCounts counts = statsBridge.commitChunk(done.chunkStats, logCtx);
      fileRowSuccesses += counts.rows;
      fileNodeSuccesses += counts.nodes;
      filePvSuccesses += counts.pvs;
      fileRowsProcessed += done.rowsProcessed;

      if (args.generateOptimizedGraph && done.groupedObs != null && !done.groupedObs.isEmpty()) {
        if (fileGroupedObs == null) {
          fileGroupedObs = new HashMap<>();
        }
        for (Map.Entry<McfStatVarObsSeries.Key, McfStatVarObsSeries.Builder> entry :
            done.groupedObs.entrySet()) {
          fileGroupedObs
              .computeIfAbsent(entry.getKey(), k -> McfStatVarObsSeries.newBuilder().setKey(k))
              .addAllSvObsList(entry.getValue().getSvObsListList());
        }
      }

      if (done.rowsProcessed > 0) {
        if (!logCtx.trackStatus(done.rowsProcessed, "rows processed")) {
          throw new Processor.DCTooManyFailuresException("encountered too many failures");
        }
      } else if (logCtx.hasTooManyFailures()) {
        if (!logCtx.trackStatus(0, "rows processed")) {
          throw new Processor.DCTooManyFailuresException("encountered too many failures");
        }
      }
    }

    private void openFileIfNeeded(int fileIndex, File csvFile) throws IOException {
      if (currentFileIndex == fileIndex) {
        return;
      }
      if (currentWriterPair != null) {
        currentWriterPair.close();
        currentWriterPair = null;
      }
      currentFileIndex = fileIndex;
      currentCsvFile = csvFile;
      fileRowSuccesses = 0;
      fileNodeSuccesses = 0;
      filePvSuccesses = 0;
      fileRowsProcessed = 0;
      fileGroupedObs = args.generateOptimizedGraph ? new HashMap<>() : null;
      if (args.outputFiles != null) {
        currentWriterPair =
            new WriterPair(
                args,
                Args.OutputFileType.TABLE_MCF_NODES,
                Args.OutputFileType.FAILED_TABLE_MCF_NODES,
                csvFile);
      }
    }

    private void finishCurrentFile() throws IOException {
      if (args.generateOptimizedGraph && currentCsvFile != null) {
        String filePath =
            Paths.get(
                    args.outputDir.toString(),
                    FilenameUtils.removeExtension(currentCsvFile.getName()) + "_optimized_graph.pb")
                .toString();
        logger.info("Writing optimized graph file to {}", filePath);
        try (FileOutputStream output = new FileOutputStream(filePath);
            BufferedOutputStream outStream =
                new BufferedOutputStream(output, WriterPair.OUTPUT_BUFFER_BYTES)) {
          if (fileGroupedObs != null) {
            for (McfStatVarObsSeries.Builder builder : fileGroupedObs.values()) {
              McfOptimizedGraph graph =
                  McfOptimizedGraph.newBuilder().setSvObsSeries(builder.build()).build();
              graph.writeDelimitedTo(outStream);
            }
          }
        } catch (IOException e) {
          e.printStackTrace();
        }
      }
      totalRowSuccesses += fileRowSuccesses;
      totalNodeSuccesses += fileNodeSuccesses;
      totalPvSuccesses += filePvSuccesses;
      completedAnyCsv = true;
      if (currentCsvFile != null) {
        logger.info(
            "Checked "
                + (args.resolutionMode != Args.ResolutionMode.NONE ? "and Resolved " : "")
                + "CSV {} ({} rows, {} nodes)",
            currentCsvFile.getName(),
            fileRowsProcessed,
            fileNodeSuccesses);
      }
      if (currentWriterPair != null) {
        currentWriterPair.close();
        currentWriterPair = null;
      }
      fileGroupedObs = null;
      currentFileIndex = -1;
      currentCsvFile = null;
    }

    void closeQuietly() {
      if (currentWriterPair != null) {
        try {
          currentWriterPair.close();
        } catch (IOException ignored) {
          // Best-effort cleanup on abort.
        } finally {
          currentWriterPair = null;
        }
      }
    }
  }

  private enum ChunkKind {
    FILE_START,
    DATA,
    FILE_END,
    HEADER_FAILURE,
    CANCELLED,
    PIPELINE_EOF,
    ERROR
  }

  private static final class DeferredSvCheck {
    final int rowIndex;
    final Mcf.McfGraph svGraph;
    final boolean nonSvSuccess;
    final int nodeCount;
    final int pvCount;

    DeferredSvCheck(
        int rowIndex, Mcf.McfGraph svGraph, boolean nonSvSuccess, int nodeCount, int pvCount) {
      this.rowIndex = rowIndex;
      this.svGraph = svGraph;
      this.nonSvSuccess = nonSvSuccess;
      this.nodeCount = nodeCount;
      this.pvCount = pvCount;
    }
  }

  private static final class CompletedChunk {
    final ChunkKind kind;
    final long seq;
    final int fileIndex;
    final File csvFile;
    final ChunkLog chunkLog;
    final StatsBridge.ChunkAccumulator chunkStats;
    final McfTextWriter.ChunkByteBuffer successBytes;
    final McfTextWriter.ChunkByteBuffer failureBytes;
    final boolean hasAnyRowInNoneMode;
    final long rowsProcessed;
    final int inputBytes;
    final Map<McfStatVarObsSeries.Key, McfStatVarObsSeries.Builder> groupedObs;
    final List<DeferredSvCheck> deferredSvChecks;
    final Throwable error;
    int reservedByteUnits;

    private CompletedChunk(
        ChunkKind kind,
        long seq,
        int fileIndex,
        File csvFile,
        ChunkLog chunkLog,
        StatsBridge.ChunkAccumulator chunkStats,
        McfTextWriter.ChunkByteBuffer successBytes,
        McfTextWriter.ChunkByteBuffer failureBytes,
        boolean hasAnyRowInNoneMode,
        long rowsProcessed,
        int inputBytes,
        Map<McfStatVarObsSeries.Key, McfStatVarObsSeries.Builder> groupedObs,
        List<DeferredSvCheck> deferredSvChecks,
        Throwable error) {
      this.kind = kind;
      this.seq = seq;
      this.fileIndex = fileIndex;
      this.csvFile = csvFile;
      this.chunkLog = chunkLog;
      this.chunkStats = chunkStats;
      this.successBytes = successBytes;
      this.failureBytes = failureBytes;
      this.hasAnyRowInNoneMode = hasAnyRowInNoneMode;
      this.rowsProcessed = rowsProcessed;
      this.inputBytes = inputBytes;
      this.groupedObs = groupedObs;
      this.deferredSvChecks = deferredSvChecks;
      this.error = error;
    }

    static CompletedChunk fileStart(long seq, int fileIndex, File csvFile, ChunkLog headerLog) {
      return new CompletedChunk(
          ChunkKind.FILE_START,
          seq,
          fileIndex,
          csvFile,
          headerLog,
          null,
          null,
          null,
          false,
          0,
          0,
          null,
          null,
          null);
    }

    static CompletedChunk fileEnd(long seq, int fileIndex, File csvFile) {
      return new CompletedChunk(
          ChunkKind.FILE_END,
          seq,
          fileIndex,
          csvFile,
          null,
          null,
          null,
          null,
          false,
          0,
          0,
          null,
          null,
          null);
    }

    static CompletedChunk headerFailure(long seq, int fileIndex, File csvFile, ChunkLog headerLog) {
      return new CompletedChunk(
          ChunkKind.HEADER_FAILURE,
          seq,
          fileIndex,
          csvFile,
          headerLog,
          null,
          null,
          null,
          false,
          0,
          0,
          null,
          null,
          null);
    }

    static CompletedChunk data(
        long seq,
        int fileIndex,
        File csvFile,
        ChunkLog chunkLog,
        StatsBridge.ChunkAccumulator chunkStats,
        McfTextWriter.ChunkByteBuffer successBytes,
        McfTextWriter.ChunkByteBuffer failureBytes,
        boolean hasAnyRowInNoneMode,
        long rowsProcessed,
        int inputBytes,
        Map<McfStatVarObsSeries.Key, McfStatVarObsSeries.Builder> groupedObs,
        List<DeferredSvCheck> deferredSvChecks) {
      return new CompletedChunk(
          ChunkKind.DATA,
          seq,
          fileIndex,
          csvFile,
          chunkLog,
          chunkStats,
          successBytes,
          failureBytes,
          hasAnyRowInNoneMode,
          rowsProcessed,
          inputBytes,
          groupedObs,
          deferredSvChecks,
          null);
    }

    static CompletedChunk cancelled(long seq) {
      return new CompletedChunk(
          ChunkKind.CANCELLED,
          seq,
          -1,
          null,
          null,
          null,
          null,
          null,
          false,
          0,
          0,
          null,
          null,
          null);
    }

    static CompletedChunk pipelineEof(long totalSeqCount) {
      return new CompletedChunk(
          ChunkKind.PIPELINE_EOF,
          totalSeqCount,
          -1,
          null,
          null,
          null,
          null,
          null,
          false,
          0,
          0,
          null,
          null,
          null);
    }

    static CompletedChunk error(long seq, Throwable t) {
      return new CompletedChunk(
          ChunkKind.ERROR, seq, -1, null, null, null, null, null, false, 0, 0, null, null, t);
    }
  }
}
