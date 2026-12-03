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

import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.datacommons.proto.LogLocation;
import org.datacommons.proto.Mcf;
import org.datacommons.util.ChunkLog;
import org.datacommons.util.ExistenceChecker;
import org.datacommons.util.ExternalIdResolver;
import org.datacommons.util.LogWrapper;
import org.datacommons.util.McfChecker;
import org.datacommons.util.McfMutator;
import org.datacommons.util.McfParser;
import org.datacommons.util.McfResolver;
import org.datacommons.util.McfUtil;
import org.datacommons.util.StatVarState;
import org.datacommons.util.Vocabulary;

/**
 * Parallel and bounded-memory processor for standalone instance {@code .mcf} inputs.
 *
 * <p>Handles both small/medium {@code .mcf} inputs (total size {@code <=} threshold, default 64 MB)
 * via parallel chunk parse/mutate/check + streaming write, and large multi-file or giant
 * single-file {@code .mcf} inputs ({@code >} threshold) via a 2-pass bounded-memory streaming
 * architecture:
 *
 * <ul>
 *   <li><b>Pass 1 (parallel chunks):</b> parse + mutate, register local schema/StatVar/place
 *       graphs, log parse/mutate errors in exact order, and build a compact global index of {@code
 *       nodeId} occurrence counts and {@code l:} local-reference edges without retaining node
 *       protos.
 *   <li><b>Pass 2 (parallel chunks + ordered committer):</b> independent nodes (unique {@code
 *       nodeId}, no {@code l:} refs, not targeted by any {@code l:} ref) are checked, resolved,
 *       serialized off-thread, streamed directly to {@code instance_mcf_nodes.mcf}, and fed to
 *       {@link StatsBridge} in O(1) retained memory. Duplicate-ID and {@code l:}-linked nodes are
 *       incrementally merged in memory and resolved at the end (bypassing {@link McfResolver} for
 *       already-resolved duplicate nodes with no {@code l:} edges).
 * </ul>
 */
final class ParallelMcfProcessor {
  private static final Logger logger = LogManager.getLogger(ParallelMcfProcessor.class);
  static final long DEFAULT_STREAM_THRESHOLD_BYTES =
      Long.getLong("dc.import.mcfStreamThresholdBytes", 64L * 1024L * 1024L);
  private static final Charset DEFAULT_CHARSET = Charset.defaultCharset();
  private static final int WORKER_WRITER_BUFFER_CHARS = 32 * 1024;
  private static final int CHECK_BATCH_SIZE = 2000;
  private static final LogWrapper SILENT_LOG = new LogWrapper(null);

  private final Args args;
  private final ExecutorService execService;
  private final LogWrapper logCtx;
  private final ExistenceChecker existenceChecker;
  private final ExternalIdResolver idResolver;
  private final StatVarState statVarState;
  private final StatsBridge statsBridge;
  private final int chunkBytes;
  private final long streamThresholdBytes;

  // State carried between phases when using the in-memory path or streaming path.
  private long numMcfNodeSuccesses = 0;
  private boolean streamingActive = false;
  private List<File> streamedFiles = null;
  private Set<String> dependentNodeIds = null;
  private Set<String> nodesWithLocalRefs = null;
  private Set<String> referencedLocalIds = null;
  private List<Mcf.McfGraph.PropertyValues> resolvableNodesForFullMode = null;

  ParallelMcfProcessor(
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
        McfChunkSplitter.DEFAULT_CHUNK_BYTES,
        DEFAULT_STREAM_THRESHOLD_BYTES);
  }

  ParallelMcfProcessor(
      Args args,
      ExecutorService execService,
      LogWrapper logCtx,
      ExistenceChecker existenceChecker,
      ExternalIdResolver idResolver,
      StatVarState statVarState,
      StatsBridge statsBridge,
      int chunkBytes,
      long streamThresholdBytes) {
    this.args = args;
    this.execService = execService;
    this.logCtx = logCtx;
    this.existenceChecker = existenceChecker;
    this.idResolver = idResolver;
    this.statVarState = statVarState;
    this.statsBridge = statsBridge;
    this.chunkBytes = Math.max(1, chunkBytes);
    this.streamThresholdBytes = Math.max(0L, streamThresholdBytes);
  }

  long getNumMcfNodeSuccesses() {
    return numMcfNodeSuccesses;
  }

  boolean isStreamingActive() {
    return streamingActive;
  }

  static long totalFileSize(List<File> files) {
    long total = 0;
    for (File f : files) {
      total += f.length();
    }
    return total;
  }

  // ---- Mutator seam for fast-path wiring ----

  private Mcf.McfGraph mutateGraph(Mcf.McfGraph parsed, LogWrapper log) {
    return McfMutator.mutateIfNeeded(
        parsed, log, /* isBaseDc= */ true, /* generateFallbacks= */ false);
  }

  /**
   * Phase A entry point for {@code .mcf} instance files. Decides between in-memory parallel mode
   * and 2-pass bounded-memory streaming mode based on total {@code .mcf} byte size.
   *
   * @param mcfFiles list of instance {@code .mcf} files in CLI order
   * @param nodesOut populated only in in-memory mode (left empty in streaming mode)
   */
  void processInstanceMcfFiles(List<File> mcfFiles, List<Mcf.McfGraph> nodesOut)
      throws IOException, Processor.DCTooManyFailuresException, InterruptedException {
    if (mcfFiles == null || mcfFiles.isEmpty()) {
      return;
    }
    long totalBytes = totalFileSize(mcfFiles);
    if (totalBytes > streamThresholdBytes) {
      streamingActive = true;
      streamedFiles = mcfFiles;
      logger.info(
          "Using 2-pass bounded-memory streaming for {} MCF file(s) ({} bytes > threshold {})",
          mcfFiles.size(),
          totalBytes,
          streamThresholdBytes);
      runStreamingPass1(mcfFiles);
    } else {
      streamingActive = false;
      runInMemoryLoadAndMutate(mcfFiles, nodesOut);
    }
  }

  /**
   * Phase B (in-memory mode only): runs {@link McfChecker#check} in parallel across batches of
   * loaded instance nodes after all local graphs have been registered with {@link
   * ExistenceChecker}, then drains remote existence calls.
   */
  void checkInMemoryNodes(List<Mcf.McfGraph> nodes)
      throws IOException, InterruptedException, Processor.DCTooManyFailuresException {
    if (nodes.isEmpty()) {
      existenceChecker.drainRemoteCalls();
      return;
    }
    if (args.numThreads <= 1 || nodes.size() <= CHECK_BATCH_SIZE) {
      for (Mcf.McfGraph n : nodes) {
        if (McfChecker.check(n, existenceChecker, statVarState, logCtx)) {
          numMcfNodeSuccesses += n.getNodesCount();
        }
        if (!logCtx.trackStatus(n.getNodesCount(), "nodes checked")) {
          throw new Processor.DCTooManyFailuresException(
              "checkNodes encountered too many failures");
        }
      }
      existenceChecker.drainRemoteCalls();
      return;
    }

    int numBatches = (nodes.size() + CHECK_BATCH_SIZE - 1) / CHECK_BATCH_SIZE;
    List<Future<CheckBatchResult>> futures = new ArrayList<>(numBatches);
    AtomicBoolean cancelled = new AtomicBoolean(false);

    for (int start = 0; start < nodes.size(); start += CHECK_BATCH_SIZE) {
      final int s = start;
      final int e = Math.min(nodes.size(), start + CHECK_BATCH_SIZE);
      futures.add(
          execService.submit(
              () -> {
                ChunkLog chunkLog = logCtx.newChunkLog();
                long successes = 0;
                long checkedNodes = 0;
                for (int i = s; i < e && !cancelled.get(); i++) {
                  Mcf.McfGraph n = nodes.get(i);
                  if (McfChecker.check(n, existenceChecker, statVarState, chunkLog)) {
                    successes += n.getNodesCount();
                  }
                  checkedNodes += n.getNodesCount();
                  if (chunkLog.hasTooManyFailures()) {
                    break;
                  }
                }
                return new CheckBatchResult(chunkLog, successes, checkedNodes);
              }));
    }

    try {
      for (Future<CheckBatchResult> f : futures) {
        CheckBatchResult r;
        try {
          r = f.get();
        } catch (ExecutionException ex) {
          Throwable cause = ex.getCause();
          if (cause instanceof IOException) throw (IOException) cause;
          if (cause instanceof InterruptedException) throw (InterruptedException) cause;
          if (cause instanceof RuntimeException) throw (RuntimeException) cause;
          throw new RuntimeException(cause);
        }
        logCtx.mergeChunk(r.chunkLog);
        numMcfNodeSuccesses += r.successes;
        if (!logCtx.trackStatus(r.checkedNodes, "nodes checked")) {
          cancelled.set(true);
          throw new Processor.DCTooManyFailuresException(
              "checkNodes encountered too many failures");
        }
      }
    } finally {
      cancelled.set(true);
      for (Future<CheckBatchResult> f : futures) {
        f.cancel(false);
      }
    }
    existenceChecker.drainRemoteCalls();
  }

  /**
   * Phase C helper (streaming mode only): submits collected resolvable place nodes to {@link
   * ExternalIdResolver} in FULL mode after Pass 1 has registered all local graphs.
   */
  void submitStreamingExternalIds(LogWrapper dummyLog)
      throws IOException, InterruptedException, Processor.DCTooManyFailuresException {
    if (!streamingActive || resolvableNodesForFullMode == null) {
      return;
    }
    for (Mcf.McfGraph.PropertyValues node : resolvableNodesForFullMode) {
      idResolver.submitNode(node);
      if (!dummyLog.trackStatus(1, "nodes processed")) {
        System.err.println("Too Many Errors ::\n" + dummyLog.dumpLog());
        throw new Processor.DCTooManyFailuresException("encountered too many failures");
      }
    }
    resolvableNodesForFullMode = null;
  }

  /**
   * Phase D/E (in-memory mode): merges all loaded instance nodes, resolves via {@link McfResolver},
   * streams resolved & failed graphs node-by-node via {@link WriterPair} (never building one giant
   * String), and returns the resolved graph for stats processing.
   */
  Mcf.McfGraph resolveAndStreamInMemory(List<Mcf.McfGraph> nodes) throws IOException {
    Mcf.McfGraph merged = McfUtil.mergeGraphs(nodes);
    McfResolver resolver = new McfResolver(merged, args.verbose, idResolver, logCtx);
    resolver.resolve();
    Mcf.McfGraph resolved = resolver.resolvedGraph();
    if (args.outputFiles != null) {
      Mcf.McfGraph failed = resolver.failedGraph();
      try (WriterPair writerPair =
          new WriterPair(
              args,
              Args.OutputFileType.INSTANCE_MCF_NODES,
              Args.OutputFileType.FAILED_INSTANCE_MCF_NODES,
              null)) {
        if (resolved.getNodesCount() > 0) {
          writerPair.writeSuccessGraph(resolved);
        }
        if (failed.getNodesCount() > 0) {
          writerPair.writeFailureGraph(failed);
        }
      }
    }
    return resolved;
  }

  /**
   * Phase B/D/E (streaming mode): executes Pass 2 over the {@code .mcf} files to perform deferred
   * existence checks (if {@code -e}), stream independent nodes directly to {@code WriterPair} and
   * {@link StatsBridge} in bounded memory, incrementally merge duplicate/linked nodes, resolve any
   * {@code l:}-linked or DCID-less nodes, and stream them out.
   */
  void finishStreamingPass2()
      throws IOException, Processor.DCTooManyFailuresException, InterruptedException {
    if (!streamingActive || streamedFiles == null) {
      return;
    }
    boolean needsPass2 =
        args.doExistenceChecks
            || args.resolutionMode != Args.ResolutionMode.NONE
            || statsBridge.isEnabled();
    if (!needsPass2) {
      clearStreamingState();
      return;
    }

    MergedNodeAccumulator dependentMerged =
        args.resolutionMode != Args.ResolutionMode.NONE ? new MergedNodeAccumulator() : null;
    WriterPair writerPair = null;
    if (args.outputFiles != null && args.resolutionMode != Args.ResolutionMode.NONE) {
      writerPair =
          new WriterPair(
              args,
              Args.OutputFileType.INSTANCE_MCF_NODES,
              Args.OutputFileType.FAILED_INSTANCE_MCF_NODES,
              null);
    }

    try {
      runStreamingPass2Chunks(streamedFiles, writerPair, dependentMerged);

      if (args.doExistenceChecks && existenceChecker != null) {
        existenceChecker.drainRemoteCalls();
      }

      if (args.resolutionMode != Args.ResolutionMode.NONE
          && dependentMerged != null
          && !dependentMerged.isEmpty()) {
        resolveAndStreamDependentNodes(dependentMerged, writerPair);
      }
    } finally {
      if (writerPair != null) {
        writerPair.close();
      }
      clearStreamingState();
    }
  }

  private void clearStreamingState() {
    streamedFiles = null;
    dependentNodeIds = null;
    nodesWithLocalRefs = null;
    referencedLocalIds = null;
    resolvableNodesForFullMode = null;
  }

  // ---- In-memory Pass 1 (parallel chunk parse + mutate [+ check if !-e]) ----

  private void runInMemoryLoadAndMutate(List<File> mcfFiles, List<Mcf.McfGraph> nodesOut)
      throws IOException, Processor.DCTooManyFailuresException, InterruptedException {
    boolean retainGraphs =
        existenceChecker != null
            || args.resolutionMode != Args.ResolutionMode.NONE
            || statVarState != null
            || statsBridge.isEnabled();
    boolean runChecksNow = !args.doExistenceChecks;

    ChunkPipelineRunner<InMemoryPassChunk> runner =
        new ChunkPipelineRunner<>(
            mcfFiles,
            chunkBytes,
            args.numThreads,
            execService,
            (chunk, cancelled) -> {
              ChunkLog chunkLog = logCtx.newChunkLog();
              List<Mcf.McfGraph> graphs = new ArrayList<>();
              long successes = 0;
              long parsedNodes = 0;
              try (McfParser parser =
                  McfParser.initFromChunk(
                      Mcf.McfType.INSTANCE_MCF,
                      chunk.fileName,
                      chunk.data,
                      chunk.length,
                      chunk.startingLineNumber,
                      false,
                      chunkLog)) {
                Mcf.McfGraph n;
                while (!cancelled.get() && (n = parser.parseNextNode()) != null) {
                  Mcf.McfGraph mutated = mutateGraph(n, chunkLog);
                  if (runChecksNow) {
                    if (McfChecker.check(mutated, null, statVarState, chunkLog)) {
                      successes += mutated.getNodesCount();
                    }
                  }
                  if (retainGraphs || idResolver != null || args.checkMeasurementResult) {
                    graphs.add(mutated);
                  }
                  parsedNodes++;
                  if (chunkLog.hasTooManyFailures()) {
                    break;
                  }
                }
              }
              return new InMemoryPassChunk(chunkLog, graphs, successes, parsedNodes);
            },
            new ChunkConsumer<InMemoryPassChunk>() {
              private long fileNodeCount = 0;

              @Override
              public void onFileStart(File file) {
                fileNodeCount = 0;
                if (args.verbose) {
                  logger.info("Checking {}", file.getName());
                }
              }

              @Override
              public void onChunk(File file, InMemoryPassChunk done)
                  throws IOException, Processor.DCTooManyFailuresException {
                logCtx.mergeChunk(done.chunkLog);
                numMcfNodeSuccesses += done.mcfNodeSuccesses;
                fileNodeCount += done.parsedNodes;

                boolean keepForLater =
                    existenceChecker != null
                        || args.resolutionMode != Args.ResolutionMode.NONE
                        || statsBridge.isEnabled();
                for (int i = 0; i < done.graphs.size(); i++) {
                  Mcf.McfGraph g = done.graphs.get(i);
                  if (idResolver != null) {
                    idResolver.addLocalGraph(g);
                  }
                  if (existenceChecker != null) {
                    existenceChecker.addLocalGraph(g);
                  }
                  if (args.checkMeasurementResult && statVarState != null) {
                    statVarState.addLocalGraph(g);
                  }
                  if (keepForLater) {
                    nodesOut.add(g);
                  }
                }

                if (done.parsedNodes > 0) {
                  if (!logCtx.trackStatus(done.parsedNodes, "nodes processed")) {
                    throw new Processor.DCTooManyFailuresException("encountered too many failures");
                  }
                } else if (logCtx.hasTooManyFailures()) {
                  if (!logCtx.trackStatus(0, "nodes processed")) {
                    throw new Processor.DCTooManyFailuresException("encountered too many failures");
                  }
                }
              }

              @Override
              public void onFileEnd(File file) {
                logger.info("Checked {} with {} nodes", file.getName(), fileNodeCount);
              }
            });
    runner.run();
  }

  // ---- Streaming Pass 1: parse, mutate, register local graphs, index duplicates & l: refs ----

  private void runStreamingPass1(List<File> mcfFiles)
      throws IOException, Processor.DCTooManyFailuresException, InterruptedException {
    boolean runChecksNow = !args.doExistenceChecks;
    boolean needLocalRegistration =
        idResolver != null
            || existenceChecker != null
            || (args.checkMeasurementResult && statVarState != null);
    boolean collectResolvable =
        args.resolutionMode == Args.ResolutionMode.FULL && idResolver != null;

    HashMap<String, Integer> nodeIdCounts = new HashMap<>(65536);
    Set<String> localRefSources = new HashSet<>();
    Set<String> localRefTargets = new HashSet<>();
    List<Mcf.McfGraph.PropertyValues> fullModeResolvables =
        collectResolvable ? new ArrayList<>() : null;

    ChunkPipelineRunner<StreamPass1Chunk> runner =
        new ChunkPipelineRunner<>(
            mcfFiles,
            chunkBytes,
            args.numThreads,
            execService,
            (chunk, cancelled) -> {
              ChunkLog chunkLog = logCtx.newChunkLog();
              ArrayList<String> chunkNodeIds = new ArrayList<>();
              ArrayList<String> chunkRefSources = null;
              ArrayList<String> chunkRefTargets = null;
              ArrayList<Mcf.McfGraph> localRegGraphs =
                  needLocalRegistration ? new ArrayList<>() : null;
              ArrayList<Mcf.McfGraph.PropertyValues> chunkResolvables =
                  collectResolvable ? new ArrayList<>() : null;
              long successes = 0;
              long parsedNodes = 0;

              try (McfParser parser =
                  McfParser.initFromChunk(
                      Mcf.McfType.INSTANCE_MCF,
                      chunk.fileName,
                      chunk.data,
                      chunk.length,
                      chunk.startingLineNumber,
                      false,
                      chunkLog)) {
                Mcf.McfGraph n;
                while (!cancelled.get() && (n = parser.parseNextNode()) != null) {
                  Mcf.McfGraph mutated = mutateGraph(n, chunkLog);
                  if (runChecksNow) {
                    if (McfChecker.check(mutated, null, statVarState, chunkLog)) {
                      successes += mutated.getNodesCount();
                    }
                  }
                  for (Map.Entry<String, Mcf.McfGraph.PropertyValues> entry :
                      mutated.getNodesMap().entrySet()) {
                    String nodeId = entry.getKey();
                    Mcf.McfGraph.PropertyValues pvs = entry.getValue();
                    chunkNodeIds.add(nodeId);
                    boolean hasLocalRef = false;
                    for (Mcf.McfGraph.Values vals : pvs.getPvsMap().values()) {
                      List<Mcf.McfGraph.TypedValue> tvs = vals.getTypedValuesList();
                      for (int i = 0; i < tvs.size(); i++) {
                        Mcf.McfGraph.TypedValue tv = tvs.get(i);
                        if (tv.getType() == Mcf.ValueType.UNRESOLVED_REF
                            && tv.getValue().startsWith(Vocabulary.INTERNAL_REF_PREFIX)) {
                          hasLocalRef = true;
                          String target =
                              tv.getValue()
                                  .substring(
                                      tv.getValue().indexOf(Vocabulary.REFERENCE_DELIMITER) + 1);
                          if (chunkRefTargets == null) {
                            chunkRefTargets = new ArrayList<>();
                          }
                          chunkRefTargets.add(target);
                        }
                      }
                    }
                    if (hasLocalRef) {
                      if (chunkRefSources == null) {
                        chunkRefSources = new ArrayList<>();
                      }
                      chunkRefSources.add(nodeId);
                    }
                    if (chunkResolvables != null && McfUtil.isResolvableType(pvs)) {
                      chunkResolvables.add(pvs);
                    }
                  }
                  if (localRegGraphs != null && needsLocalRegistration(mutated)) {
                    localRegGraphs.add(mutated);
                  }
                  parsedNodes++;
                  if (chunkLog.hasTooManyFailures()) {
                    break;
                  }
                }
              }
              return new StreamPass1Chunk(
                  chunkLog,
                  chunkNodeIds,
                  chunkRefSources,
                  chunkRefTargets,
                  localRegGraphs,
                  chunkResolvables,
                  successes,
                  parsedNodes);
            },
            new ChunkConsumer<StreamPass1Chunk>() {
              private long fileNodeCount = 0;

              @Override
              public void onFileStart(File file) {
                fileNodeCount = 0;
                if (args.verbose) {
                  logger.info("Checking {}", file.getName());
                }
              }

              @Override
              public void onChunk(File file, StreamPass1Chunk done)
                  throws IOException, Processor.DCTooManyFailuresException {
                logCtx.mergeChunk(done.chunkLog);
                numMcfNodeSuccesses += done.mcfNodeSuccesses;
                fileNodeCount += done.parsedNodes;

                for (int i = 0; i < done.nodeIds.size(); i++) {
                  String id = done.nodeIds.get(i);
                  Integer prev = nodeIdCounts.get(id);
                  nodeIdCounts.put(id, prev == null ? 1 : prev + 1);
                }
                if (done.refSources != null) {
                  localRefSources.addAll(done.refSources);
                }
                if (done.refTargets != null) {
                  localRefTargets.addAll(done.refTargets);
                }
                if (done.localRegGraphs != null) {
                  for (int i = 0; i < done.localRegGraphs.size(); i++) {
                    Mcf.McfGraph g = done.localRegGraphs.get(i);
                    if (idResolver != null) {
                      idResolver.addLocalGraph(g);
                    }
                    if (existenceChecker != null) {
                      existenceChecker.addLocalGraph(g);
                    }
                    if (args.checkMeasurementResult && statVarState != null) {
                      statVarState.addLocalGraph(g);
                    }
                  }
                }
                if (fullModeResolvables != null && done.resolvables != null) {
                  fullModeResolvables.addAll(done.resolvables);
                }

                if (done.parsedNodes > 0) {
                  if (!logCtx.trackStatus(done.parsedNodes, "nodes processed")) {
                    throw new Processor.DCTooManyFailuresException("encountered too many failures");
                  }
                } else if (logCtx.hasTooManyFailures()) {
                  if (!logCtx.trackStatus(0, "nodes processed")) {
                    throw new Processor.DCTooManyFailuresException("encountered too many failures");
                  }
                }
              }

              @Override
              public void onFileEnd(File file) {
                logger.info("Checked {} with {} nodes", file.getName(), fileNodeCount);
              }
            });
    runner.run();

    // Build compact dependentNodeIds set (duplicates + l: sources + l: targets) and release counts.
    Set<String> depIds = new HashSet<>(localRefSources.size() + localRefTargets.size() + 16);
    depIds.addAll(localRefSources);
    depIds.addAll(localRefTargets);
    for (Map.Entry<String, Integer> entry : nodeIdCounts.entrySet()) {
      if (entry.getValue() > 1) {
        depIds.add(entry.getKey());
      }
    }
    this.dependentNodeIds = depIds;
    this.nodesWithLocalRefs = localRefSources;
    this.referencedLocalIds = localRefTargets;
    this.resolvableNodesForFullMode = fullModeResolvables;
    logger.info(
        "MCF Pass 1 indexed {} distinct nodes ({} unique-independent, {} duplicate/linked)",
        nodeIdCounts.size(),
        Math.max(0, nodeIdCounts.size() - depIds.size()),
        depIds.size());
  }

  private boolean needsLocalRegistration(Mcf.McfGraph graph) {
    for (Mcf.McfGraph.PropertyValues pvs : graph.getNodesMap().values()) {
      if (existenceChecker != null) {
        String typeOf = McfUtil.getPropVal(pvs, Vocabulary.TYPE_OF);
        if (!typeOf.equals(Vocabulary.STAT_VAR_OBSERVATION_TYPE)
            && !typeOf.equals(Vocabulary.LEGACY_OBSERVATION_TYPE_SUFFIX)
            && !McfUtil.getPropVal(pvs, Vocabulary.DCID).isEmpty()) {
          return true;
        }
      }
      if (idResolver != null && McfUtil.isResolvableType(pvs)) {
        return true;
      }
      if (args.checkMeasurementResult
          && statVarState != null
          && McfUtil.getPropVals(pvs, Vocabulary.TYPE_OF).contains(Vocabulary.STAT_VAR_TYPE)) {
        return true;
      }
    }
    return false;
  }

  // ---- Streaming Pass 2: check (if -e), resolve & stream independent nodes, collect dependents
  // ----

  private void runStreamingPass2Chunks(
      List<File> mcfFiles, WriterPair writerPair, MergedNodeAccumulator dependentMerged)
      throws IOException, Processor.DCTooManyFailuresException, InterruptedException {
    boolean runChecks = args.doExistenceChecks;
    boolean doResolve = args.resolutionMode != Args.ResolutionMode.NONE;
    boolean writeOutput = writerPair != null;
    boolean doStats = statsBridge.isEnabled();
    Set<String> depIds = this.dependentNodeIds;

    ChunkPipelineRunner<StreamPass2Chunk> runner =
        new ChunkPipelineRunner<>(
            mcfFiles,
            chunkBytes,
            args.numThreads,
            execService,
            (chunk, cancelled) -> {
              ChunkLog chunkLog = logCtx.newChunkLog();
              McfTextWriter.ChunkByteBuffer successBuf = null;
              BufferedWriter successWriter = null;
              McfTextWriter.ChunkByteBuffer failureBuf = null;
              BufferedWriter failureWriter = null;
              if (writeOutput) {
                successBuf =
                    new McfTextWriter.ChunkByteBuffer(
                        Math.max(4096, Math.min(chunk.length * 2, 16 * 1024 * 1024)));
                successWriter =
                    new BufferedWriter(
                        new OutputStreamWriter(successBuf, DEFAULT_CHARSET),
                        WORKER_WRITER_BUFFER_CHARS);
              }
              ArrayList<NodeEntry> depEntries = doResolve ? new ArrayList<>() : null;
              ArrayList<Mcf.McfGraph> statGraphs = doStats ? new ArrayList<>() : null;
              long successes = 0;
              long checkedNodes = 0;

              try (McfParser parser =
                  McfParser.initFromChunk(
                      Mcf.McfType.INSTANCE_MCF,
                      chunk.fileName,
                      chunk.data,
                      chunk.length,
                      chunk.startingLineNumber,
                      false,
                      SILENT_LOG)) {
                Mcf.McfGraph n;
                while (!cancelled.get() && (n = parser.parseNextNode()) != null) {
                  Mcf.McfGraph mutated = mutateGraph(n, SILENT_LOG);
                  if (runChecks) {
                    if (McfChecker.check(mutated, existenceChecker, statVarState, chunkLog)) {
                      successes += mutated.getNodesCount();
                    }
                    checkedNodes += mutated.getNodesCount();
                  }

                  for (Map.Entry<String, Mcf.McfGraph.PropertyValues> entry :
                      mutated.getNodesMap().entrySet()) {
                    String nodeId = entry.getKey();
                    Mcf.McfGraph.PropertyValues pvs = entry.getValue();

                    if (!doResolve) {
                      if (statGraphs != null && hasStatProps(pvs)) {
                        statGraphs.add(singleNodeGraph(nodeId, pvs));
                      }
                      continue;
                    }

                    if (depIds.contains(nodeId)) {
                      depEntries.add(new NodeEntry(nodeId, pvs));
                      continue;
                    }

                    // Independent node: unique nodeId, no l: refs, not targeted by any l: ref.
                    if (!McfUtil.getPropVal(pvs, Vocabulary.DCID).isEmpty()) {
                      // Fast path: already has a DCID and no l: refs -> McfResolver is a no-op!
                      if (successWriter != null) {
                        McfTextWriter.appendNode(successWriter, "Node", nodeId, pvs);
                      }
                      if (statGraphs != null && hasStatProps(pvs)) {
                        statGraphs.add(singleNodeGraph(nodeId, pvs));
                      }
                    } else {
                      Mcf.McfGraph single = singleNodeGraph(nodeId, pvs);
                      McfResolver resolver =
                          new McfResolver(single, args.verbose, idResolver, chunkLog);
                      resolver.resolve();
                      Mcf.McfGraph resolved = resolver.resolvedGraph();
                      if (resolved.getNodesCount() > 0) {
                        if (successWriter != null) {
                          McfTextWriter.appendGraph(successWriter, resolved);
                        }
                        if (statGraphs != null && hasAnyStatProps(resolved)) {
                          statGraphs.add(resolved);
                        }
                      }
                      Mcf.McfGraph failed = resolver.failedGraph();
                      if (failed.getNodesCount() > 0 && writeOutput) {
                        if (failureBuf == null) {
                          failureBuf = new McfTextWriter.ChunkByteBuffer(4096);
                          failureWriter =
                              new BufferedWriter(
                                  new OutputStreamWriter(failureBuf, DEFAULT_CHARSET),
                                  WORKER_WRITER_BUFFER_CHARS);
                        }
                        McfTextWriter.appendGraph(failureWriter, failed);
                      }
                    }
                  }

                  if (chunkLog.hasTooManyFailures()) {
                    break;
                  }
                }
              }

              if (successWriter != null) {
                successWriter.flush();
              }
              if (failureWriter != null) {
                failureWriter.flush();
              }
              return new StreamPass2Chunk(
                  chunkLog,
                  successBuf,
                  failureBuf,
                  depEntries,
                  statGraphs,
                  successes,
                  checkedNodes);
            },
            new ChunkConsumer<StreamPass2Chunk>() {
              @Override
              public void onFileStart(File file) {}

              @Override
              public void onChunk(File file, StreamPass2Chunk done)
                  throws IOException, Processor.DCTooManyFailuresException {
                logCtx.mergeChunk(done.chunkLog);
                numMcfNodeSuccesses += done.mcfNodeSuccesses;

                if (writerPair != null) {
                  if (done.successBytes != null && done.successBytes.length() > 0) {
                    writerPair.writeSuccessBytes(
                        done.successBytes.rawBuf(), done.successBytes.length());
                  }
                  if (done.failureBytes != null && done.failureBytes.length() > 0) {
                    writerPair.writeFailureBytes(
                        done.failureBytes.rawBuf(), done.failureBytes.length());
                  }
                }
                if (done.statGraphs != null) {
                  for (int i = 0; i < done.statGraphs.size(); i++) {
                    statsBridge.processInstanceGraph(done.statGraphs.get(i));
                  }
                }
                if (dependentMerged != null && done.depEntries != null) {
                  for (int i = 0; i < done.depEntries.size(); i++) {
                    NodeEntry ne = done.depEntries.get(i);
                    dependentMerged.addNode(ne.nodeId, ne.pvs);
                  }
                }
                if (runChecks) {
                  if (done.checkedNodes > 0) {
                    if (!logCtx.trackStatus(done.checkedNodes, "nodes checked")) {
                      throw new Processor.DCTooManyFailuresException(
                          "checkNodes encountered too many failures");
                    }
                  } else if (logCtx.hasTooManyFailures()) {
                    if (!logCtx.trackStatus(0, "nodes checked")) {
                      throw new Processor.DCTooManyFailuresException(
                          "checkNodes encountered too many failures");
                    }
                  }
                }
              }

              @Override
              public void onFileEnd(File file) {}
            });
    runner.run();
  }

  private void resolveAndStreamDependentNodes(
      MergedNodeAccumulator dependentMerged, WriterPair writerPair) throws IOException {
    Mcf.McfGraph.Builder linkedResolverGraph = Mcf.McfGraph.newBuilder();
    linkedResolverGraph.setType(Mcf.McfType.INSTANCE_MCF);

    for (Map.Entry<String, MergedNodeAccumulator.MutableNode> entry : dependentMerged.entries()) {
      String nodeId = entry.getKey();
      Mcf.McfGraph.PropertyValues pvs = entry.getValue().build();
      boolean isLinked = nodesWithLocalRefs.contains(nodeId) || referencedLocalIds.contains(nodeId);
      if (isLinked) {
        linkedResolverGraph.putNodes(nodeId, pvs);
        continue;
      }

      // Duplicate node with no l: edges: completely independent once merged!
      if (!McfUtil.getPropVal(pvs, Vocabulary.DCID).isEmpty()) {
        if (writerPair != null) {
          writerPair.writeSuccessNode("Node", nodeId, pvs);
        }
        if (statsBridge.isEnabled() && hasStatProps(pvs)) {
          statsBridge.processInstanceGraph(singleNodeGraph(nodeId, pvs));
        }
      } else {
        McfResolver resolver =
            new McfResolver(singleNodeGraph(nodeId, pvs), args.verbose, idResolver, logCtx);
        resolver.resolve();
        Mcf.McfGraph resolved = resolver.resolvedGraph();
        if (resolved.getNodesCount() > 0) {
          if (writerPair != null) {
            writerPair.writeSuccessGraph(resolved);
          }
          if (statsBridge.isEnabled() && hasAnyStatProps(resolved)) {
            statsBridge.processInstanceGraph(resolved);
          }
        }
        Mcf.McfGraph failed = resolver.failedGraph();
        if (failed.getNodesCount() > 0 && writerPair != null) {
          writerPair.writeFailureGraph(failed);
        }
      }
    }

    // Release merged map before resolving linked subgraph.
    dependentMerged.clear();

    if (linkedResolverGraph.getNodesCount() > 0) {
      McfResolver resolver =
          new McfResolver(linkedResolverGraph.build(), args.verbose, idResolver, logCtx);
      resolver.resolve();
      Mcf.McfGraph resolved = resolver.resolvedGraph();
      if (resolved.getNodesCount() > 0) {
        if (writerPair != null) {
          writerPair.writeSuccessGraph(resolved);
        }
        if (statsBridge.isEnabled()) {
          statsBridge.processInstanceGraph(resolved);
        }
      }
      Mcf.McfGraph failed = resolver.failedGraph();
      if (failed.getNodesCount() > 0 && writerPair != null) {
        writerPair.writeFailureGraph(failed);
      }
    }
  }

  private static boolean hasStatProps(Mcf.McfGraph.PropertyValues pvs) {
    return pvs.containsPvs(Vocabulary.VARIABLE_MEASURED)
        || pvs.containsPvs(Vocabulary.OBSERVATION_ABOUT)
        || McfUtil.isSvObWithNumberValue(pvs);
  }

  private static boolean hasAnyStatProps(Mcf.McfGraph graph) {
    for (Mcf.McfGraph.PropertyValues pvs : graph.getNodesMap().values()) {
      if (hasStatProps(pvs)) {
        return true;
      }
    }
    return false;
  }

  private static Mcf.McfGraph singleNodeGraph(String nodeId, Mcf.McfGraph.PropertyValues pvs) {
    return Mcf.McfGraph.newBuilder()
        .setType(Mcf.McfType.INSTANCE_MCF)
        .putNodes(nodeId, pvs)
        .build();
  }

  // ---- Compact incremental node merger matching McfUtil.mergeGraphs semantics ----

  static final class MergedNodeAccumulator {
    private final HashMap<String, MutableNode> map = new HashMap<>();

    void addNode(String nodeId, Mcf.McfGraph.PropertyValues pvs) {
      if (pvs.getPvsCount() == 0) {
        return;
      }
      MutableNode target = map.get(nodeId);
      if (target == null) {
        target = new MutableNode();
        map.put(nodeId, target);
      }
      target.mergeFrom(pvs);
    }

    boolean isEmpty() {
      return map.isEmpty();
    }

    Set<Map.Entry<String, MutableNode>> entries() {
      return map.entrySet();
    }

    void clear() {
      map.clear();
    }

    static final class MutableNode {
      // Property -> single TypedValue or HashSet<TypedValue> (exact HashMap key order + dedup).
      private final HashMap<String, Object> props = new HashMap<>();
      private ArrayList<LogLocation.Location> locations;

      @SuppressWarnings("unchecked")
      void mergeFrom(Mcf.McfGraph.PropertyValues pvs) {
        for (Map.Entry<String, Mcf.McfGraph.Values> pv : pvs.getPvsMap().entrySet()) {
          String prop = pv.getKey();
          List<Mcf.McfGraph.TypedValue> tvList = pv.getValue().getTypedValuesList();
          for (int i = 0; i < tvList.size(); i++) {
            Mcf.McfGraph.TypedValue tv = tvList.get(i);
            Object existing = props.get(prop);
            if (existing == null) {
              props.put(prop, tv);
            } else if (existing instanceof Mcf.McfGraph.TypedValue) {
              if (!existing.equals(tv)) {
                HashSet<Mcf.McfGraph.TypedValue> set = new HashSet<>(4);
                set.add((Mcf.McfGraph.TypedValue) existing);
                set.add(tv);
                props.put(prop, set);
              }
            } else {
              ((HashSet<Mcf.McfGraph.TypedValue>) existing).add(tv);
            }
          }
        }
        int locCount = pvs.getLocationsCount();
        if (locCount > 0) {
          if (locations == null) {
            locations = new ArrayList<>(locCount);
          }
          locations.addAll(pvs.getLocationsList());
        }
      }

      @SuppressWarnings("unchecked")
      Mcf.McfGraph.PropertyValues build() {
        Mcf.McfGraph.PropertyValues.Builder builder = Mcf.McfGraph.PropertyValues.newBuilder();
        for (Map.Entry<String, Object> entry : props.entrySet()) {
          Object val = entry.getValue();
          Mcf.McfGraph.Values.Builder vb = Mcf.McfGraph.Values.newBuilder();
          if (val instanceof Mcf.McfGraph.TypedValue) {
            vb.addTypedValues((Mcf.McfGraph.TypedValue) val);
          } else {
            for (Mcf.McfGraph.TypedValue tv : (HashSet<Mcf.McfGraph.TypedValue>) val) {
              vb.addTypedValues(tv);
            }
          }
          builder.putPvs(entry.getKey(), vb.build());
        }
        if (locations != null) {
          builder.addAllLocations(locations);
        }
        return builder.build();
      }
    }
  }

  // ---- Generic bounded Reader -> Workers -> Ordered Committer runner for .mcf chunks ----

  @FunctionalInterface
  private interface ChunkWorker<T> {
    T process(McfChunkSplitter.McfChunk chunk, AtomicBoolean cancelled)
        throws IOException, InterruptedException;
  }

  private interface ChunkConsumer<T> {
    void onFileStart(File file) throws IOException;

    void onChunk(File file, T chunkResult) throws IOException, Processor.DCTooManyFailuresException;

    void onFileEnd(File file) throws IOException;
  }

  private static final class ChunkPipelineRunner<T> {
    private final List<File> mcfFiles;
    private final int chunkBytes;
    private final int numThreads;
    private final ExecutorService execService;
    private final ChunkWorker<T> worker;
    private final ChunkConsumer<T> consumer;

    ChunkPipelineRunner(
        List<File> mcfFiles,
        int chunkBytes,
        int numThreads,
        ExecutorService execService,
        ChunkWorker<T> worker,
        ChunkConsumer<T> consumer) {
      this.mcfFiles = mcfFiles;
      this.chunkBytes = chunkBytes;
      this.numThreads = numThreads;
      this.execService = execService;
      this.worker = worker;
      this.consumer = consumer;
    }

    void run() throws IOException, Processor.DCTooManyFailuresException, InterruptedException {
      long maxHeapBytes = Runtime.getRuntime().maxMemory();
      int effectiveChunkBytes =
          ParallelTableProcessor.computeEffectiveChunkBytes(chunkBytes, 1, maxHeapBytes);
      if (numThreads <= 1) {
        AtomicBoolean cancelled = new AtomicBoolean(false);
        long seq = 0;
        for (int fileIdx = 0; fileIdx < mcfFiles.size(); fileIdx++) {
          File file = mcfFiles.get(fileIdx);
          consumer.onFileStart(file);
          try (McfChunkSplitter splitter = new McfChunkSplitter(file, effectiveChunkBytes)) {
            McfChunkSplitter.McfChunk chunk;
            while ((chunk = splitter.nextChunk(fileIdx, seq++)) != null) {
              T res = worker.process(chunk, cancelled);
              consumer.onChunk(file, res);
            }
          }
          consumer.onFileEnd(file);
        }
        return;
      }

      int maxInFlight =
          ParallelTableProcessor.computeMaxInFlightChunks(
              numThreads, maxHeapBytes, effectiveChunkBytes);
      Semaphore inFlightPermits = new Semaphore(maxInFlight);
      LinkedBlockingQueue<PipelineItem<T>> completedQueue = new LinkedBlockingQueue<>();
      AtomicBoolean cancelled = new AtomicBoolean(false);
      AtomicReference<Throwable> readerError = new AtomicReference<>();

      Thread readerThread =
          new Thread(
              () -> {
                List<Future<?>> submitted = new ArrayList<>();
                long seq = 0;
                try {
                  for (int fileIdx = 0; fileIdx < mcfFiles.size() && !cancelled.get(); fileIdx++) {
                    File file = mcfFiles.get(fileIdx);
                    inFlightPermits.acquire();
                    if (cancelled.get()) {
                      inFlightPermits.release();
                      break;
                    }
                    completedQueue.put(PipelineItem.fileStart(seq++, file));

                    try (McfChunkSplitter splitter =
                        new McfChunkSplitter(file, effectiveChunkBytes)) {
                      McfChunkSplitter.McfChunk chunk;
                      while (!cancelled.get()
                          && (chunk = splitter.nextChunk(fileIdx, seq)) != null) {
                        final long taskSeq = seq++;
                        final McfChunkSplitter.McfChunk body = chunk;
                        inFlightPermits.acquire();
                        if (cancelled.get()) {
                          inFlightPermits.release();
                          break;
                        }
                        submitted.add(
                            execService.submit(
                                () -> {
                                  if (cancelled.get()) {
                                    completedQueue.offer(PipelineItem.cancelled(taskSeq));
                                    return;
                                  }
                                  try {
                                    T res = worker.process(body, cancelled);
                                    completedQueue.put(PipelineItem.data(taskSeq, file, res));
                                  } catch (Throwable t) {
                                    cancelled.set(true);
                                    completedQueue.offer(PipelineItem.error(taskSeq, t));
                                  }
                                }));
                        if (submitted.size() >= maxInFlight * 2) {
                          submitted.removeIf(Future::isDone);
                        }
                      }
                    }

                    if (!cancelled.get()) {
                      inFlightPermits.acquire();
                      if (cancelled.get()) {
                        inFlightPermits.release();
                        break;
                      }
                      completedQueue.put(PipelineItem.fileEnd(seq++, file));
                    }
                  }
                  completedQueue.put(PipelineItem.eof(seq));
                } catch (InterruptedException ie) {
                  if (!cancelled.get()) {
                    readerError.compareAndSet(null, ie);
                    cancelled.set(true);
                    completedQueue.offer(PipelineItem.eof(seq));
                  }
                  Thread.currentThread().interrupt();
                } catch (Throwable t) {
                  readerError.compareAndSet(null, t);
                  cancelled.set(true);
                  completedQueue.offer(PipelineItem.eof(seq));
                } finally {
                  if (cancelled.get()) {
                    for (Future<?> f : submitted) {
                      f.cancel(false);
                    }
                  }
                  for (Future<?> f : submitted) {
                    if (!f.isCancelled()) {
                      try {
                        f.get();
                      } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                      } catch (ExecutionException | RuntimeException ignored) {
                        // Already propagated via completedQueue.
                      }
                    }
                  }
                }
              },
              "dc-mcf-reader");
      readerThread.setDaemon(true);
      readerThread.start();

      HashMap<Long, PipelineItem<T>> reorder = new HashMap<>(maxInFlight * 2);
      long nextExpectedSeq = 0;
      long totalSeq = -1L;

      try {
        while (totalSeq < 0 || nextExpectedSeq < totalSeq) {
          PipelineItem<T> item = completedQueue.take();
          if (item.kind == ItemKind.EOF) {
            Throwable rf = readerError.get();
            if (rf != null) {
              rethrowMcfError(rf);
            }
            totalSeq = item.seq;
          } else if (item.error != null) {
            cancelled.set(true);
            inFlightPermits.release();
            rethrowMcfError(item.error);
          } else {
            reorder.put(item.seq, item);
          }

          while (reorder.containsKey(nextExpectedSeq)) {
            PipelineItem<T> next = reorder.remove(nextExpectedSeq++);
            try {
              if (next.kind == ItemKind.FILE_START) {
                consumer.onFileStart(next.file);
              } else if (next.kind == ItemKind.FILE_END) {
                consumer.onFileEnd(next.file);
              } else if (next.kind == ItemKind.DATA) {
                consumer.onChunk(next.file, next.payload);
              }
            } finally {
              inFlightPermits.release();
            }
          }
        }
      } catch (Throwable t) {
        cancelled.set(true);
        readerThread.interrupt();
        rethrowMcfError(t);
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
      }
    }

    private static void rethrowMcfError(Throwable t)
        throws IOException, Processor.DCTooManyFailuresException, InterruptedException {
      if (t instanceof Processor.DCTooManyFailuresException) {
        throw (Processor.DCTooManyFailuresException) t;
      }
      if (t instanceof IOException) {
        throw (IOException) t;
      }
      if (t instanceof InterruptedException) {
        throw (InterruptedException) t;
      }
      if (t instanceof RuntimeException) {
        throw (RuntimeException) t;
      }
      if (t instanceof Error) {
        throw (Error) t;
      }
      throw new RuntimeException(t);
    }
  }

  private enum ItemKind {
    FILE_START,
    DATA,
    FILE_END,
    CANCELLED,
    EOF,
    ERROR
  }

  private static final class PipelineItem<T> {
    final ItemKind kind;
    final long seq;
    final File file;
    final T payload;
    final Throwable error;

    private PipelineItem(ItemKind kind, long seq, File file, T payload, Throwable error) {
      this.kind = kind;
      this.seq = seq;
      this.file = file;
      this.payload = payload;
      this.error = error;
    }

    static <T> PipelineItem<T> fileStart(long seq, File file) {
      return new PipelineItem<>(ItemKind.FILE_START, seq, file, null, null);
    }

    static <T> PipelineItem<T> fileEnd(long seq, File file) {
      return new PipelineItem<>(ItemKind.FILE_END, seq, file, null, null);
    }

    static <T> PipelineItem<T> data(long seq, File file, T payload) {
      return new PipelineItem<>(ItemKind.DATA, seq, file, payload, null);
    }

    static <T> PipelineItem<T> cancelled(long seq) {
      return new PipelineItem<>(ItemKind.CANCELLED, seq, null, null, null);
    }

    static <T> PipelineItem<T> eof(long totalSeq) {
      return new PipelineItem<>(ItemKind.EOF, totalSeq, null, null, null);
    }

    static <T> PipelineItem<T> error(long seq, Throwable error) {
      return new PipelineItem<>(ItemKind.ERROR, seq, null, null, error);
    }
  }

  private static final class InMemoryPassChunk {
    final ChunkLog chunkLog;
    final List<Mcf.McfGraph> graphs;
    final long mcfNodeSuccesses;
    final long parsedNodes;

    InMemoryPassChunk(
        ChunkLog chunkLog, List<Mcf.McfGraph> graphs, long mcfNodeSuccesses, long parsedNodes) {
      this.chunkLog = chunkLog;
      this.graphs = graphs;
      this.mcfNodeSuccesses = mcfNodeSuccesses;
      this.parsedNodes = parsedNodes;
    }
  }

  private static final class StreamPass1Chunk {
    final ChunkLog chunkLog;
    final List<String> nodeIds;
    final List<String> refSources;
    final List<String> refTargets;
    final List<Mcf.McfGraph> localRegGraphs;
    final List<Mcf.McfGraph.PropertyValues> resolvables;
    final long mcfNodeSuccesses;
    final long parsedNodes;

    StreamPass1Chunk(
        ChunkLog chunkLog,
        List<String> nodeIds,
        List<String> refSources,
        List<String> refTargets,
        List<Mcf.McfGraph> localRegGraphs,
        List<Mcf.McfGraph.PropertyValues> resolvables,
        long mcfNodeSuccesses,
        long parsedNodes) {
      this.chunkLog = chunkLog;
      this.nodeIds = nodeIds;
      this.refSources = refSources;
      this.refTargets = refTargets;
      this.localRegGraphs = localRegGraphs;
      this.resolvables = resolvables;
      this.mcfNodeSuccesses = mcfNodeSuccesses;
      this.parsedNodes = parsedNodes;
    }
  }

  private static final class StreamPass2Chunk {
    final ChunkLog chunkLog;
    final McfTextWriter.ChunkByteBuffer successBytes;
    final McfTextWriter.ChunkByteBuffer failureBytes;
    final List<NodeEntry> depEntries;
    final List<Mcf.McfGraph> statGraphs;
    final long mcfNodeSuccesses;
    final long checkedNodes;

    StreamPass2Chunk(
        ChunkLog chunkLog,
        McfTextWriter.ChunkByteBuffer successBytes,
        McfTextWriter.ChunkByteBuffer failureBytes,
        List<NodeEntry> depEntries,
        List<Mcf.McfGraph> statGraphs,
        long mcfNodeSuccesses,
        long checkedNodes) {
      this.chunkLog = chunkLog;
      this.successBytes = successBytes;
      this.failureBytes = failureBytes;
      this.depEntries = depEntries;
      this.statGraphs = statGraphs;
      this.mcfNodeSuccesses = mcfNodeSuccesses;
      this.checkedNodes = checkedNodes;
    }
  }

  private static final class NodeEntry {
    final String nodeId;
    final Mcf.McfGraph.PropertyValues pvs;

    NodeEntry(String nodeId, Mcf.McfGraph.PropertyValues pvs) {
      this.nodeId = nodeId;
      this.pvs = pvs;
    }
  }

  private static final class CheckBatchResult {
    final ChunkLog chunkLog;
    final long successes;
    final long checkedNodes;

    CheckBatchResult(ChunkLog chunkLog, long successes, long checkedNodes) {
      this.chunkLog = chunkLog;
      this.successes = successes;
      this.checkedNodes = checkedNodes;
    }
  }
}
