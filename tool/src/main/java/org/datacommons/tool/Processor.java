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

package org.datacommons.tool;

import freemarker.template.TemplateException;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.http.HttpClient;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.datacommons.proto.Debug;
import org.datacommons.proto.Mcf;
import org.datacommons.util.*;
import org.datacommons.util.JsonLdFileGroup;
import org.datacommons.util.McfFileGroup;
import org.datacommons.util.parser.jsonld.JsonLdParser;

public class Processor {
  private static final Logger logger = LogManager.getLogger(Processor.class);
  private final Args args;
  private ExistenceChecker existenceChecker;
  private ExternalIdResolver idResolver;
  private StatChecker statChecker;
  private final StatsBridge statsBridge;
  private StatVarState statVarState;
  private final List<Mcf.McfGraph> nodesForVariousChecks = new ArrayList<>();
  private final ExecutorService execService;
  private final LogWrapper logCtx;
  private HttpClient httpClient;
  private long numMcfNodeSuccesses = 0;
  private final ParallelTableProcessor tableProcessor;
  private final ParallelMcfProcessor mcfProcessor;

  public static Integer process(Args args) throws IOException, TemplateException {
    return process(
        args,
        CsvChunkSplitter.DEFAULT_CHUNK_BYTES,
        McfChunkSplitter.DEFAULT_CHUNK_BYTES,
        ParallelMcfProcessor.DEFAULT_STREAM_THRESHOLD_BYTES);
  }

  static Integer process(
      Args args, int csvChunkBytes, int mcfChunkBytes, long mcfStreamThresholdBytes)
      throws IOException, TemplateException {
    Integer retVal = 0;
    long startTimeMillis = System.currentTimeMillis();
    Processor processor =
        new Processor(args, csvChunkBytes, mcfChunkBytes, mcfStreamThresholdBytes);
    StatsBridge.ConsistencyAdjustments consistencyAdj = StatsBridge.ConsistencyAdjustments.ZERO;
    boolean tableCountersEmitted = false;
    try {
      try {
        // Load instance MCF / JSON-LD files (parallel chunked or 2-pass streaming for large MCFs).
        if (args.doExistenceChecks) {
          logger.info("Loading Instance MCF files into memory");
        } else {
          logger.info("Loading and Checking Instance MCF files (without Existence checks)");
        }
        processor.processInstanceNodes();

        if (processor.mcfProcessor.isStreamingActive()) {
          // 2-pass bounded-memory streaming path for large standalone .mcf inputs.
          if (args.resolutionMode == Args.ResolutionMode.FULL) {
            processor.lookupExternalIds();
          }
          if (args.resolutionMode != Args.ResolutionMode.NONE) {
            logger.info("Resolving Instance MCF nodes");
          }
          processor.mcfProcessor.finishStreamingPass2();
        } else {
          // In-memory parallel path for small/medium .mcf and .jsonld inputs.
          if (args.doExistenceChecks) {
            logger.info("Checking Instance MCF nodes (with Existence checks)");
            // NOTE: If doExistenceChecks is true, we do a checkNodes() call *after* all instance
            // MCF files are processed (via processInstanceNodes). This is so that newly added
            // schema, StatVar, etc. are known to the Existence Checker before checks run.
            processor.checkNodes();
          }

          List<Mcf.McfGraph> nodesForStatProcessing = processor.nodesForVariousChecks;
          if (args.resolutionMode != Args.ResolutionMode.NONE) {
            if (args.resolutionMode == Args.ResolutionMode.FULL) {
              // Find external IDs from in-memory MCF nodes and CSVs, and map them to DCIDs.
              processor.lookupExternalIds();
            }

            // Having looked up the external IDs, resolve the instances.
            logger.info("Resolving Instance MCF nodes");
            nodesForStatProcessing = List.of(processor.resolveNodes());

            // Resolution for table nodes will happen inside processTables().
          }

          // Add relevant nodes from instance MCFs to statChecker and check inconsistencies.
          for (Mcf.McfGraph g : nodesForStatProcessing) {
            processor.statsBridge.processInstanceGraph(g);
          }
        }

        if (!args.fileGroup.getCsvs().isEmpty()) {
          String threadStr = "(with numThreads=" + args.numThreads + ")";
          // Process all the tables.
          if (args.resolutionMode == Args.ResolutionMode.FULL) {
            logger.info("Re-loading, Checking and Resolving Table MCF files " + threadStr);
          } else if (args.resolutionMode == Args.ResolutionMode.LOCAL) {
            logger.info("Loading, Checking and Resolving Table MCF files " + threadStr);
          } else {
            logger.info("Loading and Checking Table MCF files " + threadStr);
          }
          processor.processTables();
        } else if (args.fileGroup instanceof McfFileGroup
            && ((McfFileGroup) args.fileGroup).getTmcfs() != null) {
          // Sanity check the TMCF nodes.
          logger.info("Loading and Checking Template MCF files");
          processor.processTemplateNodes();
        }

        // Finalize any deferred/spilled consistency checks.
        consistencyAdj = processor.statsBridge.finalizeConsistencyCheck(processor.logCtx);
        if (processor.tableProcessor.hasCompletedAnyCsv()) {
          processor.emitTableSuccessCounters(consistencyAdj);
          tableCountersEmitted = true;
        }
        if (consistencyAdj.inconsistentObsCount > 0 && processor.logCtx.hasTooManyFailures()) {
          throw new DCTooManyFailuresException("encountered too many failures");
        }

        // We've been adding stats to statChecker all along, now do the actual check.
        processor.checkStats();
      } catch (DCTooManyFailuresException | InterruptedException ex) {
        // Only for DCTooManyFailuresException, we will dump the logCtx and exit.
        logger.error("Aborting prematurely, see report.json.");
        retVal = -1;
      }

      // Create and set runtime metadata before persisting log.
      if (!LogWrapper.TEST_MODE && args.includeRuntimeMetadata) {
        long endTimeMillis = System.currentTimeMillis();
        Debug.RuntimeMetadata runtimeMetadata =
            RuntimeMetadataUtil.createRuntimeMetadata(
                startTimeMillis, endTimeMillis, Processor.class);
        processor.logCtx.setRuntimeMetadata(runtimeMetadata);
      }

      if (!tableCountersEmitted && processor.tableProcessor.hasCompletedAnyCsv()) {
        processor.emitTableSuccessCounters(consistencyAdj);
      }
      if (args.fileGroup instanceof McfFileGroup) {
        McfFileGroup mcfGroup = (McfFileGroup) args.fileGroup;
        if (mcfGroup.getMcfs() != null && !mcfGroup.getMcfs().isEmpty()) {
          long totalMcfSuccesses =
              processor.numMcfNodeSuccesses + processor.mcfProcessor.getNumMcfNodeSuccesses();
          processor.logCtx.incrementInfoCounterBy("NumNodeSuccesses", totalMcfSuccesses);
        }
      }
      if (processor.existenceChecker != null) {
        processor.existenceChecker.flushCounters();
      }
      processor.logCtx.persistLog();
      if (args.generateSummaryReport) {
        SummaryReportGenerator.generateReportSummary(
            args.outputDir,
            processor.logCtx.getLog(),
            processor.statChecker != null
                ? processor.statChecker.getSVSummaryMap()
                : Collections.emptyMap(),
            processor.statChecker != null
                ? processor.statChecker.getPlaceSeriesSummaryMap()
                : Collections.emptyMap(),
            processor.logCtx.getRuntimeMetadata().orElse(null));
      }
      return retVal;
    } finally {
      processor.shutdown();
    }
  }

  private Processor(Args args, int csvChunkBytes, int mcfChunkBytes, long mcfStreamThresholdBytes) {
    logger.info("Command options: " + args.toString());
    logger.info("Tool Version: " + RuntimeMetadataUtil.getToolVersion(Processor.class));
    RuntimeMetadataUtil.getToolGitCommitHash()
        .ifPresent(hash -> logger.info("Tool Git Commit Hash: " + hash));
    RuntimeMetadataUtil.getToolBuildTimestamp()
        .ifPresent(timestamp -> logger.info("Tool Build Timestamp: " + timestamp));
    RuntimeMetadataUtil.getJavaVersion()
        .ifPresent(version -> logger.info("Java Version: " + version));

    this.args = args;
    this.logCtx =
        new LogWrapper(Debug.Log.newBuilder().setCommandArgs(args.toProto()), args.outputDir);

    // we initialize an httpClient regardless of args.doExistenceChecks
    // because other features might still make API calls
    this.httpClient = ApiHelper.newDefaultHttpClient();
    if (args.doExistenceChecks) {
      existenceChecker = new ExistenceChecker(this.httpClient, args.verbose, logCtx);
    }
    if (args.resolutionMode == Args.ResolutionMode.FULL) {
      idResolver =
          new ExternalIdResolver(
              this.httpClient, args.doCoordinatesResolution, args.verbose, logCtx);
    }
    statVarState = new StatVarState(this.httpClient, logCtx);
    if (args.doStatChecks) {
      Set<String> samplePlaces =
          args.samplePlaces == null ? null : new HashSet<>(args.samplePlaces);
      statChecker =
          new StatChecker(
              logCtx, samplePlaces, statVarState, existenceChecker, args.checkMeasurementResult);
    }
    this.statsBridge = new StatsBridge(statChecker);
    this.statsBridge.configureSpillDirectory(args.outputDir);
    this.statsBridge.configureSpillFinalizeThreads(args.numThreads);
    this.execService = Executors.newFixedThreadPool(Math.max(1, args.numThreads));
    this.tableProcessor =
        new ParallelTableProcessor(
            args,
            execService,
            logCtx,
            existenceChecker,
            idResolver,
            statVarState,
            statsBridge,
            csvChunkBytes);
    this.mcfProcessor =
        new ParallelMcfProcessor(
            args,
            execService,
            logCtx,
            existenceChecker,
            idResolver,
            statVarState,
            statsBridge,
            mcfChunkBytes,
            mcfStreamThresholdBytes);
  }

  private void shutdown() {
    closeExistenceChecker();
    if (statChecker != null) {
      statChecker.close();
    }
    execService.shutdown();
    try {
      if (!execService.awaitTermination(5, TimeUnit.SECONDS)) {
        execService.shutdownNow();
      }
    } catch (InterruptedException ie) {
      execService.shutdownNow();
      Thread.currentThread().interrupt();
    }
  }

  private void closeExistenceChecker() {
    if (existenceChecker != null) {
      existenceChecker.close();
    }
  }

  private void emitTableSuccessCounters(StatsBridge.ConsistencyAdjustments adj) {
    long finalRowSuccesses = tableProcessor.getTotalRowSuccesses() - adj.failedRows;
    long finalNodeSuccesses = tableProcessor.getTotalNodeSuccesses() - adj.failedNodes;
    long finalPvSuccesses = tableProcessor.getTotalPvSuccesses() - adj.failedPvs;
    logCtx.incrementInfoCounterBy("NumRowSuccesses", finalRowSuccesses);
    logCtx.incrementInfoCounterBy("NumNodeSuccesses", finalNodeSuccesses);
    logCtx.incrementInfoCounterBy("NumPVSuccesses", finalPvSuccesses);
  }

  private void processInstanceNodes()
      throws IOException, DCTooManyFailuresException, InterruptedException {
    if (args.fileGroup instanceof McfFileGroup) {
      List<File> mcfFiles = ((McfFileGroup) args.fileGroup).getMcfs();
      mcfProcessor.processInstanceMcfFiles(mcfFiles, nodesForVariousChecks);
    } else if (args.fileGroup instanceof JsonLdFileGroup) {
      List<File> jsonLdFiles = ((JsonLdFileGroup) args.fileGroup).getJsonLds();
      for (File f : jsonLdFiles) {
        processJsonLdFile(f);
      }
    } else {
      throw new IllegalArgumentException(
          "Unsupported file group type for Instance MCF processing: "
              + args.fileGroup.getClass().getName());
    }
  }

  private void processJsonLdFile(File file)
      throws IOException, DCTooManyFailuresException, InterruptedException {
    if (args.verbose) logger.info("Checking {}", file.getName());
    long numNodesProcessed;
    try (InputStream is = new FileInputStream(file)) {
      Mcf.McfGraph n = JsonLdParser.parse(is);
      processLoadedGraph(n, Mcf.McfType.INSTANCE_MCF);
      numNodesProcessed = n.getNodesCount();
      logCtx.trackStatus(numNodesProcessed, "nodes processed");
    }
    logger.info("Checked {} with {} nodes", file.getName(), numNodesProcessed);
  }

  private void processTemplateNodes()
      throws IOException, DCTooManyFailuresException, InterruptedException {
    if (!(args.fileGroup instanceof McfFileGroup)) {
      throw new IllegalArgumentException("Template MCF processing requires an McfFileGroup.");
    }
    List<File> files = ((McfFileGroup) args.fileGroup).getTmcfs();
    for (File file : files) {
      long numNodesProcessed = 0;
      if (args.verbose) logger.info("Checking {}", file.getName());
      try (McfParser parser =
          McfParser.init(Mcf.McfType.TEMPLATE_MCF, file.getPath(), false, logCtx)) {
        Mcf.McfGraph n;
        while ((n = parser.parseNextNode()) != null) {
          processLoadedGraph(n, Mcf.McfType.TEMPLATE_MCF);
          numNodesProcessed++;
          if (!logCtx.trackStatus(1, "nodes processed")) {
            throw new DCTooManyFailuresException("encountered too many failures");
          }
        }
      }
      logger.info("Checked {} with {} nodes", file.getName(), numNodesProcessed);
    }
  }

  private void processLoadedGraph(Mcf.McfGraph n, Mcf.McfType type)
      throws IOException, InterruptedException {
    n = McfMutator.mutateIfNeeded(n, logCtx, /* isBaseDc= */ true, /* generateFallbacks= */ false);

    if (idResolver != null && type == Mcf.McfType.INSTANCE_MCF) {
      idResolver.addLocalGraph(n);
    }
    if (existenceChecker != null && type == Mcf.McfType.INSTANCE_MCF) {
      existenceChecker.addLocalGraph(n);
    } else {
      if (McfChecker.check(n, existenceChecker, statVarState, logCtx)) {
        numMcfNodeSuccesses += n.getNodesCount();
      }
    }
    if (args.checkMeasurementResult && type == Mcf.McfType.INSTANCE_MCF) {
      statVarState.addLocalGraph(n);
    }
    if (existenceChecker != null
        || args.resolutionMode != Args.ResolutionMode.NONE
        || statChecker != null) {
      nodesForVariousChecks.add(n);
    }
  }

  private void processTables()
      throws IOException, DCTooManyFailuresException, InterruptedException {
    McfFileGroup mcfGroup = (McfFileGroup) args.fileGroup;
    File tmcfFile = mcfGroup.getTmcf();
    if (args.verbose) {
      logger.info("TMCF " + tmcfFile.getName());
    }
    // Compile TMCF once per processTables() call (not once per CSV file).
    CompiledTmcf compiledTmcf = CompiledTmcf.compile(tmcfFile.getPath(), logCtx);
    tableProcessor.processTables(compiledTmcf, args.fileGroup.getCsvs());
  }

  // Called only when existenceChecker is enabled (in-memory mode).
  private void checkNodes() throws IOException, InterruptedException, DCTooManyFailuresException {
    mcfProcessor.checkInMemoryNodes(nodesForVariousChecks);
  }

  // Called only when resolution is enabled (in-memory mode).
  private Mcf.McfGraph resolveNodes() throws IOException {
    return mcfProcessor.resolveAndStreamInMemory(nodesForVariousChecks);
  }

  // Process all the CSV tables to load all external IDs.
  private void lookupExternalIds()
      throws IOException, InterruptedException, DCTooManyFailuresException {
    if (!(args.fileGroup instanceof McfFileGroup)) {
      logger.info("Skipping external ID lookup for non-MCF file group.");
      return;
    }
    LogWrapper dummyLog = new LogWrapper(Debug.Log.newBuilder());
    logger.info("Processing External IDs from Instance MCF nodes");
    if (mcfProcessor.isStreamingActive()) {
      mcfProcessor.submitStreamingExternalIds(dummyLog);
    } else {
      for (var g : nodesForVariousChecks) {
        for (var idAndNode : g.getNodesMap().entrySet()) {
          if (McfUtil.isResolvableType(idAndNode.getValue())) {
            idResolver.submitNode(idAndNode.getValue());
          }
        }
        if (!dummyLog.trackStatus(g.getNodesCount(), "nodes processed")) {
          System.err.println("Too Many Errors ::\n" + dummyLog.dumpLog());
          throw new DCTooManyFailuresException("encountered too many failures");
        }
      }
    }

    List<File> csvs = args.fileGroup.getCsvs();
    if (!csvs.isEmpty()) {
      logger.info(
          "Loading and Processing External IDs from Table MCF files (with numThreads="
              + args.numThreads
              + ")");
      CompiledTmcf dummyCompiledTmcf =
          CompiledTmcf.compile(((McfFileGroup) args.fileGroup).getTmcf().getPath(), dummyLog);
      tableProcessor.lookupExternalIdsFromTables(dummyCompiledTmcf, csvs, dummyLog);
    }

    idResolver.drainRemoteCalls();
  }

  private void checkStats() throws IOException, InterruptedException {
    if (statChecker == null) return;
    logger.info("Performing stats checks");
    statChecker.check();
    statChecker.fetchSamplePlaceNames(httpClient);
  }

  static class DCTooManyFailuresException extends Exception {
    public DCTooManyFailuresException(String message) {
      super(message);
    }
  }
}
