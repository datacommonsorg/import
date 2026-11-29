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

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import org.datacommons.proto.Mcf;
import org.datacommons.util.LogWrapper;
import org.datacommons.util.StatChecker;

/**
 * Integration seam between the parallel Reader -> Workers -> Ordered Committer pipeline and {@link
 * StatChecker}.
 *
 * <p>Currently delegates to {@link StatChecker#extractStatsFromGraph(Mcf.McfGraph)} and {@link
 * StatChecker#checkSvObsInGraph(Mcf.McfGraph)} strictly in input order on the committer thread.
 *
 * <p>Designed for drop-in hookup with chunked/spilled {@link StatChecker} APIs:
 *
 * <ol>
 *   <li>{@link #configureSpillDirectory(Path)} -> call {@code statChecker.setSpillDirectory(dir)}.
 *   <li>{@link ChunkAccumulator} -> hold {@code StatChecker.ChunkStats} created via {@code
 *       statChecker.newChunkStats()}, calling {@code chunkStats.addRow(...)} directly on workers
 *       without retaining {@link Mcf.McfGraph}s.
 *   <li>{@link #commitChunk(ChunkAccumulator, LogWrapper)} -> call {@code
 *       statChecker.mergeChunk(acc.chunkStats, logCtx)} on the committer.
 *   <li>{@link #finalizeConsistencyCheck(LogWrapper)} -> call {@code
 *       statChecker.finalizeConsistencyCheck(logCtx)} and return its adjustments.
 * </ol>
 */
final class StatsBridge {
  private final StatChecker statChecker;

  StatsBridge(StatChecker statChecker) {
    this.statChecker = statChecker;
  }

  boolean isEnabled() {
    return statChecker != null;
  }

  void configureSpillDirectory(Path spillParentDir) {
    // Hook: if (statChecker != null) statChecker.setSpillDirectory(spillParentDir);
  }

  /** Creates a worker-local accumulator for one chunk. */
  ChunkAccumulator newChunkAccumulator() {
    return new ChunkAccumulator(statChecker != null);
  }

  /**
   * Commits one chunk's stats strictly in input order on the committer thread, returning exact
   * success counts for rows in this chunk.
   */
  RowSuccessCounts commitChunk(ChunkAccumulator acc, LogWrapper logCtx) {
    if (acc == null) {
      return RowSuccessCounts.ZERO;
    }
    if (statChecker == null) {
      return new RowSuccessCounts(acc.fastRowSuccesses, acc.fastNodeSuccesses, acc.fastPvSuccesses);
    }

    long rowSuccesses = 0;
    long nodeSuccesses = 0;
    long pvSuccesses = 0;
    ArrayList<RowStatInput> rows = acc.rows;
    if (rows != null) {
      for (int i = 0; i < rows.size(); i++) {
        RowStatInput r = rows.get(i);
        boolean consistencyOk = true;
        if (r.graph != null) {
          statChecker.extractStatsFromGraph(r.graph);
          consistencyOk = statChecker.checkSvObsInGraph(r.graph);
        }
        if (r.mcfChecksPassed && consistencyOk) {
          rowSuccesses++;
          nodeSuccesses += r.nodeCount;
          pvSuccesses += r.pvCount;
        }
      }
    }
    return new RowSuccessCounts(rowSuccesses, nodeSuccesses, pvSuccesses);
  }

  /** Processes one resolved instance MCF graph (e.g. from standalone .mcf files) in input order. */
  void processInstanceGraph(Mcf.McfGraph graph) {
    if (statChecker == null || graph == null || graph.getNodesCount() == 0) {
      return;
    }
    statChecker.extractStatsFromGraph(graph);
    statChecker.checkSvObsInGraph(graph);
  }

  /**
   * Finalizes any deferred/spilled consistency checks after all instance MCF and CSV rows have been
   * processed.
   */
  ConsistencyAdjustments finalizeConsistencyCheck(LogWrapper logCtx) throws IOException {
    // Hook: delegate to statChecker.finalizeConsistencyCheck(logCtx).
    return ConsistencyAdjustments.ZERO;
  }

  static final class ChunkAccumulator {
    private final boolean statsEnabled;
    private ArrayList<RowStatInput> rows;
    private long fastRowSuccesses;
    private long fastNodeSuccesses;
    private long fastPvSuccesses;

    ChunkAccumulator(boolean statsEnabled) {
      this.statsEnabled = statsEnabled;
      this.rows = statsEnabled ? new ArrayList<>() : null;
    }

    void addRow(
        Mcf.McfGraph resolvedGraph,
        String fileName,
        long lineNumber,
        boolean mcfChecksPassed,
        int nodeCount,
        int pvCount) {
      if (!statsEnabled) {
        if (mcfChecksPassed) {
          fastRowSuccesses++;
          fastNodeSuccesses += nodeCount;
          fastPvSuccesses += pvCount;
        }
        return;
      }
      Mcf.McfGraph graphToKeep =
          resolvedGraph != null && resolvedGraph.getNodesCount() > 0 ? resolvedGraph : null;
      rows.add(new RowStatInput(graphToKeep, mcfChecksPassed, nodeCount, pvCount));
    }

    /** Marks a previously added row as failed when a deferred StatVarState check fails. */
    void markRowFailed(int rowIndex, boolean wasPreviouslyPassed, int nodeCount, int pvCount) {
      if (!wasPreviouslyPassed) {
        return;
      }
      if (!statsEnabled) {
        fastRowSuccesses--;
        fastNodeSuccesses -= nodeCount;
        fastPvSuccesses -= pvCount;
      } else if (rows != null && rowIndex >= 0 && rowIndex < rows.size()) {
        rows.get(rowIndex).mcfChecksPassed = false;
      }
    }
  }

  private static final class RowStatInput {
    final Mcf.McfGraph graph;
    boolean mcfChecksPassed;
    final int nodeCount;
    final int pvCount;

    RowStatInput(Mcf.McfGraph graph, boolean mcfChecksPassed, int nodeCount, int pvCount) {
      this.graph = graph;
      this.mcfChecksPassed = mcfChecksPassed;
      this.nodeCount = nodeCount;
      this.pvCount = pvCount;
    }
  }

  static final class RowSuccessCounts {
    static final RowSuccessCounts ZERO = new RowSuccessCounts(0, 0, 0);

    final long rows;
    final long nodes;
    final long pvs;

    RowSuccessCounts(long rows, long nodes, long pvs) {
      this.rows = rows;
      this.nodes = nodes;
      this.pvs = pvs;
    }
  }

  static final class ConsistencyAdjustments {
    static final ConsistencyAdjustments ZERO = new ConsistencyAdjustments(0, 0, 0, 0);

    final long failedRows;
    final long failedNodes;
    final long failedPvs;
    final long inconsistentObsCount;

    ConsistencyAdjustments(
        long failedRows, long failedNodes, long failedPvs, long inconsistentObsCount) {
      this.failedRows = failedRows;
      this.failedNodes = failedNodes;
      this.failedPvs = failedPvs;
      this.inconsistentObsCount = inconsistentObsCount;
    }
  }
}
