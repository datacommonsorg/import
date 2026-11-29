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
import org.datacommons.proto.Mcf;
import org.datacommons.util.ChunkStats;
import org.datacommons.util.LogWrapper;
import org.datacommons.util.StatChecker;

/**
 * Integration seam between the parallel Reader -> Workers -> Ordered Committer pipeline and {@link
 * StatChecker}.
 *
 * <p>Delegates worker-local row extraction to {@link ChunkStats} (created via {@link
 * StatChecker#newChunkStats()}) without retaining {@link Mcf.McfGraph}s across chunks, merges
 * chunks strictly in input order via {@link StatChecker#mergeChunk(ChunkStats, LogWrapper)}, and
 * finalizes any spilled SVObs consistency partitions via {@link
 * StatChecker#finalizeConsistencyCheck(LogWrapper)}.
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
    if (statChecker != null) {
      statChecker.setSpillDirectory(spillParentDir);
    }
  }

  void configureSpillFinalizeThreads(int maxThreads) {
    if (statChecker != null) {
      statChecker.setSpillFinalizeThreads(maxThreads);
    }
  }

  /** Creates a worker-local accumulator for one chunk. */
  ChunkAccumulator newChunkAccumulator() {
    return new ChunkAccumulator(statChecker != null ? statChecker.newChunkStats() : null);
  }

  /**
   * Commits one chunk's stats strictly in input order on the committer thread, returning exact
   * success counts for rows in this chunk (before any retroactive spill deductions returned by
   * {@link #finalizeConsistencyCheck(LogWrapper)}).
   */
  RowSuccessCounts commitChunk(ChunkAccumulator acc, LogWrapper logCtx) {
    if (acc == null) {
      return RowSuccessCounts.ZERO;
    }
    if (statChecker == null || acc.chunkStats == null) {
      return new RowSuccessCounts(acc.fastRowSuccesses, acc.fastNodeSuccesses, acc.fastPvSuccesses);
    }

    ChunkStats cs = acc.chunkStats;
    boolean[] rowPassed = statChecker.mergeChunk(cs, logCtx);
    long rowSuccesses = 0;
    long nodeSuccesses = 0;
    long pvSuccesses = 0;
    int numRows = cs.getRowCount();
    for (int r = 0; r < numRows; r++) {
      if (cs.getRowMcfPassed(r) && rowPassed[r]) {
        rowSuccesses++;
        nodeSuccesses += cs.getRowNodeCount(r);
        pvSuccesses += cs.getRowPvCount(r);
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
    statChecker.checkSvObsInGraph(graph, /* trackRowSuccessAdjustment= */ false);
  }

  /**
   * Finalizes any deferred/spilled consistency checks after all instance MCF and CSV rows have been
   * processed.
   */
  ConsistencyAdjustments finalizeConsistencyCheck(LogWrapper logCtx) throws IOException {
    if (statChecker == null) {
      return ConsistencyAdjustments.ZERO;
    }
    StatChecker.ConsistencyAdjustments adj = statChecker.finalizeConsistencyCheck(logCtx);
    if (adj == null) {
      return ConsistencyAdjustments.ZERO;
    }
    return new ConsistencyAdjustments(
        adj.failedRows, adj.failedNodes, adj.failedPvs, adj.inconsistentObsCount);
  }

  static final class ChunkAccumulator {
    private final ChunkStats chunkStats;
    private long fastRowSuccesses;
    private long fastNodeSuccesses;
    private long fastPvSuccesses;

    ChunkAccumulator(ChunkStats chunkStats) {
      this.chunkStats = chunkStats;
    }

    void addRow(
        Mcf.McfGraph resolvedGraph,
        String fileName,
        long lineNumber,
        boolean mcfChecksPassed,
        int nodeCount,
        int pvCount) {
      if (chunkStats == null) {
        if (mcfChecksPassed) {
          fastRowSuccesses++;
          fastNodeSuccesses += nodeCount;
          fastPvSuccesses += pvCount;
        }
        return;
      }
      chunkStats.addRow(resolvedGraph, fileName, lineNumber, mcfChecksPassed, nodeCount, pvCount);
    }

    /** Marks a previously added row as failed when a deferred StatVarState check fails. */
    void markRowFailed(int rowIndex, boolean wasPreviouslyPassed, int nodeCount, int pvCount) {
      if (!wasPreviouslyPassed) {
        return;
      }
      if (chunkStats == null) {
        fastRowSuccesses--;
        fastNodeSuccesses -= nodeCount;
        fastPvSuccesses -= pvCount;
      } else {
        chunkStats.markRowMcfFailed(rowIndex);
      }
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
