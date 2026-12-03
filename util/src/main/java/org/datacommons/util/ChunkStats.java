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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.datacommons.proto.LogLocation.Location;
import org.datacommons.proto.Mcf;
import org.datacommons.proto.Mcf.McfGraph;
import org.datacommons.proto.Mcf.ValueType;

/**
 * Worker-local, non-thread-safe statistics accumulator for a chunk of rows.
 *
 * <p>Created per chunk via {@link StatChecker#newChunkStats()}, populated on a worker thread via
 * {@link #addRow(McfGraph, String, long, boolean, int, int)}, and merged in strict input order on
 * the committer thread via {@link StatChecker#mergeChunk(ChunkStats, LogWrapper)}.
 *
 * <p>Performs all protobuf field extraction, FarmHash64 fingerprinting, float/double parsing,
 * chunk-local place/date deduplication, and finalized-bucket sample filtering on worker threads so
 * the committer stays fast and lock-free.
 */
public final class ChunkStats {
  private final boolean shouldGenerateSamplePlaces;
  private final Set<String> explicitSamplePlaces;
  private final ConcurrentHashMap<String, Set<String>> finalizedFullBuckets;

  private final SvObsConsistencyIndex.FingerprintBuffer fpBuf =
      new SvObsConsistencyIndex.FingerprintBuffer();

  final StringDictionary localPlaces = new StringDictionary();
  final StringDictionary localSvs = new StringDictionary();
  final StringDictionary localDates = new StringDictionary();
  final StringDictionary localFiles = new StringDictionary();

  // Preserves exact first-seen StatVar insertion order within the chunk.
  final LinkedHashMap<String, ChunkSvSummary> svSummaries = new LinkedHashMap<>();

  // Sample observations retained for either finalized sample places or still-unfinalized buckets.
  final ArrayList<SampleObs> sampleObs = new ArrayList<>();

  // Per-row metadata indexed by chunk-local row index [0, numRows).
  int numRows;
  boolean[] rowMcfPassed = new boolean[64];
  int[] rowNodeCounts = new int[64];
  int[] rowPvCounts = new int[64];

  // Parallel primitive arrays of numeric SVObs consistency records extracted in this chunk.
  int numConsistencyObs;
  long[] obsFp = new long[64];
  int[] obsFloatBits = new int[64];
  int[] obsRowIdx = new int[64];
  int[] obsLocalPlaceId = new int[64];
  int[] obsLocalSvId = new int[64];
  int[] obsLocalDateId = new int[64];
  int[] obsLocalFileId = new int[64];
  long[] obsLineNumber = new long[64];

  // Single-entry cache for typeless namespace extraction to avoid repeated substring allocations.
  private String lastTypelessNs = "";

  ChunkStats(
      boolean shouldGenerateSamplePlaces,
      Set<String> explicitSamplePlaces,
      ConcurrentHashMap<String, Set<String>> finalizedFullBuckets) {
    this.shouldGenerateSamplePlaces = shouldGenerateSamplePlaces;
    this.explicitSamplePlaces = explicitSamplePlaces;
    this.finalizedFullBuckets = finalizedFullBuckets;
  }

  /**
   * Extracts per-SV summaries, candidate sample-place series observations, and SVObs value
   * consistency records for one resolved row graph.
   */
  public void addRow(
      Mcf.McfGraph resolvedGraph,
      String fileName,
      long lineNumber,
      boolean mcfChecksPassed,
      int nodeCount,
      int pvCount) {
    int rowIdx = numRows++;
    ensureRowCapacity(numRows);
    rowMcfPassed[rowIdx] = mcfChecksPassed;
    rowNodeCounts[rowIdx] = nodeCount;
    rowPvCounts[rowIdx] = pvCount;

    if (resolvedGraph == null || resolvedGraph.getNodesCount() == 0) {
      return;
    }

    for (McfGraph.PropertyValues node : resolvedGraph.getNodesMap().values()) {
      String svDcid = McfUtil.getPropVal(node, Vocabulary.VARIABLE_MEASURED);
      String placeDcid = McfUtil.getPropVal(node, Vocabulary.OBSERVATION_ABOUT);
      boolean hasSv = !svDcid.isEmpty();
      boolean hasPlace = !placeDcid.isEmpty();

      McfGraph.Values valueVals = node.getPvsOrDefault(Vocabulary.VALUE, null);
      McfGraph.TypedValue valueTv =
          (valueVals != null && valueVals.getTypedValuesCount() > 0)
              ? valueVals.getTypedValues(0)
              : null;
      boolean isNumberSvObs =
          valueTv != null
              && valueTv.getType() == ValueType.NUMBER
              && hasStatVarObservationType(node);

      if (!hasSv && !hasPlace && !isNumberSvObs) {
        continue;
      }

      String obsDate = McfUtil.getPropVal(node, Vocabulary.OBSERVATION_DATE);
      String mMethod = McfUtil.getPropVal(node, Vocabulary.MEASUREMENT_METHOD);
      String obsPeriod = McfUtil.getPropVal(node, Vocabulary.OBSERVATION_PERIOD);
      String scalingFactor = McfUtil.getPropVal(node, Vocabulary.SCALING_FACTOR);
      String unit = McfUtil.getPropVal(node, Vocabulary.UNIT);

      String rawValueStr = valueTv != null ? valueTv.getValue() : "";
      String strippedValueStr = valueTv != null ? McfUtil.stripNamespace(rawValueStr) : "";

      int localPlaceId = -1;
      int localDateId = -1;
      int localSvId = -1;

      if (hasSv) {
        localPlaceId = localPlaces.getOrAdd(placeDcid);
        localDateId = localDates.getOrAdd(obsDate);
        ChunkSvSummary svSummary = svSummaries.computeIfAbsent(svDcid, k -> new ChunkSvSummary());
        svSummary.numObservations++;
        if (!strippedValueStr.isEmpty()) {
          try {
            double val = Double.parseDouble(strippedValueStr);
            svSummary.minValue = Math.min(svSummary.minValue, val);
            svSummary.maxValue = Math.max(svSummary.maxValue, val);
          } catch (NumberFormatException ignored) {
            // Ignore if the value is not a number.
          }
        }
        svSummary.placeIds.add(localPlaceId);
        svSummary.addDate(localDateId, obsDate);
        svSummary.mMethods.add(mMethod);
        svSummary.units.add(unit);
        svSummary.scalingFactors.add(scalingFactor);
        svSummary.observationPeriods.add(obsPeriod);
      }

      if (hasPlace && valueTv != null && mayBeSamplePlace(placeDcid)) {
        if (localPlaceId < 0) {
          localPlaceId = localPlaces.getOrAdd(placeDcid);
        }
        if (localDateId < 0) {
          localDateId = localDates.getOrAdd(obsDate);
        }
        if (localSvId < 0) {
          localSvId = localSvs.getOrAdd(svDcid);
        }

        int locCount = node.getLocationsCount();
        byte locMode = 0;
        int sampleFileId = -1;
        long sampleLine = 0L;
        List<Location> multiLocations = null;
        if (locCount == 1) {
          Location loc = node.getLocations(0);
          if (loc.hasFile() && loc.hasLineNumber()) {
            locMode = 1;
            sampleFileId = localFiles.getOrAdd(loc.getFile());
            sampleLine = loc.getLineNumber();
          } else {
            locMode = 2;
            multiLocations = node.getLocationsList();
          }
        } else if (locCount > 1) {
          locMode = 2;
          multiLocations = node.getLocationsList();
        }

        sampleObs.add(
            new SampleObs(
                localPlaceId,
                localSvId,
                localDateId,
                mMethod,
                obsPeriod,
                scalingFactor,
                unit,
                valueTv.getType(),
                rawValueStr,
                valueTv.hasColumn() ? valueTv.getColumn() : null,
                locMode,
                sampleFileId,
                sampleLine,
                multiLocations));
      }

      if (isNumberSvObs) {
        float floatVal;
        try {
          floatVal = Float.parseFloat(strippedValueStr);
        } catch (NumberFormatException e) {
          // Safely skip non-float NUMBER values (e.g. boolean "true"/"false") without NPE.
          continue;
        }
        long fp =
            fpBuf.compute(placeDcid, svDcid, mMethod, obsPeriod, scalingFactor, unit, obsDate);
        int floatBits = SvObsConsistencyIndex.floatToCanonicalBits(floatVal);

        if (localPlaceId < 0) {
          localPlaceId = localPlaces.getOrAdd(placeDcid);
        }
        if (localSvId < 0) {
          localSvId = localSvs.getOrAdd(svDcid);
        }
        if (localDateId < 0) {
          localDateId = localDates.getOrAdd(obsDate);
        }

        String locFile;
        long locLine;
        if (node.getLocationsCount() > 0) {
          Location loc = node.getLocations(0);
          locFile = loc.getFile();
          locLine = loc.getLineNumber();
        } else if (fileName != null && !fileName.isEmpty()) {
          locFile = fileName;
          locLine = lineNumber;
        } else {
          locFile = "FileNotSet.idk";
          locLine = -1L;
        }
        int localFileId = localFiles.getOrAdd(locFile);

        int obsIdx = numConsistencyObs++;
        ensureObsCapacity(numConsistencyObs);
        obsFp[obsIdx] = fp;
        obsFloatBits[obsIdx] = floatBits;
        obsRowIdx[obsIdx] = rowIdx;
        obsLocalPlaceId[obsIdx] = localPlaceId;
        obsLocalSvId[obsIdx] = localSvId;
        obsLocalDateId[obsIdx] = localDateId;
        obsLocalFileId[obsIdx] = localFileId;
        obsLineNumber[obsIdx] = locLine;
      }
    }
  }

  public int getRowCount() {
    return numRows;
  }

  public void markRowMcfFailed(int rowIndex) {
    if (rowIndex >= 0 && rowIndex < numRows) {
      rowMcfPassed[rowIndex] = false;
    }
  }

  public boolean getRowMcfPassed(int rowIndex) {
    return rowMcfPassed[rowIndex];
  }

  public int getRowNodeCount(int rowIndex) {
    return rowNodeCounts[rowIndex];
  }

  public int getRowPvCount(int rowIndex) {
    return rowPvCounts[rowIndex];
  }

  /**
   * Returns {@code false} only when {@code placeDcid} is provably NOT a sample place (either
   * explicit sample places were provided and exclude it, or its sample bucket was already filled
   * and finalized by earlier chunks and excludes it).
   */
  private boolean mayBeSamplePlace(String placeDcid) {
    if (!shouldGenerateSamplePlaces) {
      return explicitSamplePlaces != null && explicitSamplePlaces.contains(placeDcid);
    }
    String bucketKey = resolveBucketKey(placeDcid);
    Set<String> fullSet = finalizedFullBuckets.get(bucketKey);
    if (fullSet != null) {
      return fullSet.contains(placeDcid);
    }
    return true;
  }

  private String resolveBucketKey(String placeDcid) {
    int slash = placeDcid.indexOf('/');
    if (slash < 0) {
      return "";
    }
    if (slash == 5 && placeDcid.regionMatches(0, "geoId", 0, 5)) {
      return StatChecker.geoIdBucketKey(placeDcid.length());
    }
    if (slash == 4 && placeDcid.regionMatches(0, "nuts", 0, 4)) {
      return StatChecker.nutsBucketKey(placeDcid.length());
    }
    if (slash == 0) {
      return "";
    }
    if (slash == lastTypelessNs.length() && placeDcid.regionMatches(0, lastTypelessNs, 0, slash)) {
      return lastTypelessNs;
    }
    String ns = placeDcid.substring(0, slash);
    lastTypelessNs = ns;
    return ns;
  }

  static boolean hasStatVarObservationType(McfGraph.PropertyValues node) {
    McfGraph.Values typeVals = node.getPvsOrDefault(Vocabulary.TYPE_OF, null);
    if (typeVals == null) {
      return false;
    }
    int count = typeVals.getTypedValuesCount();
    for (int i = 0; i < count; i++) {
      String raw = typeVals.getTypedValues(i).getValue();
      if (Vocabulary.STAT_VAR_OBSERVATION_TYPE.equals(McfUtil.stripNamespace(raw))) {
        return true;
      }
    }
    return false;
  }

  private void ensureRowCapacity(int needed) {
    if (needed <= rowMcfPassed.length) {
      return;
    }
    int newCap = Math.max(needed, rowMcfPassed.length << 1);
    rowMcfPassed = Arrays.copyOf(rowMcfPassed, newCap);
    rowNodeCounts = Arrays.copyOf(rowNodeCounts, newCap);
    rowPvCounts = Arrays.copyOf(rowPvCounts, newCap);
  }

  private void ensureObsCapacity(int needed) {
    if (needed <= obsFp.length) {
      return;
    }
    int newCap = Math.max(needed, obsFp.length << 1);
    obsFp = Arrays.copyOf(obsFp, newCap);
    obsFloatBits = Arrays.copyOf(obsFloatBits, newCap);
    obsRowIdx = Arrays.copyOf(obsRowIdx, newCap);
    obsLocalPlaceId = Arrays.copyOf(obsLocalPlaceId, newCap);
    obsLocalSvId = Arrays.copyOf(obsLocalSvId, newCap);
    obsLocalDateId = Arrays.copyOf(obsLocalDateId, newCap);
    obsLocalFileId = Arrays.copyOf(obsLocalFileId, newCap);
    obsLineNumber = Arrays.copyOf(obsLineNumber, newCap);
  }

  static final class ChunkSvSummary {
    long numObservations;
    double minValue = Double.MAX_VALUE;
    double maxValue = Double.MIN_VALUE;
    final CompactIntSet placeIds = new CompactIntSet();
    final CompactIntSet dateIds = new CompactIntSet();
    String minDate;
    String maxDate;
    // LinkedHashSet preserves exact first-seen insertion order within the chunk so merging chunks
    // in order produces identical HashSet.toString() output to sequential execution.
    final LinkedHashSet<String> mMethods = new LinkedHashSet<>();
    final LinkedHashSet<String> units = new LinkedHashSet<>();
    final LinkedHashSet<String> scalingFactors = new LinkedHashSet<>();
    final LinkedHashSet<String> observationPeriods = new LinkedHashSet<>();

    void addDate(int localDateId, String dateStr) {
      if (dateIds.add(localDateId)) {
        if (minDate == null || dateStr.compareTo(minDate) < 0) {
          minDate = dateStr;
        }
        if (maxDate == null || dateStr.compareTo(maxDate) > 0) {
          maxDate = dateStr;
        }
      }
    }
  }

  static final class SampleObs {
    final int localPlaceId;
    final int localSvId;
    final int localDateId;
    final String mMethod;
    final String obsPeriod;
    final String scalingFactor;
    final String unit;
    final ValueType valueType;
    final String rawValue;
    final String column;
    final byte locMode;
    final int localFileId;
    final long lineNumber;
    final List<Location> multiLocations;

    SampleObs(
        int localPlaceId,
        int localSvId,
        int localDateId,
        String mMethod,
        String obsPeriod,
        String scalingFactor,
        String unit,
        ValueType valueType,
        String rawValue,
        String column,
        byte locMode,
        int localFileId,
        long lineNumber,
        List<Location> multiLocations) {
      this.localPlaceId = localPlaceId;
      this.localSvId = localSvId;
      this.localDateId = localDateId;
      this.mMethod = mMethod;
      this.obsPeriod = obsPeriod;
      this.scalingFactor = scalingFactor;
      this.unit = unit;
      this.valueType = valueType;
      this.rawValue = rawValue;
      this.column = column;
      this.locMode = locMode;
      this.localFileId = localFileId;
      this.lineNumber = lineNumber;
      this.multiLocations = multiLocations;
    }
  }
}
