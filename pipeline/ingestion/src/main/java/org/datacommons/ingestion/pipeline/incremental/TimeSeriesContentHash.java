// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.datacommons.ingestion.pipeline.incremental;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.datacommons.ingestion.data.DateValue;

/**
 * Deterministic 16-byte content hashing and append-only prefix checks for {@code TimeSeries}
 * incremental diffing.
 */
public final class TimeSeriesContentHash {
  public static final int HASH_LENGTH_BYTES = 16;

  private TimeSeriesContentHash() {}

  /**
   * Sorts and deduplicates observations by {@code date ASC} (last value wins on duplicate date).
   */
  public static List<DateValue> sortAndDedupe(Iterable<DateValue> observations) {
    TreeMap<String, String> byDate = new TreeMap<>();
    for (DateValue dv : observations) {
      if (dv != null && dv.getDate() != null) {
        byDate.put(dv.getDate(), dv.getValue() != null ? dv.getValue() : "");
      }
    }
    List<DateValue> sorted = new ArrayList<>(byDate.size());
    for (Map.Entry<String, String> e : byDate.entrySet()) {
      sorted.add(new DateValue(e.getKey(), e.getValue()));
    }
    return sorted;
  }

  /** Returns the lexicographically largest date in {@code sortedObs}, or {@code null} if empty. */
  public static String computeMaxDate(List<DateValue> sortedObs) {
    if (sortedObs == null || sortedObs.isEmpty()) {
      return null;
    }
    return sortedObs.get(sortedObs.size() - 1).getDate();
  }

  /**
   * Computes a 16-byte truncated SHA-256 hash over {@code entitiesJson}, {@code facetJson}, and
   * {@code sortedObs} (which must already be sorted by {@code date ASC}).
   */
  public static byte[] computeHash(
      String entitiesJson, String facetJson, List<DateValue> sortedObs) {
    MessageDigest md;
    try {
      md = MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 unavailable", e);
    }
    updateLengthPrefixed(md, entitiesJson);
    updateLengthPrefixed(md, facetJson);
    if (sortedObs != null) {
      for (DateValue dv : sortedObs) {
        updateLengthPrefixed(md, dv.getDate());
        updateLengthPrefixed(md, dv.getValue());
      }
    }
    return Arrays.copyOf(md.digest(), HASH_LENGTH_BYTES);
  }

  /**
   * Returns {@code true} iff {@code sortedObs} is a pure append strictly after {@code oldMaxDate}
   * whose prefix ({@code date <= oldMaxDate}) hashes identically to {@code oldHash}.
   *
   * <p>When true, zero existing {@code Observation} rows changed or were deleted, so only {@link
   * #tailAfter(List, String)} needs to be written (with zero Spanner Observation reads).
   */
  public static boolean isAppendOnlyMatch(
      String entitiesJson,
      String facetJson,
      List<DateValue> sortedObs,
      byte[] oldHash,
      String oldMaxDate) {
    if (oldHash == null || oldMaxDate == null || sortedObs == null || sortedObs.isEmpty()) {
      return false;
    }
    String newMaxDate = computeMaxDate(sortedObs);
    if (newMaxDate == null || newMaxDate.compareTo(oldMaxDate) <= 0) {
      return false;
    }
    List<DateValue> prefix = new ArrayList<>();
    for (DateValue dv : sortedObs) {
      if (dv.getDate().compareTo(oldMaxDate) <= 0) {
        prefix.add(dv);
      } else {
        break;
      }
    }
    byte[] prefixHash = computeHash(entitiesJson, facetJson, prefix);
    return Arrays.equals(prefixHash, oldHash);
  }

  /** Returns all observations from {@code sortedObs} with {@code date > oldMaxDate}. */
  public static List<DateValue> tailAfter(List<DateValue> sortedObs, String oldMaxDate) {
    List<DateValue> tail = new ArrayList<>();
    for (DateValue dv : sortedObs) {
      if (dv.getDate().compareTo(oldMaxDate) > 0) {
        tail.add(dv);
      }
    }
    return tail;
  }

  private static void updateLengthPrefixed(MessageDigest md, String s) {
    byte[] bytes = (s != null ? s : "").getBytes(StandardCharsets.UTF_8);
    md.update(ByteBuffer.allocate(4).putInt(bytes.length).array());
    md.update(bytes);
  }
}
