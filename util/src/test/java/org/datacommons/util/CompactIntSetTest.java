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

import static org.junit.Assert.*;

import java.util.HashSet;
import java.util.Random;
import java.util.Set;
import org.junit.Test;

public class CompactIntSetTest {

  @Test
  public void rejectsNegativeValues() {
    CompactIntSet set = new CompactIntSet();
    try {
      set.add(-1);
      fail("Expected IllegalArgumentException for negative int");
    } catch (IllegalArgumentException expected) {
      // Expected.
    }
    assertFalse(set.contains(-1));
  }

  @Test
  public void tinySparseDenseTransitionsExact() {
    CompactIntSet set = new CompactIntSet();
    Set<Integer> ref = new HashSet<>();

    // Mode 1: tiny (0..15)
    for (int i = 0; i < 16; i++) {
      assertTrue(set.add(i));
      assertFalse(set.add(i));
      ref.add(i);
    }
    assertEquals(16, set.size());
    assertMatchesReference(set, ref);

    // Mode 2: sparse (16..2047, including 65535 boundary in chunk 0 and 65536 in chunk 1)
    assertTrue(set.add(65535));
    ref.add(65535);
    assertTrue(set.add(65536));
    ref.add(65536);
    for (int i = 16; i < 2047; i++) {
      assertTrue(set.add(i));
      ref.add(i);
    }
    assertEquals(ref.size(), set.size());
    assertMatchesReference(set, ref);

    // Mode 3: promote chunk 0 to dense (> 2048 elements in chunk 0)
    for (int i = 2047; i < 5000; i++) {
      assertTrue(set.add(i));
      assertFalse(set.add(i));
      ref.add(i);
    }
    assertEquals(ref.size(), set.size());
    assertMatchesReference(set, ref);
  }

  @Test
  public void exactSizeUpToOneMillionIds() {
    CompactIntSet dense = new CompactIntSet();
    int total = 1_000_000;
    for (int i = 0; i < total; i++) {
      assertTrue(dense.add(i));
    }
    assertEquals(total, dense.size());
    // Re-adding existing values should not change size.
    for (int i = 0; i < total; i += 97) {
      assertFalse(dense.add(i));
      assertTrue(dense.contains(i));
    }
    assertEquals(total, dense.size());
    assertFalse(dense.contains(total));

    int[] visitedCount = new int[1];
    long[] visitedSum = new long[1];
    dense.forEach(
        v -> {
          visitedCount[0]++;
          visitedSum[0] += v;
        });
    assertEquals(total, visitedCount[0]);
    assertEquals((long) total * (total - 1) / 2L, visitedSum[0]);
  }

  @Test
  public void addAllAcrossAllContainerModePairs() {
    // Build representative sets in every mode with overlapping and chunk-boundary IDs (0, 65535,
    // 65536, 131072).
    CompactIntSet empty = new CompactIntSet();
    CompactIntSet tinyA = buildSet(new int[] {0, 5, 10, 65535, 65536});
    CompactIntSet tinyB = buildSet(new int[] {5, 7, 131072});
    CompactIntSet sparseA = buildRange(0, 1200, 1); // stays sparse
    CompactIntSet sparseB = buildRange(600, 1800, 1); // sparse + sparse -> stays sparse (1800)
    CompactIntSet sparseC =
        buildRange(1100, 2500, 1); // sparseA + sparseC -> crosses 2048 -> dense!
    CompactIntSet denseA = buildRange(0, 4000, 1); // dense in chunk 0
    CompactIntSet denseB = buildRange(2000, 70000, 2); // dense in chunk 0 + sparse in chunk 1

    CompactIntSet[] fixtures = {empty, tinyA, tinyB, sparseA, sparseB, sparseC, denseA, denseB};
    for (CompactIntSet leftTemplate : fixtures) {
      for (CompactIntSet rightTemplate : fixtures) {
        CompactIntSet left = copyOf(leftTemplate);
        Set<Integer> expected = toHashSet(leftTemplate);
        expected.addAll(toHashSet(rightTemplate));

        left.addAll(rightTemplate);
        assertEquals(expected.size(), left.size());
        assertMatchesReference(left, expected);
      }
    }

    // Self-merge should be a safe no-op.
    CompactIntSet self = copyOf(denseB);
    int before = self.size();
    self.addAll(self);
    assertEquals(before, self.size());
  }

  @Test
  public void randomizedSparseAndDenseMerges() {
    Random rng = new Random(42L);
    CompactIntSet merged = new CompactIntSet();
    Set<Integer> ref = new HashSet<>();

    for (int chunk = 0; chunk < 20; chunk++) {
      CompactIntSet local = new CompactIntSet();
      int n = rng.nextInt(3000) + 1;
      for (int i = 0; i < n; i++) {
        int id = rng.nextInt(300_000);
        local.add(id);
        ref.add(id);
      }
      merged.addAll(local);
      assertEquals(ref.size(), merged.size());
    }
    assertMatchesReference(merged, ref);
  }

  private static CompactIntSet buildSet(int[] values) {
    CompactIntSet s = new CompactIntSet();
    for (int v : values) {
      s.add(v);
    }
    return s;
  }

  private static CompactIntSet buildRange(int startInclusive, int endExclusive, int step) {
    CompactIntSet s = new CompactIntSet();
    for (int v = startInclusive; v < endExclusive; v += step) {
      s.add(v);
    }
    return s;
  }

  private static CompactIntSet copyOf(CompactIntSet src) {
    CompactIntSet dst = new CompactIntSet();
    dst.addAll(src);
    return dst;
  }

  private static Set<Integer> toHashSet(CompactIntSet set) {
    Set<Integer> out = new HashSet<>();
    set.forEach(out::add);
    return out;
  }

  private static void assertMatchesReference(CompactIntSet actual, Set<Integer> expected) {
    assertEquals(expected.size(), actual.size());
    Set<Integer> visited = new HashSet<>();
    actual.forEach(
        v -> {
          assertTrue("Unexpected duplicate element visited: " + v, visited.add(v));
          assertTrue("contains() returned false for visited element: " + v, actual.contains(v));
        });
    assertEquals(expected, visited);
  }
}
