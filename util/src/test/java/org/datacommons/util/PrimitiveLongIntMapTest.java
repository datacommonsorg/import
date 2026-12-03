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

import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import org.junit.Test;

public class PrimitiveLongIntMapTest {

  @Test
  public void zeroKeyHandledSeparatelyFromEmptySlot() {
    PrimitiveLongIntMap map = new PrimitiveLongIntMap();
    assertFalse(map.containsKey(0L));
    assertEquals(-99, map.getOrDefault(0L, -99));
    assertEquals(0, map.size());

    assertEquals(PrimitiveLongIntMap.INSERTED, map.putIfAbsentOrCheck(0L, 42));
    assertTrue(map.containsKey(0L));
    assertEquals(42, map.getOrDefault(0L, -1));
    assertEquals(1, map.size());

    assertEquals(PrimitiveLongIntMap.EXISTING_SAME, map.putIfAbsentOrCheck(0L, 42));
    assertEquals(42, map.getLastExistingValue());

    assertEquals(PrimitiveLongIntMap.EXISTING_DIFFERENT, map.putIfAbsentOrCheck(0L, 0));
    assertEquals(42, map.getLastExistingValue());
    assertEquals(42, map.getOrDefault(0L, -1));

    map.put(0L, Integer.MIN_VALUE);
    assertEquals(Integer.MIN_VALUE, map.getOrDefault(0L, 0));
    assertEquals(1, map.size());

    map.clear();
    assertFalse(map.containsKey(0L));
    assertEquals(0, map.size());
  }

  @Test
  public void extremeIntValuesAndFloatBitPatternsPreserved() {
    PrimitiveLongIntMap map = new PrimitiveLongIntMap();
    int posZero = Float.floatToIntBits(0.0f);
    int negZero = Float.floatToIntBits(-0.0f);
    int nanBits = Float.floatToIntBits(Float.NaN);

    assertEquals(PrimitiveLongIntMap.INSERTED, map.putIfAbsentOrCheck(1L, posZero));
    assertEquals(PrimitiveLongIntMap.EXISTING_DIFFERENT, map.putIfAbsentOrCheck(1L, negZero));
    assertEquals(posZero, map.getLastExistingValue());

    assertEquals(PrimitiveLongIntMap.INSERTED, map.putIfAbsentOrCheck(2L, nanBits));
    assertEquals(PrimitiveLongIntMap.EXISTING_SAME, map.putIfAbsentOrCheck(2L, nanBits));

    assertEquals(
        PrimitiveLongIntMap.INSERTED, map.putIfAbsentOrCheck(Long.MIN_VALUE, Integer.MIN_VALUE));
    assertEquals(
        PrimitiveLongIntMap.INSERTED, map.putIfAbsentOrCheck(Long.MAX_VALUE, Integer.MAX_VALUE));
    assertEquals(Integer.MIN_VALUE, map.getOrDefault(Long.MIN_VALUE, 0));
    assertEquals(Integer.MAX_VALUE, map.getOrDefault(Long.MAX_VALUE, 0));
  }

  @Test
  public void rehashAndClearReuseMatchesHashMap() {
    PrimitiveLongIntMap map = new PrimitiveLongIntMap(16);
    Random rng = new Random(12345L);

    for (int round = 0; round < 3; round++) {
      map.clear();
      assertTrue(map.isEmpty());
      Map<Long, Integer> expected = new HashMap<>();

      // Mix sequential keys, 0L, and random 64-bit keys across multiple rehashes.
      for (int i = 0; i < 50_000; i++) {
        long key = (i % 5 == 0) ? i : (i == 7 ? 0L : rng.nextLong());
        int val = rng.nextInt();
        Integer prev = expected.putIfAbsent(key, val);
        int status = map.putIfAbsentOrCheck(key, val);
        if (prev == null) {
          assertEquals(PrimitiveLongIntMap.INSERTED, status);
        } else if (prev == val) {
          assertEquals(PrimitiveLongIntMap.EXISTING_SAME, status);
          assertEquals((int) prev, map.getLastExistingValue());
        } else {
          assertEquals(PrimitiveLongIntMap.EXISTING_DIFFERENT, status);
          assertEquals((int) prev, map.getLastExistingValue());
        }
      }

      assertEquals(expected.size(), map.size());
      Map<Long, Integer> iterated = new HashMap<>();
      map.forEach(
          (k, v) -> {
            assertNull("Duplicate key visited in forEach: " + k, iterated.put(k, v));
          });
      assertEquals(expected, iterated);
    }
  }
}
