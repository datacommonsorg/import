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

import java.util.Arrays;

/**
 * Zero-dependency flat open-addressing primitive {@code long -> int} hash map.
 *
 * <p>Uses linear probing over parallel {@code long[] keys} and {@code int[] values} arrays with
 * {@code 0L} as the empty-slot sentinel (tracking the real {@code 0L} key separately) and a max
 * load factor of 0.65. Uses ~18–20 bytes per live entry with zero boxed objects.
 *
 * <p>This class is not thread-safe.
 */
public final class PrimitiveLongIntMap {
  public static final int INSERTED = 0;
  public static final int EXISTING_SAME = 1;
  public static final int EXISTING_DIFFERENT = 2;

  private static final double MAX_LOAD_FACTOR = 0.65;
  private static final int MIN_CAPACITY = 16;
  private static final int MAX_CAPACITY = 1 << 30;

  @FunctionalInterface
  public interface LongIntConsumer {
    void accept(long key, int value);
  }

  private long[] keys;
  private int[] values;
  private int mask;
  private int size;
  private int maxSize;

  private boolean hasZeroKey;
  private int zeroValue;
  private int lastExistingValue;

  public PrimitiveLongIntMap() {
    this(MIN_CAPACITY);
  }

  public PrimitiveLongIntMap(int expectedEntries) {
    int cap = capacityForExpected(expectedEntries);
    this.keys = new long[cap];
    this.values = new int[cap];
    this.mask = cap - 1;
    this.maxSize = maxSizeForCapacity(cap);
  }

  /**
   * Inserts {@code (key, value)} if absent, or compares against the existing mapped value.
   *
   * <p>When returning {@link #EXISTING_SAME} or {@link #EXISTING_DIFFERENT}, the existing mapped
   * value is available via {@link #getLastExistingValue()}.
   */
  public int putIfAbsentOrCheck(long key, int value) {
    if (key == 0L) {
      if (!hasZeroKey) {
        hasZeroKey = true;
        zeroValue = value;
        size++;
        return INSERTED;
      }
      lastExistingValue = zeroValue;
      return zeroValue == value ? EXISTING_SAME : EXISTING_DIFFERENT;
    }

    long[] kArr = keys;
    int m = mask;
    int slot = mixSlot(key, m);
    while (true) {
      long existingKey = kArr[slot];
      if (existingKey == 0L) {
        kArr[slot] = key;
        values[slot] = value;
        size++;
        if (size > maxSize) {
          rehash();
        }
        return INSERTED;
      }
      if (existingKey == key) {
        int existingVal = values[slot];
        lastExistingValue = existingVal;
        return existingVal == value ? EXISTING_SAME : EXISTING_DIFFERENT;
      }
      slot = (slot + 1) & m;
    }
  }

  /**
   * Returns the existing value observed by the most recent colliding {@link #putIfAbsentOrCheck}.
   */
  public int getLastExistingValue() {
    return lastExistingValue;
  }

  /** Inserts or overwrites the mapping for {@code key}. */
  public void put(long key, int value) {
    if (key == 0L) {
      if (!hasZeroKey) {
        hasZeroKey = true;
        size++;
      }
      zeroValue = value;
      return;
    }

    long[] kArr = keys;
    int m = mask;
    int slot = mixSlot(key, m);
    while (true) {
      long existingKey = kArr[slot];
      if (existingKey == 0L) {
        kArr[slot] = key;
        values[slot] = value;
        size++;
        if (size > maxSize) {
          rehash();
        }
        return;
      }
      if (existingKey == key) {
        values[slot] = value;
        return;
      }
      slot = (slot + 1) & m;
    }
  }

  public boolean containsKey(long key) {
    if (key == 0L) {
      return hasZeroKey;
    }
    long[] kArr = keys;
    int m = mask;
    int slot = mixSlot(key, m);
    while (true) {
      long existingKey = kArr[slot];
      if (existingKey == 0L) {
        return false;
      }
      if (existingKey == key) {
        return true;
      }
      slot = (slot + 1) & m;
    }
  }

  public int getOrDefault(long key, int defaultValue) {
    if (key == 0L) {
      return hasZeroKey ? zeroValue : defaultValue;
    }
    long[] kArr = keys;
    int m = mask;
    int slot = mixSlot(key, m);
    while (true) {
      long existingKey = kArr[slot];
      if (existingKey == 0L) {
        return defaultValue;
      }
      if (existingKey == key) {
        return values[slot];
      }
      slot = (slot + 1) & m;
    }
  }

  public int size() {
    return size;
  }

  public boolean isEmpty() {
    return size == 0;
  }

  public int capacity() {
    return keys.length;
  }

  /** Clears all entries while retaining backing arrays for reuse across partitions. */
  public void clear() {
    if (size > 0) {
      Arrays.fill(keys, 0L);
      hasZeroKey = false;
      zeroValue = 0;
      size = 0;
    }
  }

  /** Visits every entry in the map without boxing. */
  public void forEach(LongIntConsumer consumer) {
    if (hasZeroKey) {
      consumer.accept(0L, zeroValue);
    }
    long[] kArr = keys;
    int[] vArr = values;
    for (int i = 0; i < kArr.length; i++) {
      long k = kArr[i];
      if (k != 0L) {
        consumer.accept(k, vArr[i]);
      }
    }
  }

  private void rehash() {
    int oldCap = keys.length;
    if (oldCap >= MAX_CAPACITY) {
      throw new IllegalStateException("PrimitiveLongIntMap exceeded maximum capacity");
    }
    int newCap = oldCap << 1;
    int newMask = newCap - 1;
    long[] newKeys = new long[newCap];
    int[] newValues = new int[newCap];

    long[] oldKeys = keys;
    int[] oldValues = values;
    for (int i = 0; i < oldCap; i++) {
      long k = oldKeys[i];
      if (k != 0L) {
        int slot = mixSlot(k, newMask);
        while (newKeys[slot] != 0L) {
          slot = (slot + 1) & newMask;
        }
        newKeys[slot] = k;
        newValues[slot] = oldValues[i];
      }
    }

    this.keys = newKeys;
    this.values = newValues;
    this.mask = newMask;
    this.maxSize = maxSizeForCapacity(newCap);
  }

  private static int mixSlot(long key, int mask) {
    long h = key;
    h ^= h >>> 33;
    h *= 0xff51afd7ed558ccdL;
    h ^= h >>> 33;
    h *= 0xc4ceb9fe1a85ec53L;
    h ^= h >>> 33;
    return ((int) h) & mask;
  }

  private static int capacityForExpected(int expectedEntries) {
    if (expectedEntries <= 0) {
      return MIN_CAPACITY;
    }
    long needed = (long) Math.ceil(expectedEntries / MAX_LOAD_FACTOR) + 1L;
    if (needed >= MAX_CAPACITY) {
      return MAX_CAPACITY;
    }
    int cap = MIN_CAPACITY;
    while (cap < needed && cap < MAX_CAPACITY) {
      cap <<= 1;
    }
    return cap;
  }

  /** Estimates backing-array memory bytes for a table sized for {@code expectedEntries}. */
  static long estimateTableBytes(int expectedEntries) {
    return (long) capacityForExpected(expectedEntries) * 12L;
  }

  private static int maxSizeForCapacity(int capacity) {
    return Math.min(capacity - 1, (int) (capacity * MAX_LOAD_FACTOR));
  }
}
