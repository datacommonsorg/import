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
import java.util.function.IntConsumer;

/**
 * Zero-dependency exact non-negative {@code int} set with three adaptive representations:
 *
 * <ol>
 *   <li>Tiny inline {@code int[]} array (up to 16 elements).
 *   <li>Chunked 16-bit ({@code 65,536}-ID) sparse open-addressing {@code char[]} hash containers
 *       (~3–4 B/element).
 *   <li>Chunked 16-bit dense {@code long[1024]} bitset containers (8 KB per 65,536 IDs, down to
 *       0.125 B/element when dense; promoted automatically once a chunk exceeds 2,048 elements).
 * </ol>
 *
 * <p>Provides O(1) exact {@link #size()} and fast set union via {@link #addAll(CompactIntSet)}.
 *
 * <p>This class is not thread-safe.
 */
public final class CompactIntSet {
  private static final int TINY_MAX = 16;
  private static final int SPARSE_TO_DENSE_THRESHOLD = 2048;
  private static final int BITSET_WORDS = 1024; // 1024 * 64 = 65536 bits

  private int size;

  // Mode 1: tiny inline array (non-null while size <= TINY_MAX and never promoted).
  private int[] tiny;

  // Modes 2 & 3: sorted 16-bit high-key chunks; each container is SparseChunk or long[1024].
  private int[] chunkKeys;
  private Object[] containers;
  private int numChunks;

  public CompactIntSet() {
    // Lazily allocate on first add.
  }

  /** Adds a non-negative integer to the set. Returns {@code true} if it was not already present. */
  public boolean add(int value) {
    if (value < 0) {
      throw new IllegalArgumentException("CompactIntSet only supports non-negative ints: " + value);
    }
    if (chunkKeys == null) {
      if (tiny == null) {
        tiny = new int[4];
        tiny[0] = value;
        size = 1;
        return true;
      }
      int s = size;
      int[] arr = tiny;
      for (int i = 0; i < s; i++) {
        if (arr[i] == value) {
          return false;
        }
      }
      if (s < TINY_MAX) {
        if (s == arr.length) {
          arr = Arrays.copyOf(arr, Math.min(TINY_MAX, arr.length << 1));
          tiny = arr;
        }
        arr[s] = value;
        size = s + 1;
        return true;
      }
      promoteTinyToChunked();
    }
    if (addToChunks(value)) {
      size++;
      return true;
    }
    return false;
  }

  public boolean contains(int value) {
    if (value < 0 || size == 0) {
      return false;
    }
    if (chunkKeys == null) {
      int[] arr = tiny;
      for (int i = 0; i < size; i++) {
        if (arr[i] == value) {
          return true;
        }
      }
      return false;
    }
    int high = value >>> 16;
    int idx = findChunkIndex(high);
    if (idx < 0) {
      return false;
    }
    int low = value & 0xFFFF;
    Object container = containers[idx];
    if (container instanceof long[]) {
      long[] bits = (long[]) container;
      return (bits[low >>> 6] & (1L << low)) != 0L;
    }
    return ((SparseChunk) container).contains((char) low);
  }

  public int size() {
    return size;
  }

  public boolean isEmpty() {
    return size == 0;
  }

  /** Adds all elements from {@code other} into this set. */
  public void addAll(CompactIntSet other) {
    if (other == null || other == this || other.size == 0) {
      return;
    }
    if (other.chunkKeys == null) {
      int[] arr = other.tiny;
      int otherSize = other.size;
      for (int i = 0; i < otherSize; i++) {
        add(arr[i]);
      }
      return;
    }
    // Other is chunked: promote this set to chunked first so we can merge chunk-by-chunk.
    if (chunkKeys == null) {
      promoteTinyToChunked();
    }
    for (int i = 0; i < other.numChunks; i++) {
      int high = other.chunkKeys[i];
      Object otherContainer = other.containers[i];
      int idx = findChunkIndex(high);
      if (idx < 0) {
        int insertPos = ~idx;
        if (otherContainer instanceof long[]) {
          long[] copy = Arrays.copyOf((long[]) otherContainer, BITSET_WORDS);
          insertChunk(insertPos, high, copy);
          size += bitCount(copy);
        } else {
          SparseChunk copy = ((SparseChunk) otherContainer).copy();
          insertChunk(insertPos, high, copy);
          size += copy.size;
        }
      } else {
        Object myContainer = containers[idx];
        if (myContainer instanceof long[]) {
          long[] myBits = (long[]) myContainer;
          if (otherContainer instanceof long[]) {
            size += mergeDenseIntoDense(myBits, (long[]) otherContainer);
          } else {
            size += mergeSparseIntoDense(myBits, (SparseChunk) otherContainer);
          }
        } else {
          SparseChunk mySparse = (SparseChunk) myContainer;
          if (otherContainer instanceof long[]) {
            long[] merged = Arrays.copyOf((long[]) otherContainer, BITSET_WORDS);
            int otherCount = bitCount(merged);
            int addedFromMine = mergeSparseIntoDense(merged, mySparse);
            int delta = (otherCount + addedFromMine) - mySparse.size;
            containers[idx] = merged;
            size += delta;
          } else {
            SparseChunk otherSparse = (SparseChunk) otherContainer;
            if (mySparse.size + otherSparse.size > SPARSE_TO_DENSE_THRESHOLD) {
              long[] dense = mySparse.toDense();
              size += mergeSparseIntoDense(dense, otherSparse);
              containers[idx] = dense;
            } else {
              size += mySparse.addAll(otherSparse);
              if (mySparse.size > SPARSE_TO_DENSE_THRESHOLD) {
                containers[idx] = mySparse.toDense();
              }
            }
          }
        }
      }
    }
  }

  /** Visits every element in the set without boxing. */
  public void forEach(IntConsumer consumer) {
    if (size == 0) {
      return;
    }
    if (chunkKeys == null) {
      int[] arr = tiny;
      for (int i = 0; i < size; i++) {
        consumer.accept(arr[i]);
      }
      return;
    }
    for (int i = 0; i < numChunks; i++) {
      int highPrefix = chunkKeys[i] << 16;
      Object container = containers[i];
      if (container instanceof long[]) {
        long[] bits = (long[]) container;
        for (int w = 0; w < BITSET_WORDS; w++) {
          long word = bits[w];
          while (word != 0L) {
            int bit = Long.numberOfTrailingZeros(word);
            consumer.accept(highPrefix | ((w << 6) + bit));
            word &= word - 1L;
          }
        }
      } else {
        SparseChunk sc = (SparseChunk) container;
        if (sc.hasZero) {
          consumer.accept(highPrefix);
        }
        char[] tbl = sc.table;
        for (int j = 0; j < tbl.length; j++) {
          char v = tbl[j];
          if (v != 0) {
            consumer.accept(highPrefix | v);
          }
        }
      }
    }
  }

  private void promoteTinyToChunked() {
    chunkKeys = new int[4];
    containers = new Object[4];
    numChunks = 0;
    if (tiny != null) {
      int[] arr = tiny;
      int s = size;
      tiny = null;
      for (int i = 0; i < s; i++) {
        addToChunks(arr[i]);
      }
    }
  }

  private boolean addToChunks(int value) {
    int high = value >>> 16;
    char low = (char) (value & 0xFFFF);
    int idx = findChunkIndex(high);
    if (idx < 0) {
      SparseChunk sc = new SparseChunk(16);
      sc.add(low);
      insertChunk(~idx, high, sc);
      return true;
    }
    Object container = containers[idx];
    if (container instanceof long[]) {
      long[] bits = (long[]) container;
      int wordIdx = low >>> 6;
      long bitMask = 1L << low;
      if ((bits[wordIdx] & bitMask) != 0L) {
        return false;
      }
      bits[wordIdx] |= bitMask;
      return true;
    }
    SparseChunk sc = (SparseChunk) container;
    if (!sc.add(low)) {
      return false;
    }
    if (sc.size > SPARSE_TO_DENSE_THRESHOLD) {
      containers[idx] = sc.toDense();
    }
    return true;
  }

  private int findChunkIndex(int high) {
    int lo = 0;
    int hi = numChunks - 1;
    int[] keys = chunkKeys;
    while (lo <= hi) {
      int mid = (lo + hi) >>> 1;
      int midVal = keys[mid];
      if (midVal < high) {
        lo = mid + 1;
      } else if (midVal > high) {
        hi = mid - 1;
      } else {
        return mid;
      }
    }
    return ~lo;
  }

  private void insertChunk(int insertPos, int high, Object container) {
    if (numChunks == chunkKeys.length) {
      int newCap = Math.max(4, chunkKeys.length << 1);
      chunkKeys = Arrays.copyOf(chunkKeys, newCap);
      containers = Arrays.copyOf(containers, newCap);
    }
    if (insertPos < numChunks) {
      System.arraycopy(chunkKeys, insertPos, chunkKeys, insertPos + 1, numChunks - insertPos);
      System.arraycopy(containers, insertPos, containers, insertPos + 1, numChunks - insertPos);
    }
    chunkKeys[insertPos] = high;
    containers[insertPos] = container;
    numChunks++;
  }

  private static int mergeDenseIntoDense(long[] dst, long[] src) {
    int added = 0;
    for (int i = 0; i < BITSET_WORDS; i++) {
      long s = src[i];
      if (s != 0L) {
        long d = dst[i];
        long newlySet = s & ~d;
        if (newlySet != 0L) {
          dst[i] = d | s;
          added += Long.bitCount(newlySet);
        }
      }
    }
    return added;
  }

  private static int mergeSparseIntoDense(long[] dst, SparseChunk src) {
    int added = 0;
    if (src.hasZero) {
      if ((dst[0] & 1L) == 0L) {
        dst[0] |= 1L;
        added++;
      }
    }
    char[] tbl = src.table;
    for (int i = 0; i < tbl.length; i++) {
      char low = tbl[i];
      if (low != 0) {
        int wordIdx = low >>> 6;
        long bitMask = 1L << low;
        if ((dst[wordIdx] & bitMask) == 0L) {
          dst[wordIdx] |= bitMask;
          added++;
        }
      }
    }
    return added;
  }

  private static int bitCount(long[] bits) {
    int count = 0;
    for (int i = 0; i < BITSET_WORDS; i++) {
      long w = bits[i];
      if (w != 0L) {
        count += Long.bitCount(w);
      }
    }
    return count;
  }

  /** Compact open-addressing 16-bit hash set (~3–4 bytes per element). */
  private static final class SparseChunk {
    private static final double LOAD_FACTOR = 0.65;

    char[] table;
    int mask;
    int maxSize;
    int size;
    boolean hasZero;

    SparseChunk(int initialCapacity) {
      int cap = 16;
      while (cap < initialCapacity) {
        cap <<= 1;
      }
      this.table = new char[cap];
      this.mask = cap - 1;
      this.maxSize = (int) (cap * LOAD_FACTOR);
    }

    private SparseChunk(char[] table, int mask, int maxSize, int size, boolean hasZero) {
      this.table = table;
      this.mask = mask;
      this.maxSize = maxSize;
      this.size = size;
      this.hasZero = hasZero;
    }

    SparseChunk copy() {
      return new SparseChunk(Arrays.copyOf(table, table.length), mask, maxSize, size, hasZero);
    }

    boolean add(char v) {
      if (v == 0) {
        if (hasZero) {
          return false;
        }
        hasZero = true;
        size++;
        return true;
      }
      char[] tbl = table;
      int m = mask;
      int slot = mix16(v) & m;
      while (true) {
        char cur = tbl[slot];
        if (cur == 0) {
          tbl[slot] = v;
          size++;
          if (size > maxSize) {
            rehash();
          }
          return true;
        }
        if (cur == v) {
          return false;
        }
        slot = (slot + 1) & m;
      }
    }

    boolean contains(char v) {
      if (v == 0) {
        return hasZero;
      }
      char[] tbl = table;
      int m = mask;
      int slot = mix16(v) & m;
      while (true) {
        char cur = tbl[slot];
        if (cur == 0) {
          return false;
        }
        if (cur == v) {
          return true;
        }
        slot = (slot + 1) & m;
      }
    }

    int addAll(SparseChunk other) {
      int added = 0;
      if (other.hasZero && add((char) 0)) {
        added++;
      }
      char[] otherTbl = other.table;
      for (int i = 0; i < otherTbl.length; i++) {
        char v = otherTbl[i];
        if (v != 0 && add(v)) {
          added++;
        }
      }
      return added;
    }

    long[] toDense() {
      long[] bits = new long[BITSET_WORDS];
      if (hasZero) {
        bits[0] |= 1L;
      }
      char[] tbl = table;
      for (int i = 0; i < tbl.length; i++) {
        char v = tbl[i];
        if (v != 0) {
          bits[v >>> 6] |= 1L << v;
        }
      }
      return bits;
    }

    private void rehash() {
      int newCap = table.length << 1;
      int newMask = newCap - 1;
      char[] newTbl = new char[newCap];
      char[] oldTbl = table;
      for (int i = 0; i < oldTbl.length; i++) {
        char v = oldTbl[i];
        if (v != 0) {
          int slot = mix16(v) & newMask;
          while (newTbl[slot] != 0) {
            slot = (slot + 1) & newMask;
          }
          newTbl[slot] = v;
        }
      }
      this.table = newTbl;
      this.mask = newMask;
      this.maxSize = (int) (newCap * LOAD_FACTOR);
    }

    private static int mix16(char v) {
      int h = v;
      h ^= h >>> 7;
      h *= 0x9e3779b1;
      return h ^ (h >>> 16);
    }
  }
}
