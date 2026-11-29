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
import java.util.HashMap;

/**
 * Bi-directional {@code String <-> int} dictionary assigning dense non-negative 0-based IDs.
 *
 * <p>Interns unique strings once so per-StatVar sets and spill records only retain 32-bit integer
 * IDs instead of duplicate {@link String} instances.
 *
 * <p>This class is not thread-safe.
 */
public final class StringDictionary {
  private final HashMap<String, Integer> strToId;
  private final ArrayList<String> idToStr;

  public StringDictionary() {
    this(64);
  }

  public StringDictionary(int initialCapacity) {
    this.strToId = new HashMap<>(Math.max(16, initialCapacity));
    this.idToStr = new ArrayList<>(Math.max(16, initialCapacity));
  }

  /** Returns the dense 0-based ID for {@code value}, assigning a new ID if unseen. */
  public int getOrAdd(String value) {
    String key = value == null ? "" : value;
    Integer existing = strToId.get(key);
    if (existing != null) {
      return existing;
    }
    int id = idToStr.size();
    idToStr.add(key);
    strToId.put(key, id);
    return id;
  }

  /** Returns the existing ID for {@code value}, or {@code -1} if absent. */
  public int getId(String value) {
    Integer existing = strToId.get(value == null ? "" : value);
    return existing == null ? -1 : existing;
  }

  /** Returns the canonical {@link String} for {@code id}. */
  public String get(int id) {
    return idToStr.get(id);
  }

  /** Returns the number of distinct strings stored. */
  public int size() {
    return idToStr.size();
  }
}
