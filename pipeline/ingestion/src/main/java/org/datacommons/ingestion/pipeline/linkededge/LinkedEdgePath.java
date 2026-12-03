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

package org.datacommons.ingestion.pipeline.linkededge;

import java.io.Serializable;
import org.datacommons.ingestion.data.LinkedEdge;

/**
 * Immutable {@code (child, ancestor, provenance)} path carried through LinkedEdge extraction and
 * iterative containment closure before joining with {@code child_type} to build {@link LinkedEdge}
 * instances.
 */
public record LinkedEdgePath(String child, String ancestor, String provenance)
    implements Serializable {

  public static final String PREDICATE_CONTAINED_IN_PLACE = "containedInPlace";

  /**
   * Returns a new {@link LinkedEdgePath} advancing this path to {@code nextAncestor} while
   * preserving {@code child} and {@code provenance}.
   */
  public LinkedEdgePath withAncestor(String nextAncestor) {
    return new LinkedEdgePath(child, nextAncestor, provenance);
  }

  /** Converts this path, {@code predicate}, and {@code childType} into a {@link LinkedEdge}. */
  public LinkedEdge toLinkedEdge(String predicate, String childType) {
    return LinkedEdge.builder()
        .predicate(predicate)
        .ancestor(ancestor)
        .childType(childType)
        .child(child)
        .provenance(provenance)
        .build();
  }
}
