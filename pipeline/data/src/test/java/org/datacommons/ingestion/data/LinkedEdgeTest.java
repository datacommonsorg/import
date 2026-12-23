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

package org.datacommons.ingestion.data;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;

import org.apache.beam.sdk.util.CoderUtils;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link LinkedEdge}. */
@RunWith(JUnit4.class)
public class LinkedEdgeTest {

  @Test
  public void testBuilderAndAvroCoderRoundTrip() throws Exception {
    LinkedEdge linkedEdge =
        LinkedEdge.builder()
            .predicate("containedInPlace")
            .ancestor("country/USA")
            .childType("County")
            .child("geoId/06075")
            .provenance("dc/base/generated/Place")
            .build();

    assertEquals("containedInPlace", linkedEdge.getPredicate());
    assertEquals("country/USA", linkedEdge.getAncestor());
    assertEquals("County", linkedEdge.getChildType());
    assertEquals("geoId/06075", linkedEdge.getChild());
    assertEquals("dc/base/generated/Place", linkedEdge.getProvenance());

    LinkedEdge decoded = CoderUtils.clone(LinkedEdge.getCoder(), linkedEdge);
    assertEquals(linkedEdge, decoded);
    assertEquals(linkedEdge.hashCode(), decoded.hashCode());

    LinkedEdge different =
        LinkedEdge.builder()
            .predicate("containedInPlace")
            .ancestor("geoId/06")
            .childType("County")
            .child("geoId/06075")
            .provenance("dc/base/generated/Place")
            .build();
    assertNotEquals(linkedEdge, different);
  }

  @Test
  public void testBuilderValidation() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            LinkedEdge.builder()
                .predicate("")
                .ancestor("country/USA")
                .childType("County")
                .child("geoId/06075")
                .provenance("dc/base/generated/Place")
                .build());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            LinkedEdge.builder()
                .predicate("containedInPlace")
                .ancestor(null)
                .childType("County")
                .child("geoId/06075")
                .provenance("dc/base/generated/Place")
                .build());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            LinkedEdge.builder()
                .predicate("containedInPlace")
                .ancestor("country/USA")
                .childType("")
                .child("geoId/06075")
                .provenance("dc/base/generated/Place")
                .build());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            LinkedEdge.builder()
                .predicate("containedInPlace")
                .ancestor("country/USA")
                .childType("County")
                .child("")
                .provenance("dc/base/generated/Place")
                .build());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            LinkedEdge.builder()
                .predicate("containedInPlace")
                .ancestor("country/USA")
                .childType("County")
                .child("geoId/06075")
                .provenance(null)
                .build());
  }
}
