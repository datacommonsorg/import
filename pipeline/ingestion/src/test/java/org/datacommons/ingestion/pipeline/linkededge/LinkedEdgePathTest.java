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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import com.google.cloud.spanner.Mutation;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.datacommons.ingestion.data.LinkedEdge;
import org.datacommons.ingestion.pipeline.LinkedEdgeOptions;
import org.datacommons.ingestion.spanner.SpannerClient;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link LinkedEdgePath} and {@link LinkedEdgeOptions}. */
@RunWith(JUnit4.class)
public class LinkedEdgePathTest {

  @Test
  public void testWithAncestor() {
    LinkedEdgePath hop1 = new LinkedEdgePath("geoId/06075", "geoId/06", "dc/base/generated/Place");
    LinkedEdgePath hop2 = hop1.withAncestor("country/USA");

    assertEquals("geoId/06075", hop2.child());
    assertEquals("country/USA", hop2.ancestor());
    assertEquals("dc/base/generated/Place", hop2.provenance());
    // Original path remains unchanged.
    assertEquals("geoId/06", hop1.ancestor());
  }

  @Test
  public void testToLinkedEdge() {
    LinkedEdgePath path =
        new LinkedEdgePath("geoId/06075", "country/USA", "dc/base/generated/Place");

    LinkedEdge linkedEdge =
        path.toLinkedEdge(LinkedEdgePath.PREDICATE_CONTAINED_IN_PLACE, "County");
    assertEquals("containedInPlace", linkedEdge.getPredicate());
    assertEquals("country/USA", linkedEdge.getAncestor());
    assertEquals("County", linkedEdge.getChildType());
    assertEquals("geoId/06075", linkedEdge.getChild());
    assertEquals("dc/base/generated/Place", linkedEdge.getProvenance());

    SpannerClient spannerClient =
        SpannerClient.builder()
            .gcpProjectId("test-proj")
            .spannerInstanceId("test-inst")
            .spannerDatabaseId("test-db")
            .build();
    Mutation mutation = spannerClient.toLinkedEdgeMutation(linkedEdge);
    assertEquals("LinkedEdge", mutation.getTable());
    var map = mutation.asMap();
    assertEquals("containedInPlace", map.get("predicate").getString());
    assertEquals("country/USA", map.get("ancestor").getString());
    assertEquals("County", map.get("child_type").getString());
    assertEquals("geoId/06075", map.get("child").getString());
    assertEquals("dc/base/generated/Place", map.get("provenance").getString());

    assertThrows(IllegalArgumentException.class, () -> path.toLinkedEdge(null, "County"));
    assertThrows(IllegalArgumentException.class, () -> path.toLinkedEdge("containedInPlace", ""));
  }

  @Test
  public void testLinkedEdgeOptionsDefaults() {
    LinkedEdgeOptions options = PipelineOptionsFactory.as(LinkedEdgeOptions.class);
    assertEquals("LinkedEdge", options.getLinkedEdgeTableName());
    assertEquals(10, options.getLinkedEdgeMaxHops());
    assertEquals(1000, options.getLinkedEdgeLookupBatchSize());
  }
}
