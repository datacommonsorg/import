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
import static org.junit.Assert.assertSame;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.spanner.Statement;
import java.io.Serializable;
import java.util.Collections;
import java.util.List;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.values.PCollection;
import org.datacommons.ingestion.pipeline.MockSpannerClient;
import org.datacommons.ingestion.spanner.SpannerClient;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link DeleteExistingLinkedEdgesFn}. */
@RunWith(JUnit4.class)
public class DeleteExistingLinkedEdgesFnTest implements Serializable {

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  @Before
  public void setUp() {
    MockSpannerClient.clearCapturedDeletes();
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testDeleteExistingLinkedEdges_baseDcDelegatesToSpannerClient() {
    Pipeline mockPipeline = mock(Pipeline.class);
    SpannerClient mockSpannerClient = mock(SpannerClient.class);
    PCollection<Void> expectedSignal = mock(PCollection.class);
    when(mockSpannerClient.deleteDataForImport(
            mockPipeline, "dc/base/generated/Place", "LinkedEdge", "provenance"))
        .thenReturn(expectedSignal);

    PCollection<Void> result =
        DeleteExistingLinkedEdgesFn.deleteExistingLinkedEdges(
            mockPipeline, mockSpannerClient, "LinkedEdge", "Place", /* isBaseDc= */ true);

    assertSame(expectedSignal, result);
    verify(mockSpannerClient)
        .deleteDataForImport(mockPipeline, "dc/base/generated/Place", "LinkedEdge", "provenance");
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testDeleteExistingLinkedEdges_dcpDelegatesToSpannerClient() {
    Pipeline mockPipeline = mock(Pipeline.class);
    SpannerClient mockSpannerClient = mock(SpannerClient.class);
    PCollection<Void> expectedSignal = mock(PCollection.class);
    when(mockSpannerClient.deleteDataForImport(
            mockPipeline, "generated/CustomHospitals", "CustomLinkedEdge", "provenance"))
        .thenReturn(expectedSignal);

    PCollection<Void> result =
        DeleteExistingLinkedEdgesFn.deleteExistingLinkedEdges(
            mockPipeline,
            mockSpannerClient,
            "CustomLinkedEdge",
            "CustomHospitals",
            /* isBaseDc= */ false);

    assertSame(expectedSignal, result);
    verify(mockSpannerClient)
        .deleteDataForImport(
            mockPipeline, "generated/CustomHospitals", "CustomLinkedEdge", "provenance");
  }

  @Test
  public void testDeleteExistingLinkedEdges_executesPartitionedDeleteViaSpannerClient() {
    SpannerClient mockSpannerClient = new MockSpannerClient(15L);

    PCollection<Void> deleteSignal =
        DeleteExistingLinkedEdgesFn.deleteExistingLinkedEdges(
            pipeline, mockSpannerClient, "LinkedEdge", "Place", /* isBaseDc= */ true);

    PAssert.that(deleteSignal).containsInAnyOrder(Collections.singletonList((Void) null));
    pipeline.run().waitUntilFinish();

    List<Statement> capturedStatements = MockSpannerClient.getCapturedDeleteStatements();
    assertEquals(1, capturedStatements.size());
    Statement stmt = capturedStatements.get(0);
    assertEquals("DELETE FROM LinkedEdge WHERE provenance = @provenance", stmt.getSql());
    assertEquals("dc/base/generated/Place", stmt.getParameters().get("provenance").getString());
    assertEquals(
        List.of(List.of(SpannerClient.LOW_PRIORITY)), MockSpannerClient.getCapturedDeleteOptions());
  }
}
