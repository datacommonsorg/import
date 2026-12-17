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

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.values.PCollection;
import org.datacommons.ingestion.data.ProvenanceUtils;
import org.datacommons.ingestion.spanner.SpannerClient;

/**
 * Deletes existing {@code LinkedEdge} rows for a single import's generated provenance ({@code
 * dc/base/generated/<import>} or {@code generated/<import>}) by reusing {@link
 * SpannerClient#deleteDataForImport}.
 */
public final class DeleteExistingLinkedEdgesFn {

  private DeleteExistingLinkedEdgesFn() {}

  /**
   * Resolves {@code importName} to its generated provenance and deletes matching rows from {@code
   * linkedEdgeTableName} via {@link SpannerClient#deleteDataForImport}, returning a completion
   * signal {@link PCollection} for {@code Wait.on}.
   */
  public static PCollection<Void> deleteExistingLinkedEdges(
      Pipeline pipeline,
      SpannerClient spannerClient,
      String linkedEdgeTableName,
      String importName,
      boolean isBaseDc) {
    String generatedProvenance = ProvenanceUtils.getGeneratedProvenanceDcid(importName, isBaseDc);
    return spannerClient.deleteDataForImport(
        pipeline, generatedProvenance, linkedEdgeTableName, "provenance");
  }
}
