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

package org.datacommons.ingestion.pipeline.incremental;

import java.io.Serializable;
import java.util.Arrays;
import java.util.Objects;
import org.datacommons.ingestion.spanner.model.TimeSeriesRecord;

/** Existing Spanner {@code TimeSeries} row metadata read via Data Boost covering-index scan. */
public final class ExistingTimeSeriesMeta implements Serializable {
  private final String variableMeasured;
  private final String entity1;
  private final String extraEntitiesId;
  private final String facetId;
  private final byte[] contentHash;
  private final String maxDate;

  public ExistingTimeSeriesMeta(
      String variableMeasured,
      String entity1,
      String extraEntitiesId,
      String facetId,
      byte[] contentHash,
      String maxDate) {
    this.variableMeasured = variableMeasured;
    this.entity1 = entity1;
    this.extraEntitiesId = extraEntitiesId;
    this.facetId = facetId;
    this.contentHash = contentHash != null ? Arrays.copyOf(contentHash, contentHash.length) : null;
    this.maxDate = maxDate;
  }

  public String getVariableMeasured() {
    return variableMeasured;
  }

  public String getEntity1() {
    return entity1;
  }

  public String getExtraEntitiesId() {
    return extraEntitiesId;
  }

  public String getFacetId() {
    return facetId;
  }

  public byte[] getContentHash() {
    return contentHash != null ? Arrays.copyOf(contentHash, contentHash.length) : null;
  }

  public String getMaxDate() {
    return maxDate;
  }

  public String compositeKey() {
    return TimeSeriesRecord.compositeKey(variableMeasured, entity1, extraEntitiesId, facetId);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (!(o instanceof ExistingTimeSeriesMeta that)) return false;
    return Objects.equals(variableMeasured, that.variableMeasured)
        && Objects.equals(entity1, that.entity1)
        && Objects.equals(extraEntitiesId, that.extraEntitiesId)
        && Objects.equals(facetId, that.facetId)
        && Arrays.equals(contentHash, that.contentHash)
        && Objects.equals(maxDate, that.maxDate);
  }

  @Override
  public int hashCode() {
    int result = Objects.hash(variableMeasured, entity1, extraEntitiesId, facetId, maxDate);
    return 31 * result + Arrays.hashCode(contentHash);
  }
}
