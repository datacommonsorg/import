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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.datacommons.ingestion.data.DateValue;
import org.datacommons.ingestion.spanner.model.TimeSeriesRecord;

/** Incoming {@code TimeSeries} paired with its sorted observations and precomputed hash/maxDate. */
public final class NewTimeSeriesBundle implements Serializable {
  private final TimeSeriesRecord record;
  private final String entity1;
  private final List<DateValue> sortedObservations;
  private final byte[] contentHash;
  private final String maxDate;

  public NewTimeSeriesBundle(
      TimeSeriesRecord record, String entity1, Iterable<DateValue> observations) {
    this.record = record;
    this.entity1 = entity1;
    this.sortedObservations = TimeSeriesContentHash.sortAndDedupe(observations);
    this.contentHash =
        TimeSeriesContentHash.computeHash(
            record.entities(), record.facet(), this.sortedObservations);
    this.maxDate = TimeSeriesContentHash.computeMaxDate(this.sortedObservations);
  }

  public TimeSeriesRecord getRecord() {
    return record;
  }

  public String getEntity1() {
    return entity1;
  }

  public List<DateValue> getSortedObservations() {
    return Collections.unmodifiableList(new ArrayList<>(sortedObservations));
  }

  public byte[] getContentHash() {
    return Arrays.copyOf(contentHash, contentHash.length);
  }

  public String getMaxDate() {
    return maxDate;
  }

  public String compositeKey() {
    return TimeSeriesRecord.compositeKey(
        record.variableMeasured(), entity1, record.extraEntitiesId(), record.facetId());
  }
}
