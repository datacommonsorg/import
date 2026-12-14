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

package org.datacommons.ingestion.pipeline;

import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;

/** RollbackPipelineOptions interface for defining Spanner time-travel rollback options. */
public interface RollbackPipelineOptions extends SpannerPipelineOptions {
  @Description("Historical pre-run timestamp (T_pre) to restore from (RFC 3339 / ISO 8601)")
  String getRollbackTimestamp();

  void setRollbackTimestamp(String rollbackTimestamp);

  @Description(
      "When true, diff TimeSeries/Observation/Edge/Node state at T_pre against HEAD and apply only"
          + " changed rows instead of partitioned-deleting and rewriting the entire provenance.")
  @Default.Boolean(false)
  boolean getIncrementalRollback();

  void setIncrementalRollback(boolean incrementalRollback);

  @Description(
      "When true, use Spanner Data Boost for partitioned rollback reads where supported.")
  @Default.Boolean(true)
  boolean getUseDataBoost();

  void setUseDataBoost(boolean useDataBoost);
}
