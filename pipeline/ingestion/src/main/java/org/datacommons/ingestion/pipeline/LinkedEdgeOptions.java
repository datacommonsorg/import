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
import org.apache.beam.sdk.options.PipelineOptions;

/** LinkedEdge-specific pipeline options for Spanner LinkedEdge materialization. */
public interface LinkedEdgeOptions extends PipelineOptions {
  @Description("Spanner table name for storing materialized linked edges.")
  @Default.String("LinkedEdge")
  String getLinkedEdgeTableName();

  void setLinkedEdgeTableName(String linkedEdgeTableName);

  @Description("Maximum number of containment hops to traverse when generating LinkedEdge rows.")
  @Default.Integer(10)
  int getLinkedEdgeMaxHops();

  void setLinkedEdgeMaxHops(int linkedEdgeMaxHops);

  @Description("Batch size for Spanner Edge primary-key prefix lookups during LinkedEdge closure.")
  @Default.Integer(1000)
  int getLinkedEdgeLookupBatchSize();

  void setLinkedEdgeLookupBatchSize(int linkedEdgeLookupBatchSize);
}
