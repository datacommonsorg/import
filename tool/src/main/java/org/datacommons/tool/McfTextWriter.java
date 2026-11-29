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

package org.datacommons.tool;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import org.datacommons.proto.Mcf;
import org.datacommons.util.McfUtil;

/**
 * Streaming, zero-intermediate-list serializer for unsorted MCF graphs and nodes.
 *
 * <p>Delegates directly to {@link McfUtil#serializeMcfGraph(Mcf.McfGraph, Appendable, boolean)} and
 * {@link McfUtil#serializeMcfNode(String, String, Mcf.McfGraph.PropertyValues, Appendable,
 * boolean)} so there is a single source of truth for MCF formatting without intermediate
 * whole-graph {@link String} allocations.
 */
final class McfTextWriter {
  private McfTextWriter() {}

  static String sentinelFor(Mcf.McfType type) {
    return type == Mcf.McfType.TEMPLATE_MCF ? "Template" : "Node";
  }

  static void appendGraph(Appendable out, Mcf.McfGraph graph) throws IOException {
    McfUtil.serializeMcfGraph(graph, out, false);
  }

  static void appendNode(
      Appendable out, String sentinel, String nodeId, Mcf.McfGraph.PropertyValues node)
      throws IOException {
    McfUtil.serializeMcfNode(sentinel, nodeId, node, out, false);
  }

  /**
   * {@link ByteArrayOutputStream} exposing direct access to its backing array and valid length so
   * workers can hand formatted MCF bytes to the committer without an extra array copy.
   */
  static final class ChunkByteBuffer extends ByteArrayOutputStream {
    ChunkByteBuffer(int initialCapacity) {
      super(initialCapacity);
    }

    byte[] rawBuf() {
      return this.buf;
    }

    int length() {
      return this.count;
    }
  }
}
