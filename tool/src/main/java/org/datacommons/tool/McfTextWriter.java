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
import java.util.List;
import java.util.Map;
import org.datacommons.proto.LogLocation;
import org.datacommons.proto.Mcf;
import org.datacommons.util.Vocabulary;

/**
 * Streaming, zero-intermediate-list serializer for unsorted MCF graphs and nodes.
 *
 * <p>Produces character-for-character identical output to {@code McfUtil.serializeMcfGraph(g,
 * false)} while writing directly into an {@link Appendable} (or {@link StringBuilder}) without
 * per-node {@code ArrayList}/{@code String.join} allocations or giant whole-graph {@link String}s.
 *
 * <p>Serialization seam: can delegate directly to a streaming {@code
 * McfUtil.serializeMcfGraph(McfGraph, Appendable, boolean)} overload when available.
 */
final class McfTextWriter {
  private McfTextWriter() {}

  static String sentinelFor(Mcf.McfType type) {
    return type == Mcf.McfType.TEMPLATE_MCF ? "Template" : "Node";
  }

  static void appendGraph(Appendable out, Mcf.McfGraph graph) throws IOException {
    if (graph.getNodesCount() == 0) {
      return;
    }
    String sentinel = sentinelFor(graph.getType());
    for (Map.Entry<String, Mcf.McfGraph.PropertyValues> entry : graph.getNodesMap().entrySet()) {
      appendNode(out, sentinel, entry.getKey(), entry.getValue());
    }
  }

  static void appendNode(
      Appendable out, String sentinel, String nodeId, Mcf.McfGraph.PropertyValues node)
      throws IOException {
    if (node.hasErrorMessage()) {
      List<LogLocation.Location> locations = node.getLocationsList();
      for (int i = 0; i < locations.size(); i++) {
        LogLocation.Location loc = locations.get(i);
        out.append("# From ")
            .append(loc.getFile())
            .append(':')
            .append(Long.toString(loc.getLineNumber()))
            .append('\n');
      }
      out.append("# Error: ").append(node.getErrorMessage()).append('\n');
    }
    out.append(sentinel).append(": ").append(nodeId).append('\n');
    for (Map.Entry<String, Mcf.McfGraph.Values> pv : node.getPvsMap().entrySet()) {
      List<Mcf.McfGraph.TypedValue> tvList = pv.getValue().getTypedValuesList();
      if (tvList.isEmpty()) {
        continue;
      }
      boolean wroteAny = false;
      for (int i = 0; i < tvList.size(); i++) {
        Mcf.McfGraph.TypedValue tv = tvList.get(i);
        Mcf.ValueType type = tv.getType();
        String raw = tv.getValue();
        if (type == Mcf.ValueType.TEXT) {
          if (!wroteAny) {
            out.append(pv.getKey()).append(": ");
            wroteAny = true;
          } else {
            out.append(", ");
          }
          out.append('"').append(raw).append('"');
        } else if (type == Mcf.ValueType.RESOLVED_REF) {
          if (!wroteAny) {
            out.append(pv.getKey()).append(": ");
            wroteAny = true;
          } else {
            out.append(", ");
          }
          out.append(Vocabulary.DCID_PREFIX).append(raw);
        } else if (!raw.isEmpty()) {
          if (!wroteAny) {
            out.append(pv.getKey()).append(": ");
            wroteAny = true;
          } else {
            out.append(", ");
          }
          out.append(raw);
        }
      }
      if (wroteAny) {
        out.append('\n');
      }
    }
    out.append('\n');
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
