// Copyright 2021 Google LLC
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

package org.datacommons.util;

import java.io.IOException;
import java.util.*;
import org.datacommons.proto.LogLocation;
import org.datacommons.proto.Mcf;
import org.datacommons.proto.Mcf.McfGraph;
import org.datacommons.proto.Mcf.ValueType;

// A container class of MCF related utilities.
public class McfUtil {
  private static final int MAX_PREALLOC_CAPACITY = 16 * 1024 * 1024;

  // Serializes an MCFGraph proto into a string.  Sorts output if |sort| is true.
  public static String serializeMcfGraph(Mcf.McfGraph graph, boolean sort) {
    int nodeCount = graph.getNodesCount();
    if (nodeCount == 0) {
      return "";
    }
    int initialCap = (int) Math.min((long) nodeCount * 384L, MAX_PREALLOC_CAPACITY);
    StringBuilder result = new StringBuilder(initialCap);
    serializeMcfGraph(graph, result, sort);
    return result.toString();
  }

  // Serializes an MCFGraph proto directly into a StringBuilder. Sorts output if |sort| is true.
  public static void serializeMcfGraph(Mcf.McfGraph graph, StringBuilder out, boolean sort) {
    if (graph.getNodesCount() == 0) {
      return;
    }
    String sentinel = graph.getType() == Mcf.McfType.TEMPLATE_MCF ? "Template" : "Node";
    Map<String, Mcf.McfGraph.PropertyValues> nodesMap = graph.getNodesMap();
    if (!sort) {
      for (Map.Entry<String, Mcf.McfGraph.PropertyValues> entry : nodesMap.entrySet()) {
        serializeMcfNodeToBuilder(sentinel, entry.getKey(), entry.getValue(), out, false);
      }
      return;
    }
    List<String> keys = new ArrayList<>(nodesMap.keySet());
    Collections.sort(keys);
    for (int i = 0, n = keys.size(); i < n; i++) {
      String key = keys.get(i);
      serializeMcfNodeToBuilder(sentinel, key, nodesMap.get(key), out, true);
    }
  }

  // Serializes an MCFGraph proto directly into any Appendable (e.g. Writer or StringBuilder).
  // Sorts output if |sort| is true.
  public static void serializeMcfGraph(Mcf.McfGraph graph, Appendable out, boolean sort)
      throws IOException {
    if (out instanceof StringBuilder) {
      serializeMcfGraph(graph, (StringBuilder) out, sort);
      return;
    }
    if (graph.getNodesCount() == 0) {
      return;
    }
    String sentinel = graph.getType() == Mcf.McfType.TEMPLATE_MCF ? "Template" : "Node";
    Map<String, Mcf.McfGraph.PropertyValues> nodesMap = graph.getNodesMap();
    if (!sort) {
      for (Map.Entry<String, Mcf.McfGraph.PropertyValues> entry : nodesMap.entrySet()) {
        serializeMcfNodeToAppendable(sentinel, entry.getKey(), entry.getValue(), out, false);
      }
      return;
    }
    List<String> keys = new ArrayList<>(nodesMap.keySet());
    Collections.sort(keys);
    for (int i = 0, n = keys.size(); i < n; i++) {
      String key = keys.get(i);
      serializeMcfNodeToAppendable(sentinel, key, nodesMap.get(key), out, true);
    }
  }

  private static void serializeMcfNodeToBuilder(
      String sentinel,
      String key,
      Mcf.McfGraph.PropertyValues node,
      StringBuilder out,
      boolean sort) {
    if (node.hasErrorMessage()) {
      for (int i = 0, n = node.getLocationsCount(); i < n; i++) {
        LogLocation.Location loc = node.getLocations(i);
        out.append("# From ")
            .append(loc.getFile())
            .append(':')
            .append(loc.getLineNumber())
            .append('\n');
      }
      out.append("# Error: ").append(node.getErrorMessage()).append('\n');
    }
    out.append(sentinel).append(": ").append(key).append('\n');

    if (!sort) {
      for (Map.Entry<String, Mcf.McfGraph.Values> pv : node.getPvsMap().entrySet()) {
        Mcf.McfGraph.Values vals = pv.getValue();
        int tvCount = vals.getTypedValuesCount();
        if (tvCount == 0) continue;
        boolean wroteAnyVal = false;
        for (int i = 0; i < tvCount; i++) {
          Mcf.McfGraph.TypedValue tv = vals.getTypedValues(i);
          Mcf.ValueType type = tv.getType();
          String rawVal = tv.getValue();
          if (type != Mcf.ValueType.TEXT
              && type != Mcf.ValueType.RESOLVED_REF
              && rawVal.isEmpty()) {
            continue;
          }
          if (!wroteAnyVal) {
            out.append(pv.getKey()).append(": ");
            wroteAnyVal = true;
          } else {
            out.append(", ");
          }
          appendTypedValue(out, type, rawVal);
        }
        if (wroteAnyVal) {
          out.append('\n');
        }
      }
      out.append('\n');
      return;
    }

    List<String> lines = buildSortedPvLines(node);
    for (int i = 0, n = lines.size(); i < n; i++) {
      out.append(lines.get(i));
    }
    out.append('\n');
  }

  private static void serializeMcfNodeToAppendable(
      String sentinel, String key, Mcf.McfGraph.PropertyValues node, Appendable out, boolean sort)
      throws IOException {
    if (node.hasErrorMessage()) {
      for (int i = 0, n = node.getLocationsCount(); i < n; i++) {
        LogLocation.Location loc = node.getLocations(i);
        out.append("# From ")
            .append(loc.getFile())
            .append(':')
            .append(Long.toString(loc.getLineNumber()))
            .append('\n');
      }
      out.append("# Error: ").append(node.getErrorMessage()).append('\n');
    }
    out.append(sentinel).append(": ").append(key).append('\n');

    if (!sort) {
      for (Map.Entry<String, Mcf.McfGraph.Values> pv : node.getPvsMap().entrySet()) {
        Mcf.McfGraph.Values vals = pv.getValue();
        int tvCount = vals.getTypedValuesCount();
        if (tvCount == 0) continue;
        boolean wroteAnyVal = false;
        for (int i = 0; i < tvCount; i++) {
          Mcf.McfGraph.TypedValue tv = vals.getTypedValues(i);
          Mcf.ValueType type = tv.getType();
          String rawVal = tv.getValue();
          if (type != Mcf.ValueType.TEXT
              && type != Mcf.ValueType.RESOLVED_REF
              && rawVal.isEmpty()) {
            continue;
          }
          if (!wroteAnyVal) {
            out.append(pv.getKey()).append(": ");
            wroteAnyVal = true;
          } else {
            out.append(", ");
          }
          appendTypedValue(out, type, rawVal);
        }
        if (wroteAnyVal) {
          out.append('\n');
        }
      }
      out.append('\n');
      return;
    }

    List<String> lines = buildSortedPvLines(node);
    for (int i = 0, n = lines.size(); i < n; i++) {
      out.append(lines.get(i));
    }
    out.append('\n');
  }

  private static void appendTypedValue(StringBuilder out, Mcf.ValueType type, String rawVal) {
    if (type == Mcf.ValueType.TEXT) {
      out.append('"').append(rawVal).append('"');
    } else if (type == Mcf.ValueType.RESOLVED_REF) {
      out.append(Vocabulary.DCID_PREFIX).append(rawVal);
    } else {
      out.append(rawVal);
    }
  }

  private static void appendTypedValue(Appendable out, Mcf.ValueType type, String rawVal)
      throws IOException {
    if (type == Mcf.ValueType.TEXT) {
      out.append('"').append(rawVal).append('"');
    } else if (type == Mcf.ValueType.RESOLVED_REF) {
      out.append(Vocabulary.DCID_PREFIX).append(rawVal);
    } else {
      out.append(rawVal);
    }
  }

  private static List<String> buildSortedPvLines(Mcf.McfGraph.PropertyValues node) {
    List<String> lines = new ArrayList<>(node.getPvsCount());
    StringBuilder lineBuf = new StringBuilder(64);
    for (Map.Entry<String, Mcf.McfGraph.Values> pv : node.getPvsMap().entrySet()) {
      Mcf.McfGraph.Values valsObj = pv.getValue();
      int tvCount = valsObj.getTypedValuesCount();
      if (tvCount == 0) continue;
      if (tvCount == 1) {
        Mcf.McfGraph.TypedValue tv = valsObj.getTypedValues(0);
        Mcf.ValueType type = tv.getType();
        String rawVal = tv.getValue();
        if (type != Mcf.ValueType.TEXT && type != Mcf.ValueType.RESOLVED_REF && rawVal.isEmpty()) {
          continue;
        }
        lineBuf.setLength(0);
        lineBuf.append(pv.getKey()).append(": ");
        appendTypedValue(lineBuf, type, rawVal);
        lineBuf.append('\n');
        lines.add(lineBuf.toString());
        continue;
      }
      List<String> vals = new ArrayList<>(tvCount);
      for (int i = 0; i < tvCount; i++) {
        String value = getValue(valsObj.getTypedValues(i));
        if (!value.isEmpty()) vals.add(value);
      }
      Collections.sort(vals);
      if (!vals.isEmpty()) {
        lineBuf.setLength(0);
        lineBuf.append(pv.getKey()).append(": ");
        for (int i = 0, n = vals.size(); i < n; i++) {
          if (i > 0) lineBuf.append(", ");
          lineBuf.append(vals.get(i));
        }
        lineBuf.append('\n');
        lines.add(lineBuf.toString());
      }
    }
    Collections.sort(lines);
    return lines;
  }

  public static String serializeMcfNode(
      String nodeId, Mcf.McfGraph.PropertyValues node, boolean sort) {
    StringBuilder result = new StringBuilder(384);
    serializeMcfNodeToBuilder("Node", nodeId, node, result, sort);
    return result.toString();
  }

  public static void serializeMcfNode(
      String sentinel,
      String nodeId,
      Mcf.McfGraph.PropertyValues node,
      Appendable out,
      boolean sort)
      throws IOException {
    if (out instanceof StringBuilder) {
      serializeMcfNodeToBuilder(sentinel, nodeId, node, (StringBuilder) out, sort);
      return;
    }
    serializeMcfNodeToAppendable(sentinel, nodeId, node, out, sort);
  }

  public static String getPropVal(Mcf.McfGraph.PropertyValues node, String property) {
    Mcf.McfGraph.Values vals = node.getPvsOrDefault(property, null);
    if (vals != null && vals.getTypedValuesCount() > 0) {
      return stripNamespace(vals.getTypedValues(0).getValue());
    }
    return "";
  }

  public static List<String> getPropVals(Mcf.McfGraph.PropertyValues node, String property) {
    Mcf.McfGraph.Values vals = node.getPvsOrDefault(property, null);
    if (vals == null) {
      return new ArrayList<>(0);
    }
    int count = vals.getTypedValuesCount();
    if (count == 0) {
      return new ArrayList<>(0);
    }
    List<String> result = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      result.add(stripNamespace(vals.getTypedValues(i).getValue()));
    }
    return result;
  }

  public static List<Mcf.McfGraph.TypedValue> getPropTvs(
      Mcf.McfGraph.PropertyValues node, String property) {
    var vals = node.getPvsOrDefault(property, null);
    if (vals != null) return vals.getTypedValuesList();
    return null;
  }

  public static Mcf.McfGraph.Values newValues(Mcf.ValueType type, String value) {
    Mcf.McfGraph.Values.Builder vals = Mcf.McfGraph.Values.newBuilder();
    Mcf.McfGraph.TypedValue.Builder tv = vals.addTypedValuesBuilder();
    tv.setType(type);
    tv.setValue(value);
    return vals.build();
  }

  // Given a list of MCF graphs, merges common nodes and de-duplicates PVs.
  @SuppressWarnings("unchecked")
  public static Mcf.McfGraph mergeGraphs(List<Mcf.McfGraph> graphs) throws AssertionError {
    if (graphs.isEmpty()) {
      return Mcf.McfGraph.getDefaultInstance();
    }

    if (graphs.size() == 1) {
      Mcf.McfGraph only = graphs.get(0);
      int nodeCount = only.getNodesCount();
      if (nodeCount == 0) {
        return Mcf.McfGraph.newBuilder().setType(only.getType()).build();
      }
      if (nodeCount == 1 && only.hasType()) {
        Mcf.McfGraph.PropertyValues singleNode = only.getNodesMap().values().iterator().next();
        if (singleNode.getPvsCount() == 1
            && !singleNode.hasTemplateNode()
            && !singleNode.hasErrorMessage()) {
          Mcf.McfGraph.Values singleVals = singleNode.getPvsMap().values().iterator().next();
          if (singleVals.getTypedValuesCount() <= 1) {
            return only;
          }
        }
      }
    }

    // node-id -> {prop -> Values (singleton fast-path) or HashSet<TypedValue>}
    HashMap<String, HashMap<String, Object>> dedupMap = new HashMap<>();
    // node-id -> List<Location> (reused immutable list until a second graph adds locations)
    HashMap<String, Object> locationMap = new HashMap<>();

    for (int gIdx = 0, gCount = graphs.size(); gIdx < gCount; gIdx++) {
      Mcf.McfGraph graph = graphs.get(gIdx);
      for (Map.Entry<String, Mcf.McfGraph.PropertyValues> nodeEntry :
          graph.getNodesMap().entrySet()) {
        String nodeId = nodeEntry.getKey();
        Mcf.McfGraph.PropertyValues nodeVal = nodeEntry.getValue();
        if (nodeVal.getPvsCount() > 0) {
          HashMap<String, Object> pvMap = dedupMap.get(nodeId);
          if (pvMap == null) {
            pvMap = new HashMap<>();
            dedupMap.put(nodeId, pvMap);
          }
          for (Map.Entry<String, Mcf.McfGraph.Values> pv : nodeVal.getPvsMap().entrySet()) {
            String prop = pv.getKey();
            Mcf.McfGraph.Values vals = pv.getValue();
            int tvCount = vals.getTypedValuesCount();
            Object existing = pvMap.get(prop);
            if (existing == null) {
              if (tvCount <= 1) {
                pvMap.put(prop, vals);
              } else {
                HashSet<Mcf.McfGraph.TypedValue> set = new HashSet<>();
                for (int i = 0; i < tvCount; i++) {
                  set.add(vals.getTypedValues(i));
                }
                pvMap.put(prop, set);
              }
            } else if (existing instanceof Mcf.McfGraph.Values) {
              if (tvCount == 0) {
                continue;
              }
              Mcf.McfGraph.Values existingVals = (Mcf.McfGraph.Values) existing;
              if (existingVals.getTypedValuesCount() == 0) {
                if (tvCount == 1) {
                  pvMap.put(prop, vals);
                } else {
                  HashSet<Mcf.McfGraph.TypedValue> set = new HashSet<>();
                  for (int i = 0; i < tvCount; i++) {
                    set.add(vals.getTypedValues(i));
                  }
                  pvMap.put(prop, set);
                }
              } else if (tvCount == 1
                  && existingVals.getTypedValues(0).equals(vals.getTypedValues(0))) {
                // Identical single value: keep existing immutable Values proto.
              } else {
                HashSet<Mcf.McfGraph.TypedValue> set = new HashSet<>();
                set.add(existingVals.getTypedValues(0));
                for (int i = 0; i < tvCount; i++) {
                  set.add(vals.getTypedValues(i));
                }
                pvMap.put(prop, set);
              }
            } else {
              HashSet<Mcf.McfGraph.TypedValue> set = (HashSet<Mcf.McfGraph.TypedValue>) existing;
              for (int i = 0; i < tvCount; i++) {
                set.add(vals.getTypedValues(i));
              }
            }
          }
        }
        if (nodeVal.getLocationsCount() > 0) {
          Object existingLoc = locationMap.get(nodeId);
          if (existingLoc == null) {
            locationMap.put(nodeId, nodeVal.getLocationsList());
          } else if (existingLoc instanceof ArrayList) {
            ((ArrayList<LogLocation.Location>) existingLoc).addAll(nodeVal.getLocationsList());
          } else {
            List<LogLocation.Location> prev = (List<LogLocation.Location>) existingLoc;
            ArrayList<LogLocation.Location> merged =
                new ArrayList<>(prev.size() + nodeVal.getLocationsCount());
            merged.addAll(prev);
            merged.addAll(nodeVal.getLocationsList());
            locationMap.put(nodeId, merged);
          }
        }
      }
    }

    Mcf.McfGraph.Builder result = Mcf.McfGraph.newBuilder();
    result.setType(graphs.get(0).getType());
    for (Map.Entry<String, HashMap<String, Object>> node : dedupMap.entrySet()) {
      Mcf.McfGraph.PropertyValues.Builder pvs = Mcf.McfGraph.PropertyValues.newBuilder();
      for (Map.Entry<String, Object> pv : node.getValue().entrySet()) {
        Object valObj = pv.getValue();
        if (valObj instanceof Mcf.McfGraph.Values) {
          pvs.putPvs(pv.getKey(), (Mcf.McfGraph.Values) valObj);
        } else {
          HashSet<Mcf.McfGraph.TypedValue> set = (HashSet<Mcf.McfGraph.TypedValue>) valObj;
          Mcf.McfGraph.Values.Builder tvs = Mcf.McfGraph.Values.newBuilder();
          for (Mcf.McfGraph.TypedValue tv : set) {
            tvs.addTypedValues(tv);
          }
          pvs.putPvs(pv.getKey(), tvs.build());
        }
      }
      Object locs = locationMap.get(node.getKey());
      if (locs != null) {
        pvs.addAllLocations((List<LogLocation.Location>) locs);
      }
      result.putNodes(node.getKey(), pvs.build());
    }
    return result.build();
  }

  public static String stripNamespace(String val) {
    int len = val.length();
    if (len >= 4) {
      char c0 = val.charAt(0);
      if (c0 == 'd') {
        if (val.startsWith(Vocabulary.DCID_PREFIX)) {
          return val.substring(Vocabulary.DCID_PREFIX.length());
        }
        if (val.startsWith(Vocabulary.DC_SCHEMA_PREFIX)) {
          return val.substring(Vocabulary.DC_SCHEMA_PREFIX.length());
        }
      } else if (c0 == 's' && val.startsWith(Vocabulary.SCHEMA_ORG_PREFIX)) {
        return val.substring(Vocabulary.SCHEMA_ORG_PREFIX.length());
      }
    }
    return val;
  }

  // Return whether the node is a statVarObservation node with value of type number.
  public static boolean isSvObWithNumberValue(McfGraph.PropertyValues node) {
    McfGraph.Values nodeValues = node.getPvsOrDefault(Vocabulary.VALUE, null);
    if (nodeValues == null
        || nodeValues.getTypedValuesCount() == 0
        || nodeValues.getTypedValues(0).getType() != ValueType.NUMBER) {
      return false;
    }
    McfGraph.Values typeVals = node.getPvsOrDefault(Vocabulary.TYPE_OF, null);
    if (typeVals == null) {
      return false;
    }
    for (int i = 0, n = typeVals.getTypedValuesCount(); i < n; i++) {
      if (Vocabulary.STAT_VAR_OBSERVATION_TYPE.equals(
          stripNamespace(typeVals.getTypedValues(i).getValue()))) {
        return true;
      }
    }
    return false;
  }

  private static String getValue(Mcf.McfGraph.TypedValue typedValue) {
    if (typedValue.getType() == Mcf.ValueType.TEXT) {
      return "\"" + typedValue.getValue() + "\"";
    } else if (typedValue.getType() == Mcf.ValueType.RESOLVED_REF) {
      return Vocabulary.DCID_PREFIX + typedValue.getValue();
    } else {
      return typedValue.getValue();
    }
  }

  public static Map<String, Set<String>> getExternalIds(Mcf.McfGraph.PropertyValues node) {
    Map<String, Set<String>> idMap = new HashMap<>();
    for (String id : Vocabulary.PLACE_RESOLVABLE_AND_ASSIGNABLE_IDS) {
      Mcf.McfGraph.Values vals = node.getPvsOrDefault(id, null);
      if (vals != null) {
        Set<String> idVals = null;
        for (int i = 0, n = vals.getTypedValuesCount(); i < n; i++) {
          Mcf.McfGraph.TypedValue val = vals.getTypedValues(i);
          if (val.getType() == ValueType.TEXT || val.getType() == ValueType.NUMBER) {
            if (idVals == null) {
              idVals = new HashSet<>();
            }
            idVals.add(val.getValue());
          }
        }
        if (idVals != null) {
          idMap.put(id, idVals);
        }
      }
    }
    return idMap;
  }

  public static boolean isResolvableType(Mcf.McfGraph.PropertyValues node) {
    Mcf.McfGraph.Values typeVals = node.getPvsOrDefault(Vocabulary.TYPE_OF, null);
    if (typeVals == null) {
      return false;
    }
    for (int i = 0, n = typeVals.getTypedValuesCount(); i < n; i++) {
      if (Vocabulary.PLACE_TYPES.contains(stripNamespace(typeVals.getTypedValues(i).getValue()))) {
        return true;
      }
    }
    return false;
  }

  // Return the first value of a TypedValue for a property, or null if none.
  public static String getFirstPropertyValue(
      Mcf.McfGraph.PropertyValuesOrBuilder pvBuilder, String prop) {
    Mcf.McfGraph.Values values = pvBuilder.getPvsOrDefault(prop, null);
    if (values != null && values.getTypedValuesCount() > 0) {
      return stripNamespace(values.getTypedValues(0).getValue());
    }
    return null;
  }

  // Generate SV definition.
  public static String generateSVDefinition(
      Mcf.McfGraph.PropertyValuesOrBuilder pvBuilder,
      Map<String, Mcf.McfGraph.Values> constraintPvs) {
    StringBuilder sb = new StringBuilder(128);
    appendCoreProperties(sb, pvBuilder);
    appendConstraints(sb, constraintPvs);
    return sb.toString();
  }

  private static void appendPart(StringBuilder sb, String prefix, String val) {
    if (sb.length() > 0) {
      sb.append(',');
    }
    sb.append(prefix).append(val);
  }

  private static void appendCoreProperties(
      StringBuilder sb, Mcf.McfGraph.PropertyValuesOrBuilder pvBuilder) {
    String md = getFirstPropertyValue(pvBuilder, Vocabulary.MEASUREMENT_DENOMINATOR);
    if (md != null) appendPart(sb, "md=", md);

    String mq = getFirstPropertyValue(pvBuilder, Vocabulary.MEASUREMENT_QUALIFIER);
    if (mq != null) appendPart(sb, "mq=", mq);

    String st = getFirstPropertyValue(pvBuilder, Vocabulary.STAT_TYPE);
    if (st != null && !st.equals(Vocabulary.MEASURED_VALUE)) appendPart(sb, "st=", st);

    String mp = getFirstPropertyValue(pvBuilder, Vocabulary.MEASURED_PROP);
    if (mp != null) appendPart(sb, "mp=", mp);

    String pt = getFirstPropertyValue(pvBuilder, Vocabulary.POPULATION_TYPE);
    if (pt != null) appendPart(sb, "pt=", pt);
  }

  private static void appendConstraints(
      StringBuilder sb, Map<String, Mcf.McfGraph.Values> constraintPvs) {
    if (constraintPvs.isEmpty()) {
      return;
    }
    List<String> sortedKeys = new ArrayList<>(constraintPvs.keySet());
    Collections.sort(sortedKeys);

    for (int i = 0, n = sortedKeys.size(); i < n; i++) {
      String key = sortedKeys.get(i);
      Mcf.McfGraph.Values value = constraintPvs.get(key);
      if (value != null && value.getTypedValuesCount() > 0) {
        if (sb.length() > 0) {
          sb.append(',');
        }
        sb.append(key).append('=').append(stripNamespace(value.getTypedValues(0).getValue()));
      }
    }
  }
}
