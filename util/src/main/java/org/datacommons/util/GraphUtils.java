package org.datacommons.util;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Scanner;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.datacommons.proto.Mcf.McfGraph;
import org.datacommons.proto.Mcf.McfGraph.PropertyValues;
import org.datacommons.proto.Mcf.McfGraph.TypedValue;
import org.datacommons.proto.Mcf.McfOptimizedGraph;
import org.datacommons.proto.Mcf.McfStatVarObsSeries;
import org.datacommons.proto.Mcf.McfStatVarObsSeries.StatVarObs;
import org.datacommons.proto.Mcf.McfType;
import org.datacommons.proto.Mcf.ValueType;

/** Util functions for processing MCF graphs. */
public class GraphUtils {
  public enum Property {
    /** Properties for a StatVarObservation. */
    typeOf,
    observationAbout,
    variableMeasured,
    observationDate,
    observationPeriod,
    measurementMethod,
    unit,
    value,
    name,
    scalingFactor,
    dcid,
    provenanceUrl;
  }

  public static final String STAT_VAR_OB = "StatVarObservation";

  private static final String DCID_PREFIX = "dcid:";

  private static final String LOCAL_NODE_ID_PATTERN = "^[A-Za-z0-9_@.#-]+/E[0-9]+/[A-Za-z0-9_-]+$";

  private static final Pattern LOCAL_NODE_ID_COMPILED_PATTERN =
      Pattern.compile(LOCAL_NODE_ID_PATTERN);

  private static final String REQ_SV_OBS_PROPS[] = {
    /** Required properties for a StatVarObservation. */
    Property.observationDate.name(),
    Property.observationAbout.name(),
    Property.variableMeasured.name(),
    Property.dcid.name(),
    Property.value.name()
  };

  private static final List<String> PROVENANCE_URL_PROPS =
      List.of("provenanceUrl", "dcid:provenanceUrl");

  private static final Set<String> SVOBS_PROTO_PROPS =
      Set.of(
          /** Standard properties expected in StatVarObservation nodes. */
          Property.typeOf.name(),
          Property.observationAbout.name(),
          Property.variableMeasured.name(),
          Property.observationDate.name(),
          Property.observationPeriod.name(),
          Property.measurementMethod.name(),
          Property.unit.name(),
          Property.value.name(),
          Property.scalingFactor.name(),
          Property.dcid.name(),
          Property.provenanceUrl.name());

  /**
   * Checks if a given property name is one of the standard SVObs properties.
   *
   * @param prop The property name to check.
   * @return True if the property is a standard SVObs property, false otherwise.
   */
  public static boolean isSvObsProp(String prop) {
    return SVOBS_PROTO_PROPS.contains(prop);
  }

  /**
   * Checks if a dcid and local node id are logically equivalent for optimized MCF.
   *
   * @param dcid The DCID of the node.
   * @param localNodeId The local node ID from the graph.
   * @return True if they are equivalent, false otherwise.
   */
  public static boolean useDcidForLocalNodeIdInOptimizedMcf(String dcid, String localNodeId) {
    return localNodeId.equals(dcid)
        || (localNodeId.startsWith(DCID_PREFIX)
            && localNodeId.length() == DCID_PREFIX.length() + dcid.length()
            && localNodeId.regionMatches(DCID_PREFIX.length(), dcid, 0, dcid.length()))
        || LOCAL_NODE_ID_COMPILED_PATTERN.matcher(localNodeId).matches();
  }

  /**
   * Checks if a given set of property values represents a StatVarObservation node.
   *
   * @param pvs The property values to check.
   * @return True if the property values indicate a StatVarObservation, false otherwise.
   */
  public static boolean isObservation(PropertyValues pvs) {
    return getPropVal(pvs, GraphUtils.Property.typeOf.name()).contains(GraphUtils.STAT_VAR_OB);
  }

  /**
   * Updates a PV in an McfGraph instance
   *
   * @param prop property to update
   * @param val_type value type
   * @param val property value
   * @param node node to update
   */
  public static void setPropVal(
      String prop, ValueType val_type, String val, McfGraph.PropertyValues.Builder node) {
    McfGraph.TypedValue tv =
        McfGraph.TypedValue.newBuilder().setType(val_type).setValue(val).build();
    McfGraph.Values v = McfGraph.Values.newBuilder().addTypedValues(tv).build();
    node.putPvs(prop, v);
  }

  /**
   * Gets value for a property from Graph node
   *
   * @param node PVs to read value from
   * @param prop property to fetch
   * @return value for the property
   */
  public static String getPropVal(McfGraph.PropertyValues node, String prop) {
    String target = McfUtil.stripNamespace(prop);
    McfGraph.Values direct = node.getPvsOrDefault(target, null);
    if (direct != null && direct.getTypedValuesCount() > 0) {
      return McfUtil.stripNamespace(direct.getTypedValues(0).getValue());
    }
    for (Map.Entry<String, McfGraph.Values> entry : node.getPvsMap().entrySet()) {
      if (McfUtil.stripNamespace(entry.getKey()).equals(target)) {
        McfGraph.Values v = entry.getValue();
        if (v.getTypedValuesCount() > 0) {
          String val = v.getTypedValues(0).getValue();
          return McfUtil.stripNamespace(val);
        }
      }
    }
    return "";
  }

  /**
   * Gets value for a property from a map of PVs
   *
   * @param pvs a map of property-values
   * @param key property to fetch
   * @return property value
   */
  public static String getPropertyValue(Map<String, McfGraph.Values> pvs, String key) {
    String target = McfUtil.stripNamespace(key);
    McfGraph.Values direct = pvs.get(target);
    if (direct != null) {
      String value = direct.getTypedValuesCount() > 0 ? direct.getTypedValues(0).getValue() : "";
      if (value.contains(",")) {
        value = "\"" + value + "\"";
      }
      return value;
    }
    for (Map.Entry<String, McfGraph.Values> entry : pvs.entrySet()) {
      if (McfUtil.stripNamespace(entry.getKey()).equals(target)) {
        String value =
            entry.getValue().getTypedValuesCount() > 0
                ? entry.getValue().getTypedValues(0).getValue()
                : "";
        if (value.contains(",")) {
          value = "\"" + value + "\"";
        }
        return value;
      }
    }
    return "";
  }

  /**
   * Gets values for a property from a map of PVs
   *
   * @param pvs a map of property-values
   * @param key property to fetch
   * @return list of property values
   */
  public static List<String> getPropertyValues(Map<String, McfGraph.Values> pvs, String key) {
    List<String> result = new ArrayList<>();
    String target = McfUtil.stripNamespace(key);
    for (Map.Entry<String, McfGraph.Values> entry : pvs.entrySet()) {
      if (McfUtil.stripNamespace(entry.getKey()).equals(target)) {
        if (entry.getValue().getTypedValuesCount() > 0) {
          for (TypedValue val : entry.getValue().getTypedValuesList()) {
            result.add(McfUtil.stripNamespace(val.getValue()));
          }
        }
      }
    }
    return result;
  }

  /**
   * Gets the double value of a specific property from a graph node.
   *
   * @param node The graph node (PropertyValues) to read from.
   * @param prop The property name whose value should be retrieved as a double.
   * @return The double value of the property, or Double.NaN if the value is not a valid number.
   */
  public static Double nodeDoubleValue(McfGraph.PropertyValues node, String prop) {
    String str_val = getPropVal(node, prop);
    if (str_val.isEmpty()) throw new IllegalArgumentException("Failed to get double value.");
    try {
      double v = Double.parseDouble(str_val);
      return v;
    } catch (NumberFormatException nfe) {
      return Double.NaN;
    }
  }

  /**
   * Flattens an optimized MCF graph into a list of graph node
   *
   * @param optimized_graph input optimized graph
   * @return list of McfGraph instances, each representing a single StatVarObservation.
   */
  public static List<McfGraph> convertMcfStatVarObsSeriesToMcfGraph(
      McfOptimizedGraph optimized_graph) {
    McfStatVarObsSeries.Key s_key = optimized_graph.getSvObsSeries().getKey(); // Obs series key.

    List<McfGraph> mcf_graphs = new ArrayList<>();
    McfGraph.PropertyValues.Builder base_node = McfGraph.PropertyValues.newBuilder();

    // Set required common PVs.
    setPropVal(Property.typeOf.name(), ValueType.RESOLVED_REF, GraphUtils.STAT_VAR_OB, base_node);
    setPropVal(
        Property.observationAbout.name(),
        ValueType.RESOLVED_REF,
        s_key.getObservationAbout(),
        base_node);
    setPropVal(
        Property.variableMeasured.name(),
        ValueType.RESOLVED_REF,
        s_key.getVariableMeasured(),
        base_node);

    // Set optional common PVs.
    String val;
    if (!(val = s_key.getMeasurementMethod()).isEmpty()) {
      setPropVal(Property.measurementMethod.name(), ValueType.RESOLVED_REF, val, base_node);
    }
    if (!(val = s_key.getObservationPeriod()).isEmpty()) {
      setPropVal(Property.observationPeriod.name(), ValueType.TEXT, val, base_node);
    }
    if (!(val = s_key.getScalingFactor()).isEmpty()) {
      setPropVal(Property.scalingFactor.name(), ValueType.NUMBER, val, base_node);
    }
    if (!(val = s_key.getUnit()).isEmpty()) {
      setPropVal(Property.unit.name(), ValueType.TEXT, val, base_node);
    }
    McfGraph.PropertyValues base = base_node.build();

    for (StatVarObs o : optimized_graph.getSvObsSeries().getSvObsListList()) {
      // Copy common PVs.
      McfGraph.PropertyValues.Builder node = base.toBuilder();
      // Set required PVs.
      setPropVal(Property.dcid.name(), ValueType.TEXT, o.getDcid(), node);
      setPropVal(Property.observationDate.name(), ValueType.TEXT, o.getDate(), node);
      if (o.hasNumber()) {
        setPropVal(Property.value.name(), ValueType.NUMBER, Double.toString(o.getNumber()), node);
      } else if (o.hasText()) {
        setPropVal(Property.value.name(), ValueType.TEXT, o.getText(), node);
      }

      // Set optional PVs.
      for (Map.Entry<String, McfGraph.Values> entry : o.getPvs().getPvsMap().entrySet()) {
        node.putPvs(entry.getKey(), entry.getValue());
      }

      McfGraph.Builder g = McfGraph.newBuilder();
      g.setType(McfType.INSTANCE_MCF);
      String node_id = o.getLocalNodeId().isEmpty() ? o.getDcid() : o.getLocalNodeId();
      g.putNodes(node_id, node.build());
      mcf_graphs.add(g.build());
    }

    return mcf_graphs;
  }

  /**
   * Converts a single StatVarObservation graph node into an McfStatVarObsSeries proto.
   *
   * @param nodeId The ID of the node in the MCF graph.
   * @param node The McfGraph.PropertyValues representing a StatVarObservation.
   * @return An McfStatVarObsSeries proto containing the data from the input node.
   */
  public static McfStatVarObsSeries convertMcfGraphToMcfStatVarObsSeries(
      String nodeId, McfGraph.PropertyValues node) {
    if (!isObservation(node)) {
      throw new IllegalArgumentException("Not a StatVarObservation");
    }
    for (String prop : REQ_SV_OBS_PROPS) {
      String val = getPropVal(node, prop);
      if (val.isEmpty()) {
        throw new IllegalArgumentException("Missing " + prop);
      }
    }

    McfStatVarObsSeries.Builder res = McfStatVarObsSeries.newBuilder();
    // Assemble key.
    McfStatVarObsSeries.Key.Builder key = McfStatVarObsSeries.Key.newBuilder();
    key.setObservationAbout(getPropVal(node, "observationAbout"));
    key.setVariableMeasured(getPropVal(node, "variableMeasured"));
    String val;
    if (!(val = getPropVal(node, "measurementMethod")).isEmpty()) {
      key.setMeasurementMethod(val);
    }
    if (!(val = getPropVal(node, "observationPeriod")).isEmpty()) {
      key.setObservationPeriod(val);
    }
    if (!(val = getPropVal(node, "scalingFactor")).isEmpty()) {
      key.setScalingFactor(val);
    }
    if (!(val = getPropVal(node, "unit")).isEmpty()) {
      key.setUnit(val);
    }
    for (String prop : PROVENANCE_URL_PROPS) {
      if (!(val = getPropVal(node, prop)).isEmpty()) {
        key.setProvenanceUrl(val);
        break;
      }
    }
    res.setKey(key.build());
    // Assemble StatVarObs.
    McfStatVarObsSeries.StatVarObs.Builder svo = res.addSvObsListBuilder();
    svo.setDate(getPropVal(node, "observationDate"));
    String dcid = getPropVal(node, "dcid");
    svo.setDcid(dcid);
    if (!useDcidForLocalNodeIdInOptimizedMcf(dcid, nodeId)) {
      svo.setLocalNodeId(nodeId);
    }
    Double value;
    if (!(value = nodeDoubleValue(node, "value")).isNaN()) {
      svo.setNumber(value);
    } else { // Non-number value.
      svo.setText(getPropVal(node, "value"));
    }
    McfGraph.PropertyValues.Builder pvs = svo.getPvsBuilder();
    for (Map.Entry<String, McfGraph.Values> entry : node.getPvsMap().entrySet()) {
      String prop = entry.getKey();
      if (isSvObsProp(prop)) continue;

      // Ignore keyString, which is present in lots of existing resolved MCFs.

      if (prop.equals(Vocabulary.KEY_STRING)) continue;

      pvs.putPvs(prop, entry.getValue());
    }
    pvs.build();
    svo.build();
    return res.build();
  }

  /**
   * Converts an MCF string into a graph proto (only SVObs)
   *
   * @param input input mcf string
   * @return An McfGraph proto representing the input MCF string.
   */
  public static McfGraph convertToGraph(String input) {
    return McfParser.parseInstanceMcfString(input, true, null);
  }

  /**
   * Reads an MCF file and converts its content into a list of McfGraph protos.
   *
   * @param fileName The path to the MCF file.
   * @return A list of McfGraph protos, where each proto represents a node or block from the MCF
   *     file.
   */
  public static List<McfGraph> readMcfFile(String fileName) throws IOException {
    List<McfGraph> graphList = new ArrayList<>();
    try (Scanner scanner = new Scanner(new File(fileName), StandardCharsets.UTF_8)) {
      scanner.useDelimiter("\n\n");
      while (scanner.hasNext()) {
        graphList.add(convertToGraph(scanner.next()));
      }
    }
    return graphList;
  }

  /**
   * Converts an MCF file text into a list of McfGraph protos.
   *
   * @param mcfString Contents of MCF file.
   * @return A list of McfGraph protos, where each proto represents a node or block from the MCF
   *     file.
   */
  public static List<McfGraph> readMcfString(String mcfString) {
    List<McfGraph> graphList = new ArrayList<>();
    Scanner scanner = new Scanner(mcfString);
    scanner.useDelimiter("\n\n");
    while (scanner.hasNext()) {
      String token = scanner.next();
      McfGraph g = convertToGraph(token);
      graphList.add(g);
    }
    scanner.close();
    return graphList;
  }

  /**
   * Builds an OptimizedMcfGraph proto from a list of McfGraph protos. This function groups
   * StatVarObservations by their key.
   *
   * @param graph A list of McfGraph protos, typically representing StatVarObservations.
   * @return An OptimizedMcfGraph proto containing the grouped StatVarObservations.
   */
  public static List<McfOptimizedGraph> buildOptimizedMcfGraph(List<McfGraph> graph) {
    List<McfStatVarObsSeries> svoList = new ArrayList<>();
    for (McfGraph g : graph) {
      for (Map.Entry<String, PropertyValues> entry : g.getNodesMap().entrySet()) {
        PropertyValues pv = entry.getValue();
        if (isObservation(pv)) {
          McfStatVarObsSeries svoSeries = convertMcfGraphToMcfStatVarObsSeries(entry.getKey(), pv);
          svoList.add(svoSeries);
        }
      }
    }

    return buildOptimizedMcfGraphFromSeries(svoList);
  }

  /**
   * Builds an OptimizedMcfGraph proto from a list of McfStatVarObsSeries. This function groups
   * StatVarObservations by their key. This is a memory-efficient version that works with
   * pre-extracted observation series instead of full graphs.
   *
   * @param svoList A list of McfStatVarObsSeries protos.
   * @return A list of McfOptimizedGraph protos containing the grouped StatVarObservations.
   */
  public static List<McfOptimizedGraph> buildOptimizedMcfGraphFromSeries(
      List<McfStatVarObsSeries> svoList) {
    Map<McfStatVarObsSeries.Key, List<McfStatVarObsSeries>> svoByKey =
        svoList.stream().collect(Collectors.groupingBy(McfStatVarObsSeries::getKey));
    List<McfOptimizedGraph> res = new ArrayList<>();
    svoByKey.forEach(
        (K, V) -> {
          McfOptimizedGraph.Builder g = McfOptimizedGraph.newBuilder();

          McfStatVarObsSeries.Builder svObsSeries = McfStatVarObsSeries.newBuilder();
          svObsSeries.setKey(K);
          for (McfStatVarObsSeries svo : V) {
            svObsSeries.addAllSvObsList(svo.getSvObsListList());
          }
          g.setSvObsSeries(svObsSeries.build());
          res.add(g.build());
        });
    return res;
  }

  /**
   * Reads an optimized MCF graph from a file.
   *
   * @param file The path to the optimized MCF graph file.
   * @return A list of McfOptimizedGraph protos.
   */
  public static List<McfOptimizedGraph> readOptimizedGraph(String file) {
    try (FileInputStream fis = new FileInputStream(file)) {
      List<McfOptimizedGraph> result = new ArrayList<>();
      McfOptimizedGraph graph;
      while ((graph = McfOptimizedGraph.parseDelimitedFrom(fis)) != null) {
        result.add(graph);
      }
      return result;
    } catch (IOException e) {
      e.printStackTrace();
      return null;
    }
  }
}
