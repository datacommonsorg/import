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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.datacommons.proto.Debug;
import org.datacommons.proto.Mcf;
import org.datacommons.proto.Mcf.McfGraph.TypedValue;

// Checks common types of nodes on naming and schema requirements.
//
// TODO: Add more column information
// TODO: Pass in associated SV nodes to validate SVObs better.
public class McfChecker {
  private static int MAX_DCID_LENGTH = 256;
  private static final List<String> PROPS_ONLY_IN_PROP =
      List.of(Vocabulary.DOMAIN_INCLUDES, Vocabulary.RANGE_INCLUDES, Vocabulary.SUB_PROPERTY_OF);
  private static List<String> PROPS_ONLY_IN_CLASS = List.of(Vocabulary.SUB_CLASS_OF);
  private static Set<String> CLASS_REFS_IN_CLASS =
      Set.of(Vocabulary.NAME, Vocabulary.LABEL, Vocabulary.DCID, Vocabulary.SUB_CLASS_OF);
  private static Set<String> CLASS_REFS_IN_PROP =
      Set.of(Vocabulary.DOMAIN_INCLUDES, Vocabulary.RANGE_INCLUDES);
  private static Set<String> PROP_REFS_IN_PROP =
      Set.of(Vocabulary.NAME, Vocabulary.LABEL, Vocabulary.DCID, Vocabulary.SUB_PROPERTY_OF);

  // ASCII lookup tables matching VALID_DCID_PATTERN ("^[\\w&/%\\)\\(+\\-\\.:]+$")
  // and VALID_BIO_DCID_PATTERN ("^[\\w&/%\\)\\(+\\-\\.'\\*><\\]\\[|:; ]+$").
  // Includes: a-z A-Z 0-9 _ & + - % / . )( :
  private static final boolean[] VALID_DCID_CHAR = new boolean[128];
  // Everything in VALID_DCID_CHAR, and then: ' * >< ][ | ; <space>
  // TODO: Drop this after Bio DCIDs are fixed
  private static final boolean[] VALID_BIO_DCID_CHAR = new boolean[128];

  static {
    for (char c = 'a'; c <= 'z'; c++) {
      VALID_DCID_CHAR[c] = true;
    }
    for (char c = 'A'; c <= 'Z'; c++) {
      VALID_DCID_CHAR[c] = true;
    }
    for (char c = '0'; c <= '9'; c++) {
      VALID_DCID_CHAR[c] = true;
    }
    String extraValid = "_&/%) (+-.:";
    for (int i = 0; i < extraValid.length(); i++) {
      char c = extraValid.charAt(i);
      if (c != ' ') {
        VALID_DCID_CHAR[c] = true;
      }
    }
    System.arraycopy(VALID_DCID_CHAR, 0, VALID_BIO_DCID_CHAR, 0, VALID_DCID_CHAR.length);
    String extraBio = "'*><][|; ";
    for (int i = 0; i < extraBio.length(); i++) {
      VALID_BIO_DCID_CHAR[extraBio.charAt(i)] = true;
    }
  }

  private Mcf.McfGraph graph;
  private Mcf.McfType mcfType;
  private LogWrapper logCtx;
  private Set<String> columns; // Relevant only when mcfType == TEMPLATE_MCF
  boolean nodeFailure = false; // Failure of a specific node being processed.
  private ExistenceChecker existenceChecker;
  private StatVarState svState;
  boolean shouldCheckObservationAbout; // Should check for observationAbout existence on SVObs
  boolean allowNanSVObs;

  // Argument |graph| may be Instance or Template MCF.
  // TODO: Package args into a struct-like class to simplify function signatures
  public static boolean check(
      Mcf.McfGraph graph,
      ExistenceChecker existenceChecker,
      StatVarState svState,
      boolean shouldCheckObservationAbout,
      boolean allowNanSVObs,
      LogWrapper logCtx)
      throws IOException, InterruptedException {
    return new McfChecker(
            graph,
            graph.getType(),
            null,
            existenceChecker,
            svState,
            shouldCheckObservationAbout,
            allowNanSVObs,
            logCtx)
        .check();
  }

  public static boolean check(
      Mcf.McfGraph graph,
      ExistenceChecker existenceChecker,
      StatVarState svState,
      LogWrapper logCtx)
      throws IOException, InterruptedException {
    return check(graph, existenceChecker, svState, false, true, logCtx);
  }

  // Post-mutation check for graphs whose nodes were already validated by TmcfCsvParser.
  // When |mutated| is false, skips deterministic checks already validated during parsing and
  // executes only the delta (allowNanSVObs, svState, and existence checks).
  public static boolean checkPostMutate(
      Mcf.McfGraph graph,
      ExistenceChecker existenceChecker,
      StatVarState svState,
      boolean checkObsAbout,
      boolean allowNanSVObs,
      boolean mutated,
      LogWrapper logCtx)
      throws IOException, InterruptedException {
    if (mutated || graph.getType() == Mcf.McfType.TEMPLATE_MCF) {
      return check(graph, existenceChecker, svState, checkObsAbout, allowNanSVObs, logCtx);
    }
    if (existenceChecker == null && allowNanSVObs && svState == null) {
      return true;
    }
    return new McfChecker(
            graph,
            graph.getType(),
            null,
            existenceChecker,
            svState,
            checkObsAbout,
            allowNanSVObs,
            logCtx)
        .checkDeltaAfterParser();
  }

  // Used to check a single node from TMcfCsvParser.
  public static boolean checkNode(
      Mcf.McfType mcfType, String nodeId, Mcf.McfGraph.PropertyValues node, LogWrapper logCtx)
      throws IOException, InterruptedException {
    if (mcfType == Mcf.McfType.TEMPLATE_MCF) {
      Mcf.McfGraph.Builder nodeGraph = Mcf.McfGraph.newBuilder();
      nodeGraph.setType(mcfType);
      nodeGraph.putNodes(nodeId, node);
      return new McfChecker(nodeGraph.build(), mcfType, null, null, null, false, true, logCtx)
          .check();
    }
    McfChecker checker = new McfChecker(null, mcfType, null, null, null, false, true, logCtx);
    checker.checkNode(nodeId, node);
    return !checker.nodeFailure;
  }

  // Used with Template MCF when there are columns from CSV header.
  public static boolean checkTemplate(
      Mcf.McfGraph graph, Set<String> columns, ExistenceChecker existenceChecker, LogWrapper logCtx)
      throws IOException, InterruptedException {
    return new McfChecker(
            graph, graph.getType(), columns, existenceChecker, null, false, true, logCtx)
        .check();
  }

  // Version of checkTemplate that allows to specify "allowNanSVObs"
  public static boolean checkTemplate(
      Mcf.McfGraph graph,
      Set<String> columns,
      ExistenceChecker existenceChecker,
      LogWrapper logCtx,
      boolean allowNanSVObs)
      throws IOException, InterruptedException {
    return new McfChecker(
            graph, graph.getType(), columns, existenceChecker, null, false, allowNanSVObs, logCtx)
        .check();
  }

  private McfChecker(
      Mcf.McfGraph graph,
      Mcf.McfType mcfType,
      Set<String> columns,
      ExistenceChecker existenceChecker,
      StatVarState svState,
      boolean shouldCheckObservationAbout,
      boolean allowNanSVObs,
      LogWrapper logCtx) {
    this.graph = graph;
    this.mcfType = mcfType;
    this.columns = columns;
    this.logCtx = logCtx;
    this.existenceChecker = existenceChecker;
    this.svState = svState;
    this.shouldCheckObservationAbout = shouldCheckObservationAbout;
    this.allowNanSVObs = allowNanSVObs;
  }

  // Returns true if there was no sanity error found.
  private boolean check() throws IOException, InterruptedException {
    boolean foundFailure = false;
    // Reading nodes directly avoids copying the whole graph for every node.
    for (Map.Entry<String, Mcf.McfGraph.PropertyValues> entry : graph.getNodesMap().entrySet()) {
      nodeFailure = false;
      String nodeId = entry.getKey();
      Mcf.McfGraph.PropertyValues node = entry.getValue();
      checkNode(nodeId, node);
      if (mcfType == Mcf.McfType.TEMPLATE_MCF) {
        checkTemplateNode(nodeId, node);
      }
      foundFailure |= nodeFailure;
    }
    return !foundFailure;
  }

  // Runs only the delta checks not performed by TmcfCsvParser's checkNode() call:
  // existence checks, allowNanSVObs=false check, and StatVarState check.
  private boolean checkDeltaAfterParser() throws IOException, InterruptedException {
    boolean foundFailure = false;
    for (Map.Entry<String, Mcf.McfGraph.PropertyValues> entry : graph.getNodesMap().entrySet()) {
      nodeFailure = false;
      Mcf.McfGraph.PropertyValues node = entry.getValue();
      String nodeId = node.hasTemplateNode() ? node.getTemplateNode() : entry.getKey();

      Mcf.McfGraph.Values typeVals = node.getPvsOrDefault(Vocabulary.TYPE_OF, null);
      String singleType = null;
      Set<String> multiTypes = null;
      if (typeVals != null) {
        int typeCount = typeVals.getTypedValuesCount();
        if (typeCount == 1) {
          singleType = McfUtil.stripNamespace(typeVals.getTypedValues(0).getValue());
        } else if (typeCount > 1) {
          multiTypes = new HashSet<>(typeCount * 2);
          for (int i = 0; i < typeCount; i++) {
            multiTypes.add(McfUtil.stripNamespace(typeVals.getTypedValues(i).getValue()));
          }
        }
      }

      if (existenceChecker != null) {
        for (Map.Entry<String, Mcf.McfGraph.Values> pv : node.getPvsMap().entrySet()) {
          String prop = pv.getKey();
          if (prop.isEmpty()) {
            continue;
          }
          submitPropExistenceCheck(prop, nodeId, node);
          if (shouldCheckExistence(prop, singleType, multiTypes)) {
            Mcf.McfGraph.Values vals = pv.getValue();
            for (int i = 0, tvCount = vals.getTypedValuesCount(); i < tvCount; i++) {
              TypedValue tv = vals.getTypedValues(i);
              if (tv.getType() == Mcf.ValueType.RESOLVED_REF && !tv.getValue().isEmpty()) {
                submitValueExistenceCheck(prop, tv.getValue(), nodeId, node);
              }
            }
          }
        }
      }

      if (multiTypes != null) {
        for (String typeOf : multiTypes) {
          checkDeltaByType(typeOf, nodeId, node);
        }
      } else if (singleType != null) {
        checkDeltaByType(singleType, nodeId, node);
      }

      foundFailure |= nodeFailure;
    }
    return !foundFailure;
  }

  private void checkDeltaByType(String typeOf, String nodeId, Mcf.McfGraph.PropertyValues node)
      throws IOException, InterruptedException {
    if (Vocabulary.isStatVarObs(typeOf)) {
      if (!this.allowNanSVObs) {
        Mcf.McfGraph.Values valuePv = node.getPvsOrDefault(Vocabulary.VALUE, null);
        if (valuePv != null && valuePv.getTypedValuesCount() == 1) {
          TypedValue typedValue = valuePv.getTypedValues(0);
          String observationValue = McfUtil.stripNamespace(typedValue.getValue());
          if (!observationValue.isEmpty() && typedValue.getType() != Mcf.ValueType.NUMBER) {
            addLog(
                "Sanity_SVObs_Value_NotANumber",
                "Found a non-numeric type in the value field of StatVarObservation but allowNanSVObs was false :: value: '"
                    + observationValue
                    + "', type: '"
                    + typedValue.getType().toString()
                    + "', property: '"
                    + Vocabulary.GENERIC_VALUE
                    + "', node: '"
                    + nodeId
                    + "'",
                node);
          }
        }
      }
      if (shouldCheckObservationAbout && existenceChecker != null) {
        String observationAbout = McfUtil.getPropVal(node, Vocabulary.OBSERVATION_ABOUT);
        submitObsAboutExistenceCheck(observationAbout, node);
      }
    } else if (Vocabulary.isStatVar(typeOf)) {
      if (existenceChecker != null) {
        String mProp = McfUtil.getPropVal(node, Vocabulary.MEASURED_PROP);
        if (!mProp.isEmpty()) {
          String popType = McfUtil.getPropVal(node, Vocabulary.POPULATION_TYPE);
          submitTripleExistenceCheck(mProp, Vocabulary.DOMAIN_INCLUDES, popType, nodeId, node);
        }
      }
      if (svState != null && !nodeFailure) {
        nodeFailure = !svState.check(nodeId, node);
      }
    }
  }

  private void checkNode(String nodeId, Mcf.McfGraph.PropertyValues node)
      throws IOException, InterruptedException {
    if (node.hasTemplateNode()) {
      // The TMCF node ref is more user-friendly.
      nodeId = node.getTemplateNode();
    }
    Mcf.McfGraph.Values typeVals = node.getPvsOrDefault(Vocabulary.TYPE_OF, null);
    String singleType = null;
    Set<String> multiTypes = null;
    if (typeVals == null || typeVals.getTypedValuesCount() == 0) {
      addLog(
          "Sanity_MissingOrEmpty_" + Vocabulary.TYPE_OF,
          "Found a missing or empty property value :: property: '"
              + Vocabulary.TYPE_OF
              + "', node: '"
              + nodeId
              + "', type: 'Thing'",
          node);
    } else if (typeVals.getTypedValuesCount() == 1) {
      singleType = McfUtil.stripNamespace(typeVals.getTypedValues(0).getValue());
      if (singleType.equals(Vocabulary.THING_TYPE)) {
        addLog("Sanity_TypeThing", "Found a node with type Thing :: node: '" + nodeId + "'", node);
      }
    } else {
      int typeCount = typeVals.getTypedValuesCount();
      multiTypes = new HashSet<>(typeCount * 2);
      for (int i = 0; i < typeCount; i++) {
        multiTypes.add(McfUtil.stripNamespace(typeVals.getTypedValues(i).getValue()));
      }
      checkTypes(nodeId, node, multiTypes);
    }

    checkCommonPvs(nodeId, node, singleType, multiTypes);

    if (multiTypes != null) {
      for (String typeOf : multiTypes) {
        checkNodeByType(typeOf, nodeId, node);
      }
    } else if (singleType != null) {
      checkNodeByType(singleType, nodeId, node);
    }
  }

  private void checkNodeByType(String typeOf, String nodeId, Mcf.McfGraph.PropertyValues node)
      throws IOException, InterruptedException {
    if (Vocabulary.isStatVarObs(typeOf)) {
      checkSVObs(nodeId, node);
    } else if (typeOf.equals(Vocabulary.CLASS_TYPE) || typeOf.equals(Vocabulary.PROPERTY_TYPE)) {
      checkClassOrProp(typeOf, nodeId, node);
    } else if (Vocabulary.isStatVar(typeOf)) {
      checkStatVar(nodeId, node);
    } else if (Vocabulary.isLegacyObservation(typeOf)) {
      checkLegacyObs(nodeId, node);
    } else if (Vocabulary.isPopulation(typeOf)) {
      checkLegacyPopulation(nodeId, node);
    }
  }

  private void checkTemplateNode(String nodeId, Mcf.McfGraph.PropertyValues node) {
    for (Map.Entry<String, Mcf.McfGraph.Values> pv : node.getPvsMap().entrySet()) {
      for (Mcf.McfGraph.TypedValue tv : pv.getValue().getTypedValuesList()) {
        if (tv.getType() == Mcf.ValueType.TABLE_ENTITY) {
          if (!graph.getNodesMap().containsKey(tv.getValue())) {
            addLog(
                "Sanity_TmcfMissingEntityDef",
                "No definition found for a referenced 'E:' value :: reference: '"
                    + tv.getValue()
                    + "', property: '"
                    + pv.getKey()
                    + "' node: '"
                    + nodeId
                    + "'",
                node);
            continue;
          }
        } else if (tv.getType() == Mcf.ValueType.TABLE_COLUMN) {
          // NOTE: If the MCF had parsed, the schema terms should be valid.
          LogCb logCb =
              new LogCb(logCtx, Debug.Log.Level.LEVEL_ERROR, node)
                  .setDetail(LogCb.VALUE_KEY, tv.getValue())
                  .setDetail(LogCb.NODE_KEY, nodeId);
          McfParser.SchemaTerm term = McfParser.parseSchemaTerm(tv.getValue(), logCb);
          if (term.type != McfParser.SchemaTerm.Type.COLUMN) {
            addLog(
                "Sanity_UnexpectedNonColumn",
                "Expected value to be a TMCF column that starts with 'C:' :: value: '"
                    + tv.getValue()
                    + "', property: '"
                    + pv.getKey()
                    + "', node: '"
                    + nodeId
                    + "'",
                node);
            continue;
          }
          if (columns != null && !columns.contains(term.value)) {
            addLog(
                "Sanity_TmcfMissingColumn",
                "Column referred to in TMCF is missing from CSV header :: column: '"
                    + term.value
                    + "', node: '"
                    + nodeId
                    + "'",
                node);
            continue;
          }
        }
      }
    }
  }

  private void checkStatVar(String nodeId, Mcf.McfGraph.PropertyValues node)
      throws IOException, InterruptedException {
    String popType =
        // Only Warn if popType is not set. No need for an Error.
        checkRequiredSingleValueProp(
            Debug.Log.Level.LEVEL_WARNING,
            nodeId,
            node,
            Vocabulary.STAT_VAR_TYPE,
            Vocabulary.POPULATION_TYPE);
    if (!popType.isEmpty()) {
      checkInitCasing(nodeId, node, Vocabulary.POPULATION_TYPE, popType, "", true);
    }

    String mProp =
        checkRequiredSingleValueProp(
            nodeId, node, Vocabulary.STAT_VAR_TYPE, Vocabulary.MEASURED_PROP);
    if (!mProp.isEmpty()) {
      var dcid = McfUtil.getPropVal(node, Vocabulary.DCID);
      if (!mProp.equals(dcid)) {
        // Perform init-casing check for measuredProperty when it is not a schema-less SV
        // (schema-less SVs have a self-referential measuredProperty that can have any casing).
        checkInitCasing(nodeId, node, Vocabulary.MEASURED_PROP, mProp, "", false);
      }
    }
    // TODO: Do this check for all constraint properties too.
    if (existenceChecker != null && !mProp.isEmpty()) {
      submitTripleExistenceCheck(mProp, Vocabulary.DOMAIN_INCLUDES, popType, nodeId, node);
    }

    String statType =
        checkRequiredSingleValueProp(nodeId, node, Vocabulary.STAT_VAR_TYPE, Vocabulary.STAT_TYPE);
    if (!statType.isEmpty()
        && !Vocabulary.isStatValueProperty(statType)
        && !statType.equals(Vocabulary.MEASUREMENT_RESULT)) {
      addLog(
          "Sanity_UnknownStatType",
          "Found an unknown statType value :: value: '" + statType + "', node: '" + nodeId + "'",
          node);
    }

    // Every SV must have DCID defined.
    checkRequiredSingleValueProp(nodeId, node, Vocabulary.STAT_VAR_TYPE, Vocabulary.DCID);

    if (svState != null && !nodeFailure) {
      nodeFailure = !svState.check(nodeId, node);
    }
  }

  private void checkSVObs(String nodeId, Mcf.McfGraph.PropertyValues node)
      throws IOException, InterruptedException {
    checkRequiredSingleValueProp(
        nodeId, node, Vocabulary.STAT_VAR_OBSERVATION_TYPE, Vocabulary.VARIABLE_MEASURED);
    String observationAbout =
        checkRequiredSingleValueProp(
            nodeId, node, Vocabulary.STAT_VAR_OBSERVATION_TYPE, Vocabulary.OBSERVATION_ABOUT);
    String obsDate =
        checkRequiredSingleValueProp(
            nodeId, node, Vocabulary.STAT_VAR_OBSERVATION_TYPE, Vocabulary.OBSERVATION_DATE);
    if (mcfType != Mcf.McfType.TEMPLATE_MCF
        && !obsDate.isEmpty()
        && StringUtil.getValidISO8601DatePattern(obsDate).isEmpty()) {
      addLog(
          "Sanity_InvalidObsDate",
          "Found a non-ISO8601 compliant date value :: value: '"
              + obsDate
              + "', property: '"
              + Vocabulary.OBSERVATION_DATE
              + "', node: '"
              + nodeId
              + "'",
          node);
    }
    Mcf.McfGraph.Values valuePv = node.getPvsOrDefault(Vocabulary.GENERIC_VALUE, null);
    String observationValue =
        checkRequiredSingleValueProp(
            Debug.Log.Level.LEVEL_WARNING,
            nodeId,
            node,
            Vocabulary.STAT_VAR_OBSERVATION_TYPE,
            Vocabulary.GENERIC_VALUE,
            valuePv);

    // Raise an error if the SVObs Value is not a number (NaN) and the flag to
    // allow NaN SVObs is false
    if (!this.allowNanSVObs
        && observationValue != ""
        && valuePv != null
        && valuePv.getTypedValuesCount() > 0) {
      TypedValue typedValue = valuePv.getTypedValues(0);
      if (typedValue.getType() != Mcf.ValueType.NUMBER) {
        addLog(
            "Sanity_SVObs_Value_NotANumber",
            "Found a non-numeric type in the value field of StatVarObservation but allowNanSVObs was false :: value: '"
                + observationValue
                + "', type: '"
                + typedValue.getType().toString()
                + "', property: '"
                + Vocabulary.GENERIC_VALUE
                + "', node: '"
                + nodeId
                + "'",
            node);
      }
    }

    if (shouldCheckObservationAbout && existenceChecker != null) {
      submitObsAboutExistenceCheck(observationAbout, node);
    }
  }

  private void checkLegacyPopulation(String nodeId, Mcf.McfGraph.PropertyValues node) {
    String popType =
        checkRequiredSingleValueProp(
            nodeId, node, "StatisticalPopulation", Vocabulary.POPULATION_TYPE);
    if (!popType.isEmpty()) {
      checkInitCasing(nodeId, node, Vocabulary.POPULATION_TYPE, popType, "", true);
    }

    checkRequiredSingleValueProp(nodeId, node, "StatisticalPopulation", Vocabulary.LOCATION);
  }

  private void checkLegacyObs(String nodeId, Mcf.McfGraph.PropertyValues node) {
    String mProp =
        checkRequiredSingleValueProp(
            nodeId, node, Vocabulary.LEGACY_OBSERVATION_TYPE_SUFFIX, Vocabulary.MEASURED_PROP);
    if (!mProp.isEmpty()) {
      checkInitCasing(nodeId, node, Vocabulary.MEASURED_PROP, mProp, "", false);
    }

    checkRequiredSingleValueProp(
        nodeId, node, Vocabulary.LEGACY_OBSERVATION_TYPE_SUFFIX, Vocabulary.OBSERVED_NODE);

    String obsDate =
        checkRequiredSingleValueProp(
            nodeId, node, Vocabulary.LEGACY_OBSERVATION_TYPE_SUFFIX, Vocabulary.OBSERVATION_DATE);
    if (mcfType != Mcf.McfType.TEMPLATE_MCF
        && !obsDate.isEmpty()
        && StringUtil.getValidISO8601DatePattern(obsDate).isEmpty()) {
      addLog(
          "Sanity_InvalidObsDate",
          "Found a non-ISO8601 compliant date value :: value: '"
              + obsDate
              + "', property: '"
              + Vocabulary.OBSERVATION_DATE
              + "', node: '"
              + nodeId
              + "'",
          node);
    }

    boolean value_present = false;
    for (Map.Entry<String, Mcf.McfGraph.Values> pv : node.getPvsMap().entrySet()) {
      String prop = pv.getKey();
      if (Vocabulary.isStatValueProperty(prop)) {
        String val =
            checkRequiredSingleValueProp(
                Debug.Log.Level.LEVEL_ERROR,
                nodeId,
                node,
                Vocabulary.LEGACY_OBSERVATION_TYPE_SUFFIX,
                prop,
                pv.getValue());
        if (mcfType != Mcf.McfType.TEMPLATE_MCF && !val.isEmpty()) {
          if (!StringUtil.isNumber(val)) {
            addLog(
                "Sanity_NonDoubleObsValue",
                "Found a non-double Observation value :: value: '"
                    + val
                    + "', property: '"
                    + prop
                    + "', node: '"
                    + nodeId
                    + "'",
                node);
          }
        }
        value_present = true;
      }
    }
    if (!value_present) {
      Mcf.McfGraph.Values mrVals = node.getPvsOrDefault(Vocabulary.MEASUREMENT_RESULT, null);
      if (mrVals == null || mrVals.getTypedValuesCount() == 0) {
        addLog(
            Debug.Log.Level.LEVEL_WARNING,
            "Sanity_ObsMissingValueProp",
            "Observation node missing value property :: node: '" + nodeId + "'",
            node);
      } else {
        checkRequiredSingleValueProp(
            Debug.Log.Level.LEVEL_ERROR,
            nodeId,
            node,
            Vocabulary.LEGACY_OBSERVATION_TYPE_SUFFIX,
            Vocabulary.MEASUREMENT_RESULT,
            mrVals);
      }
    }
  }

  // Returns true if we want to check existence for the given prop and types.
  private boolean shouldCheckExistence(String prop, String singleType, Set<String> multiTypes) {
    if (multiTypes != null) {
      return shouldCheckExistence(prop, multiTypes);
    }
    if (singleType == null) {
      return true;
    }
    if (singleType.equals(Vocabulary.LEGACY_POPULATION_TYPE_SUFFIX)
        || singleType.equals(Vocabulary.LEGACY_OBSERVATION_TYPE_SUFFIX)) {
      return false;
    }
    // For StatVarObs, we check variableMeasured, measurementMethod and unit only.
    if (singleType.equals(Vocabulary.STAT_VAR_OBSERVATION_TYPE)) {
      return prop.equals(Vocabulary.VARIABLE_MEASURED)
          || prop.equals(Vocabulary.MEASUREMENT_METHOD)
          || prop.equals(Vocabulary.UNIT);
    }
    return true;
  }

  private boolean shouldCheckExistence(String prop, Set<String> types) {
    if (types.contains(Vocabulary.LEGACY_POPULATION_TYPE_SUFFIX)
        || types.contains(Vocabulary.LEGACY_OBSERVATION_TYPE_SUFFIX)) {
      return false;
    }
    // For StatVarObs, we check variableMeasured, measurementMethod and unit only.
    if (types.contains(Vocabulary.STAT_VAR_OBSERVATION_TYPE)
        && !prop.equals(Vocabulary.VARIABLE_MEASURED)
        && !prop.equals(Vocabulary.MEASUREMENT_METHOD)
        && !prop.equals(Vocabulary.UNIT)) {
      return false;
    }
    return true;
  }

  private LogWrapper existenceLogCtx() {
    if (logCtx instanceof ChunkLog) {
      LogWrapper parent = ((ChunkLog) logCtx).getParent();
      if (parent != null) {
        return parent;
      }
    }
    return logCtx;
  }

  private void submitPropExistenceCheck(
      String prop, String nodeId, Mcf.McfGraph.PropertyValues node)
      throws IOException, InterruptedException {
    if (existenceChecker.tryFastNodeHit(prop)) {
      return;
    }
    LogCb logCb =
        new LogCb(existenceLogCtx(), Debug.Log.Level.LEVEL_WARNING, node)
            .setDetail(LogCb.PREF_KEY, prop)
            .setDetail(LogCb.NODE_KEY, nodeId)
            .setCounterSuffix(Vocabulary.PROPERTY_TYPE);
    existenceChecker.submitNodeCheck(prop, logCb);
  }

  private void submitValueExistenceCheck(
      String prop, String rawVal, String nodeId, Mcf.McfGraph.PropertyValues node)
      throws IOException, InterruptedException {
    String value = rawVal;
    if (prop.equals(Vocabulary.MEASUREMENT_METHOD) && value.contains("dcAggregate/")) {
      value = value.replace("dcAggregate/", "");
    }
    if (existenceChecker.tryFastNodeHit(value)) {
      return;
    }
    LogCb logCb =
        new LogCb(existenceLogCtx(), Debug.Log.Level.LEVEL_WARNING, node)
            .setDetail(LogCb.VREF_KEY, rawVal)
            .setDetail(LogCb.PROP_KEY, prop)
            .setDetail(LogCb.NODE_KEY, nodeId)
            .setCounterSuffix(prop);
    existenceChecker.submitNodeCheck(value, logCb);
  }

  private void submitObsAboutExistenceCheck(
      String observationAbout, Mcf.McfGraph.PropertyValues node)
      throws IOException, InterruptedException {
    if (existenceChecker.tryFastNodeHit(observationAbout)) {
      return;
    }
    LogCb logCb =
        new LogCb(existenceLogCtx(), Debug.Log.Level.LEVEL_ERROR, node)
            .setDetail(LogCb.PREF_KEY, Vocabulary.OBSERVATION_ABOUT)
            .setDetail(LogCb.NODE_KEY, observationAbout)
            .setCounterSuffix(Vocabulary.OBSERVATION_ABOUT);
    existenceChecker.submitNodeCheck(observationAbout, logCb);
  }

  private void submitTripleExistenceCheck(
      String sub, String pred, String obj, String nodeId, Mcf.McfGraph.PropertyValues node)
      throws IOException, InterruptedException {
    if (existenceChecker.tryFastTripleHit(sub, pred, obj)) {
      return;
    }
    LogCb logCb =
        new LogCb(existenceLogCtx(), Debug.Log.Level.LEVEL_WARNING, node)
            .setDetail(LogCb.SUB_KEY, sub)
            .setDetail(LogCb.PRED_KEY, pred)
            .setDetail(LogCb.OBJ_KEY, obj)
            .setDetail(LogCb.NODE_KEY, nodeId)
            .setCounterSuffix(pred);
    existenceChecker.submitTripleCheck(sub, pred, obj, logCb);
  }

  private void checkCommonPvs(
      String nodeId, Mcf.McfGraph.PropertyValues node, String singleType, Set<String> multiTypes)
      throws IOException, InterruptedException {
    for (Map.Entry<String, Mcf.McfGraph.Values> pv : node.getPvsMap().entrySet()) {
      String prop = pv.getKey();
      if (prop.isEmpty()) {
        addLog("Sanity_EmptyProperty", "Found an empty property :: node: '" + nodeId + "'", node);
        continue;
      }

      if (!Character.isLowerCase(prop.charAt(0))) {
        addLog(
            "Sanity_NotInitLowerPropName",
            "Found property name that does not start with a lower-case :: property: '"
                + prop
                + "', node: '"
                + nodeId
                + "'",
            node);
        continue;
      }

      Mcf.McfGraph.Values vals = pv.getValue();
      if (prop.equals(Vocabulary.DCID)) {
        if (vals.getTypedValuesCount() != 1) {
          addLog(
              "Sanity_MultipleDcidValues",
              "Found dcid with more than one value :: count: "
                  + vals.getTypedValuesCount()
                  + ", node: '"
                  + nodeId
                  + "'",
              node);
          continue;
        }
        var dcid = vals.getTypedValues(0);
        if (dcid.getType() == Mcf.ValueType.TABLE_ENTITY) {
          addLog(
              "Sanity_DcidTableEntity",
              "Value of dcid property must not be an 'E:' reference :: value: '"
                  + dcid.getValue()
                  + "', node: '"
                  + nodeId
                  + "'",
              node);
          continue;
        }
        if (dcid.getValue().length() > MAX_DCID_LENGTH) {
          addLog(
              "Sanity_VeryLongDcid",
              "Found a very long dcid value; must be less than "
                  + MAX_DCID_LENGTH
                  + " :: node: '"
                  + nodeId
                  + "'",
              node);
          continue;
        }
        // dcid value should typically be TEXT, but some MCFs mistakenly have refs too.
        if ((dcid.getType() == Mcf.ValueType.TEXT || dcid.getType() == Mcf.ValueType.RESOLVED_REF)
            && !checkDcid(dcid.getValue(), Vocabulary.DCID, nodeId, node)) {
          continue;
        }
      }

      if (existenceChecker != null) {
        submitPropExistenceCheck(prop, nodeId, node);
      }

      int tvCount = vals.getTypedValuesCount();
      boolean checkRefPropComputed = false;
      boolean isRefProp = false;
      boolean checkValExistenceComputed = false;
      boolean checkValExistence = false;
      for (int i = 0; i < tvCount; i++) {
        Mcf.McfGraph.TypedValue tv = vals.getTypedValues(i);
        Mcf.ValueType tvType = tv.getType();
        if (tvType != Mcf.ValueType.TEXT && !StringUtil.isAscii(tv.getValue())) {
          // Non-text values must be ascii.
          addLog(
              "Sanity_NonAsciiValueInNonText",
              "Found non-ascii characters in a value that is not text :: "
                  + "value: '"
                  + tv.getValue()
                  + "', type: '"
                  + tvType.name()
                  + "', property: '"
                  + prop
                  + "', node: '"
                  + nodeId
                  + "'",
              node);
        }
        if (tvType == Mcf.ValueType.TEXT || tvType == Mcf.ValueType.NUMBER) {
          if (!checkRefPropComputed) {
            isRefProp = Vocabulary.isReferenceProperty(prop);
            checkRefPropComputed = true;
          }
          if (isRefProp) {
            addLog(
                "Sanity_RefPropHasNonRefValue",
                "Found text/numeric value in a reference property :: value: '"
                    + tv.getValue()
                    + "', property: '"
                    + prop
                    + "', node: '"
                    + nodeId
                    + "'",
                node);
          }
        } else if (tvType == Mcf.ValueType.RESOLVED_REF) {
          String rawVal = tv.getValue();
          if (!checkDcid(rawVal, prop, nodeId, node)) {
            // Failed. checkDcid would have updated logCtx, pass through...
          } else if (existenceChecker != null && !rawVal.isEmpty()) {
            if (!checkValExistenceComputed) {
              checkValExistence = shouldCheckExistence(prop, singleType, multiTypes);
              checkValExistenceComputed = true;
            }
            if (checkValExistence) {
              submitValueExistenceCheck(prop, rawVal, nodeId, node);
            }
          }
        }
      }
    }
  }

  static boolean isValidDcid(String ref) {
    boolean[] table = ref.startsWith("bio/") ? VALID_BIO_DCID_CHAR : VALID_DCID_CHAR;
    return isValidDcidChars(ref, table);
  }

  private static boolean isValidDcidChars(String ref, boolean[] table) {
    int len = ref.length();
    if (len == 0) {
      return false;
    }
    for (int i = 0; i < len; i++) {
      char c = ref.charAt(i);
      if (c >= 128 || !table[c]) {
        return false;
      }
    }
    return true;
  }

  private static String getInvalidChars(String ref, boolean[] table) {
    StringBuilder result = new StringBuilder();
    for (int i = 0, len = ref.length(); i < len; i++) {
      char c = ref.charAt(i);
      if (c >= 128 || !table[c]) {
        result.append(c);
      }
    }
    return result.toString();
  }

  private boolean checkDcid(
      String ref, String prop, String nodeId, Mcf.McfGraph.PropertyValues node) {
    boolean[] table = ref.startsWith("bio/") ? VALID_BIO_DCID_CHAR : VALID_DCID_CHAR;
    if (!isValidDcidChars(ref, table)) {
      addLog(
          "Sanity_InvalidChars_" + prop,
          "Found invalid chars in dcid value :: value: '"
              + ref
              + "', invalid-chars: '"
              + getInvalidChars(ref, table)
              + "', property: '"
              + prop
              + "', node: '"
              + nodeId
              + "'",
          node);
      return false;
    }
    return true;
  }

  private void checkClassOrProp(String typeOf, String nodeId, Mcf.McfGraph.PropertyValues node) {
    List<String> unexpectedProps =
        typeOf.equals(Vocabulary.CLASS_TYPE) ? PROPS_ONLY_IN_PROP : PROPS_ONLY_IN_CLASS;
    for (String prop : unexpectedProps) {
      if (!McfUtil.getPropVal(node, prop).isEmpty()) {
        addLog(
            "Sanity_UnexpectedPropIn" + typeOf,
            "Unexpected property in "
                + typeOf
                + " node :: property: '"
                + prop
                + "', "
                + "node: '"
                + nodeId
                + "'",
            node);
      }
    }
    for (Map.Entry<String, Mcf.McfGraph.Values> pv : node.getPvsMap().entrySet()) {
      String prop = pv.getKey();
      for (Mcf.McfGraph.TypedValue tv : pv.getValue().getTypedValuesList()) {
        String val = tv.getValue();
        if (val.isEmpty()) {
          addLog(
              "Sanity_EmptySchemaValue",
              "Found empty property value :: property: '" + prop + "', node '" + nodeId + "'",
              node);
          continue;
        }
        // TODO: perhaps make an exception for description
        if (!StringUtil.isAscii(val)) {
          addLog(
              "Sanity_NonAsciiValueInSchema",
              "Schema node has property values with non-ascii characters :: "
                  + "value: '"
                  + val
                  + "', property: '"
                  + prop
                  + "', node: '"
                  + nodeId
                  + "'",
              node);
          continue;
        }
        if (typeOf.equals(Vocabulary.CLASS_TYPE) && CLASS_REFS_IN_CLASS.contains(prop)
            || (typeOf.equals(Vocabulary.PROPERTY_TYPE) && CLASS_REFS_IN_PROP.contains(prop))) {
          checkInitCasing(nodeId, node, prop, val, typeOf, true);
        }
        if (typeOf.equals(Vocabulary.PROPERTY_TYPE) && PROP_REFS_IN_PROP.contains(prop)) {
          checkInitCasing(nodeId, node, prop, val, typeOf, false);
        }
      }
    }
    // Assert that the DCID matches name/label.
    var dcid = McfUtil.getPropVal(node, Vocabulary.DCID);
    var name = McfUtil.getPropVal(node, Vocabulary.NAME);
    if (name.isEmpty()) name = McfUtil.getPropVal(node, Vocabulary.LABEL);
    if (!dcid.isEmpty() && !name.isEmpty() && !dcid.equals(name)) {
      addLog(
          "Sanity_DcidNameMismatchInSchema",
          "Schema node with dcid/name mismatch :: name: '"
              + name
              + "', dcid: '"
              + dcid
              + "',"
              + " node: '"
              + nodeId
              + "'",
          node);
    }

    if (typeOf.equals(Vocabulary.CLASS_TYPE) && !dcid.equals(Vocabulary.THING_TYPE)) {
      checkRequiredValueProp(nodeId, node, Vocabulary.CLASS_TYPE, Vocabulary.SUB_CLASS_OF);
    }
  }

  private String checkRequiredSingleValueProp(
      String nodeId, Mcf.McfGraph.PropertyValues node, String typeOf, String prop) {
    return checkRequiredSingleValueProp(Debug.Log.Level.LEVEL_ERROR, nodeId, node, typeOf, prop);
  }

  private String checkRequiredSingleValueProp(
      Debug.Log.Level level,
      String nodeId,
      Mcf.McfGraph.PropertyValues node,
      String typeOf,
      String prop) {
    return checkRequiredSingleValueProp(
        level, nodeId, node, typeOf, prop, node.getPvsOrDefault(prop, null));
  }

  private String checkRequiredSingleValueProp(
      Debug.Log.Level level,
      String nodeId,
      Mcf.McfGraph.PropertyValues node,
      String typeOf,
      String prop,
      Mcf.McfGraph.Values vals) {
    if (vals == null || vals.getTypedValuesCount() == 0) {
      addLog(
          level,
          "Sanity_MissingOrEmpty_" + prop,
          "Found a missing or empty property value :: property: '"
              + prop
              + "', node: '"
              + nodeId
              + "', type: '"
              + typeOf
              + "'",
          node);
      return "";
    }
    if (vals.getTypedValuesCount() != 1) {
      TypedValue first = vals.getTypedValues(0);
      String optColumn = first.hasColumn() ? ", column: '" + first.getColumn() + "'" : "";
      addLog(
          level,
          "Sanity_MultipleVals_" + prop,
          "Found multiple values for single-value property :: property: '"
              + prop
              + "'"
              + optColumn
              + ", node: '"
              + nodeId
              + "'",
          node);
      return "";
    }
    return McfUtil.stripNamespace(vals.getTypedValues(0).getValue());
  }

  private List<String> checkRequiredValueProp(
      String nodeId, Mcf.McfGraph.PropertyValues node, String typeOf, String prop) {
    List<String> vals = McfUtil.getPropVals(node, prop);
    if (vals.isEmpty()) {
      addLog(
          "Sanity_MissingOrEmpty_" + prop,
          "Found a missing or empty property value :: property: '"
              + prop
              + "', node: '"
              + nodeId
              + "', type: '"
              + typeOf
              + "'",
          node);
    }
    return vals;
  }

  private void checkInitCasing(
      String nodeId,
      Mcf.McfGraph.PropertyValues node,
      String prop,
      String value,
      String typeOf,
      boolean expectInitUpper) {
    if (value.isEmpty()) return;
    String optType = !typeOf.isEmpty() ? "In" + typeOf : "";
    if (expectInitUpper && !Character.isUpperCase(value.charAt(0))) {
      addLog(
          "Sanity_NotInitUpper_" + prop + optType,
          "Found a class reference that does not start with an upper-case :: reference: '"
              + value
              + "', property: '"
              + prop
              + "', node: '"
              + nodeId
              + "'",
          node);
    } else if (!expectInitUpper && !Character.isLowerCase(value.charAt(0))) {
      addLog(
          "Sanity_NotInitLower_" + prop + optType,
          "Found a property reference that does not start with a lower-case :: reference: '"
              + value
              + "', property: '"
              + prop
              + "', node: '"
              + nodeId
              + "'",
          node);
    }
  }

  private void checkTypes(String nodeId, Mcf.McfGraph.PropertyValues node, Set<String> types) {
    for (String typeOf : types) {
      if (typeOf.equals(Vocabulary.THING_TYPE)) {
        addLog("Sanity_TypeThing", "Found a node with type Thing :: node: '" + nodeId + "'", node);
        break;
      }
    }
  }

  private void addLog(String counter, String message, Mcf.McfGraph.PropertyValues node) {
    addLog(Debug.Log.Level.LEVEL_ERROR, counter, message, node);
  }

  private void addLog(
      Debug.Log.Level level, String counter, String message, Mcf.McfGraph.PropertyValues node) {
    nodeFailure = true;
    logCtx.addEntry(level, counter, message, node.getLocationsList());
  }
}
