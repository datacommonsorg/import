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

package org.datacommons.util;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.apache.commons.csv.CSVRecord;
import org.datacommons.proto.Debug;
import org.datacommons.proto.LogLocation;
import org.datacommons.proto.Mcf;

/**
 * Immutable, pre-compiled representation of a Template MCF file that can be compiled once per run
 * and bound to each CSV file's header for lock-free parallel row conversion.
 *
 * <p>Preserves exact entity and property iteration order produced by {@link
 * McfParser#parseTemplateMcfFile} (Java {@link HashMap} order from {@link McfUtil#mergeGraphs}),
 * pre-builds immutable constant {@link Mcf.McfGraph.Values}, and resolves {@code C:Table->Col}
 * references to integer column indices once per CSV file.
 */
public final class CompiledTmcf {
  private static final Mcf.McfGraph EMPTY_INSTANCE_GRAPH =
      Mcf.McfGraph.newBuilder().setType(Mcf.McfType.INSTANCE_MCF).build();

  private final Mcf.McfGraph tmcfGraph;
  private final String tmcfFileName;
  private final EntityTemplate[] entities;
  private final boolean anyEntityHasDcidProp;

  private CompiledTmcf(
      Mcf.McfGraph tmcfGraph,
      String tmcfFileName,
      EntityTemplate[] entities,
      boolean anyEntityHasDcidProp) {
    this.tmcfGraph = tmcfGraph;
    this.tmcfFileName = tmcfFileName;
    this.entities = entities;
    this.anyEntityHasDcidProp = anyEntityHasDcidProp;
  }

  /** Returns the number of template entities generated per CSV row. */
  public int getEntityCount() {
    return entities.length;
  }

  /** Parses and compiles a TMCF file once. Thread-safe and reusable across all CSV files. */
  public static CompiledTmcf compile(String tmcfFile, LogWrapper logCtx) throws IOException {
    Mcf.McfGraph tmcf = McfParser.parseTemplateMcfFile(tmcfFile, logCtx);
    String tmcfFileName = Path.of(tmcfFile).getFileName().toString();
    return fromGraph(tmcf, tmcfFileName);
  }

  static CompiledTmcf fromGraph(Mcf.McfGraph tmcf, String tmcfFileName) {
    Map<String, Mcf.McfGraph.PropertyValues> nodesMap = tmcf.getNodesMap();
    int numEntities = nodesMap.size();
    String[] entityKeys = new String[numEntities];
    HashMap<String, Integer> entityIndexByKey = new HashMap<>(numEntities * 2 + 1);
    int idx = 0;
    for (String key : nodesMap.keySet()) {
      entityKeys[idx] = key;
      entityIndexByKey.put(key, idx);
      idx++;
    }

    EntityTemplate[] entities = new EntityTemplate[numEntities];
    boolean anyDcid = false;
    LogWrapper silentLog = new LogWrapper(null);

    for (int i = 0; i < numEntities; i++) {
      String entityKey = entityKeys[i];
      Mcf.McfGraph.PropertyValues entityPvs = nodesMap.get(entityKey);
      Map<String, Mcf.McfGraph.Values> pvsMap = entityPvs.getPvsMap();
      int rawPvCount = pvsMap.size();
      boolean hasDcid = pvsMap.containsKey(Vocabulary.DCID);
      if (hasDcid) {
        anyDcid = true;
      }

      String nodeIdPrefix = parseEntityNodeIdPrefix(entityKey, silentLog);

      // Count non-functionalDeps properties to size the array accurately.
      int propCount = 0;
      for (String propName : pvsMap.keySet()) {
        if (!propName.equals(Vocabulary.FUNCTIONAL_DEPS)) {
          propCount++;
        }
      }

      PropertyTemplate[] props = new PropertyTemplate[propCount];
      PropertyTemplate dcidProp = null;
      int pIdx = 0;
      for (Map.Entry<String, Mcf.McfGraph.Values> pv : pvsMap.entrySet()) {
        String propName = pv.getKey();
        if (propName.equals(Vocabulary.FUNCTIONAL_DEPS)) {
          continue;
        }
        PropertyTemplate pt = compileProperty(propName, pv.getValue(), entityIndexByKey, silentLog);
        props[pIdx++] = pt;
        if (propName.equals(Vocabulary.DCID)) {
          dcidProp = pt;
        }
      }

      entities[i] =
          new EntityTemplate(entityKey, nodeIdPrefix, rawPvCount, hasDcid, dcidProp, props);
    }

    return new CompiledTmcf(tmcf, tmcfFileName, entities, anyDcid);
  }

  private static String parseEntityNodeIdPrefix(String entityKey, LogWrapper silentLog) {
    LogCb silentCb = new LogCb(silentLog, Debug.Log.Level.LEVEL_ERROR, "", 0);
    McfParser.SchemaTerm term = McfParser.parseSchemaTerm(entityKey, silentCb);
    if (term != null && term.type == McfParser.SchemaTerm.Type.ENTITY) {
      return term.table + "/" + term.value + "/";
    }
    return null;
  }

  private static PropertyTemplate compileProperty(
      String propName,
      Mcf.McfGraph.Values values,
      HashMap<String, Integer> entityIndexByKey,
      LogWrapper silentLog) {
    List<Mcf.McfGraph.TypedValue> tvList = values.getTypedValuesList();
    boolean allConstants = true;
    for (int i = 0; i < tvList.size(); i++) {
      Mcf.ValueType type = tvList.get(i).getType();
      if (type == Mcf.ValueType.TABLE_COLUMN || type == Mcf.ValueType.TABLE_ENTITY) {
        allConstants = false;
        break;
      }
    }
    if (allConstants) {
      return new PropertyTemplate(propName, values, null);
    }

    ValueSpec[] specs = new ValueSpec[tvList.size()];
    LogCb silentCb = new LogCb(silentLog, Debug.Log.Level.LEVEL_ERROR, "", 0);
    for (int i = 0; i < tvList.size(); i++) {
      Mcf.McfGraph.TypedValue tv = tvList.get(i);
      if (tv.getType() == Mcf.ValueType.TABLE_COLUMN) {
        McfParser.SchemaTerm term = McfParser.parseSchemaTerm(tv.getValue(), silentCb);
        if (term != null && term.type == McfParser.SchemaTerm.Type.COLUMN) {
          specs[i] = ValueSpec.column(tv.getValue(), term.value, true);
        } else {
          specs[i] = ValueSpec.column(tv.getValue(), null, false);
        }
      } else if (tv.getType() == Mcf.ValueType.TABLE_ENTITY) {
        String targetKey = tv.getValue();
        int targetIdx = entityIndexByKey.getOrDefault(targetKey, -1);
        String targetPrefix = parseEntityNodeIdPrefix(targetKey, silentLog);
        specs[i] = ValueSpec.entity(targetKey, targetIdx, targetPrefix);
      } else {
        specs[i] = ValueSpec.constant(tv);
      }
    }
    return new PropertyTemplate(propName, null, specs);
  }

  public Mcf.McfGraph getTmcfGraph() {
    return tmcfGraph;
  }

  public String getTmcfFileName() {
    return tmcfFileName;
  }

  /**
   * Validates the TMCF against a CSV's header and binds all column references to integer indices.
   * Logs {@code CSV_HeaderFailure} or {@code CSV_TmcfCheckFailure} and returns {@code null} on
   * fatal error, matching {@link TmcfCsvParser#init}.
   */
  public BoundTmcf bindToHeader(
      Map<String, Integer> headerMap, String csvFilePath, char delimiter, LogWrapper logCtx)
      throws IOException, InterruptedException {
    String csvFileName = Path.of(csvFilePath).getFileName().toString();
    if (headerMap == null) {
      logCtx.addEntry(
          Debug.Log.Level.LEVEL_FATAL,
          "CSV_HeaderFailure",
          "Unable to parse header from CSV file :: file: '" + csvFilePath + "'",
          csvFileName,
          0);
      return null;
    }

    boolean success = McfChecker.checkTemplate(tmcfGraph, headerMap.keySet(), null, logCtx);
    if (!success) {
      logCtx.addEntry(
          Debug.Log.Level.LEVEL_FATAL,
          "CSV_TmcfCheckFailure",
          "Found fatal sanity error in TMCF; check Sanity_ counter messages :: TMCF-file: "
              + tmcfFileName,
          tmcfFileName,
          0);
      return null;
    }

    HashMap<String, Integer> cleanedColumnMap = new HashMap<>(headerMap.size() * 2 + 1);
    for (Map.Entry<String, Integer> e : headerMap.entrySet()) {
      cleanedColumnMap.put(e.getKey().strip(), e.getValue());
    }

    BoundEntity[] boundEntities = new BoundEntity[entities.length];
    for (int i = 0; i < entities.length; i++) {
      EntityTemplate et = entities[i];
      BoundProperty[] boundProps = new BoundProperty[et.props.length];
      BoundProperty boundDcid = null;
      for (int p = 0; p < et.props.length; p++) {
        BoundProperty bp = bindProperty(et.props[p], cleanedColumnMap);
        boundProps[p] = bp;
        if (et.props[p] == et.dcidProp) {
          boundDcid = bp;
        }
      }
      boundEntities[i] =
          new BoundEntity(
              et.entityKey, et.nodeIdPrefix, et.rawPvCount, et.hasDcidProp, boundDcid, boundProps);
    }

    return new BoundTmcf(
        boundEntities, anyEntityHasDcidProp, headerMap.size(), csvFileName, delimiter);
  }

  private static BoundProperty bindProperty(
      PropertyTemplate pt, HashMap<String, Integer> cleanedColumnMap) {
    if (pt.constantValues != null) {
      return new BoundProperty(pt.name, pt.emptyTokenCounter, pt.constantValues, null, null);
    }
    BoundValueSpec[] boundSpecs = new BoundValueSpec[pt.specs.length];
    for (int i = 0; i < pt.specs.length; i++) {
      ValueSpec spec = pt.specs[i];
      if (spec.kind == ValueSpec.Kind.COLUMN) {
        int colIdx = spec.validColumn ? cleanedColumnMap.getOrDefault(spec.columnName, -1) : -1;
        boundSpecs[i] =
            BoundValueSpec.column(spec.rawValue, spec.columnName, spec.validColumn, colIdx);
      } else if (spec.kind == ValueSpec.Kind.ENTITY) {
        boundSpecs[i] =
            BoundValueSpec.entity(spec.rawValue, spec.targetEntityIndex, spec.targetNodeIdPrefix);
      } else {
        boundSpecs[i] = BoundValueSpec.constant(spec.constantValue);
      }
    }
    BoundValueSpec singleColumnSpec =
        boundSpecs.length == 1
                && boundSpecs[0].kind == ValueSpec.Kind.COLUMN
                && boundSpecs[0].validColumn
                && boundSpecs[0].columnIndex >= 0
            ? boundSpecs[0]
            : null;
    return new BoundProperty(pt.name, pt.emptyTokenCounter, null, boundSpecs, singleColumnSpec);
  }

  /** Thread-safe, CSV-bound execution plan for converting CSV records to {@link Mcf.McfGraph}. */
  public static final class BoundTmcf {
    private final BoundEntity[] entities;
    private final boolean anyEntityHasDcidProp;
    private final int expectedColumnCount;
    private final String csvFileName;
    private final char delimiter;

    private BoundTmcf(
        BoundEntity[] entities,
        boolean anyEntityHasDcidProp,
        int expectedColumnCount,
        String csvFileName,
        char delimiter) {
      this.entities = entities;
      this.anyEntityHasDcidProp = anyEntityHasDcidProp;
      this.expectedColumnCount = expectedColumnCount;
      this.csvFileName = csvFileName;
      this.delimiter = delimiter;
    }

    public String getCsvFileName() {
      return csvFileName;
    }

    public char getDelimiter() {
      return delimiter;
    }

    public int getExpectedColumnCount() {
      return expectedColumnCount;
    }

    /**
     * Converts a single CSV record to an {@link Mcf.McfGraph}, matching {@link
     * TmcfCsvParser#parseNextRow()} semantics exactly.
     *
     * @param dataRow parsed CSV record
     * @param prevLineNumber line counter BEFORE incrementing for this record (1 for the first data
     *     record after header; matches {@link TmcfCsvParser} where {@code TEST_mode} row IDs use
     *     {@code prevLineNumber} and node locations/logs use {@code prevLineNumber + 1}).
     * @param logCtx worker-local {@link ChunkLog} or shared {@link LogWrapper}
     */
    public Mcf.McfGraph parseRecord(CSVRecord dataRow, long prevLineNumber, LogWrapper logCtx)
        throws IOException, InterruptedException {
      String rowId = TmcfCsvParser.TEST_mode ? String.valueOf(prevLineNumber) : newUUID();
      long lineNumber = prevLineNumber + 1L;
      return parseRow(dataRow, lineNumber, rowId, logCtx);
    }

    private Mcf.McfGraph parseRow(
        CSVRecord dataRow, long lineNumber, String rowId, LogWrapper logCtx)
        throws IOException, InterruptedException {
      if (dataRow.size() != expectedColumnCount) {
        logCtx.addEntry(
            Debug.Log.Level.LEVEL_ERROR,
            "CSV_InconsistentRows",
            "Found CSV row with different number of columns",
            csvFileName,
            lineNumber);
        return EMPTY_INSTANCE_GRAPH;
      }

      Mcf.McfGraph.TypedValue[] entityDcids = null;
      boolean[] entityHasDcidEntry = null;
      if (anyEntityHasDcidProp) {
        entityDcids = new Mcf.McfGraph.TypedValue[entities.length];
        entityHasDcidEntry = new boolean[entities.length];
        for (int i = 0; i < entities.length; i++) {
          BoundEntity entity = entities[i];
          if (!entity.hasDcidProp || entity.dcidProp == null) continue;

          // Register that this entity has a mapped dcid, even if evaluation below fails/is empty.
          entityHasDcidEntry[i] = true;
          Mcf.McfGraph.Values dcidValues =
              parseValues(
                  entity.entityKey,
                  entity.dcidProp,
                  dataRow,
                  lineNumber,
                  rowId,
                  entityDcids,
                  entityHasDcidEntry,
                  logCtx);
          if (dcidValues.getTypedValuesCount() == 0) {
            continue;
          }
          Mcf.McfGraph.TypedValue tv = dcidValues.getTypedValues(0);
          if (tv.getType() == Mcf.ValueType.TEXT || tv.getType() == Mcf.ValueType.RESOLVED_REF) {
            entityDcids[i] = tv;
          } else {
            logCtx.addEntry(
                Debug.Log.Level.LEVEL_WARNING,
                "CSV_MalformedDCIDFailures",
                "Malformed CSV value for dcid property; must be a text or reference :: value: '"
                    + tv.getValue()
                    + "', node: '"
                    + entity.entityKey
                    + "'",
                csvFileName,
                lineNumber);
            logCtx.incrementInfoCounterBy("CSV_MalformedDCIDPVFailures", entity.rawPvCount);
          }
        }
      }

      Mcf.McfGraph.Builder instanceMcf = Mcf.McfGraph.newBuilder();
      instanceMcf.setType(Mcf.McfType.INSTANCE_MCF);
      LogLocation.Location rowLocation =
          LogLocation.Location.newBuilder().setFile(csvFileName).setLineNumber(lineNumber).build();

      for (int i = 0; i < entities.length; i++) {
        BoundEntity entity = entities[i];
        String currentNodeId;
        if (entityHasDcidEntry != null && entityHasDcidEntry[i]) {
          Mcf.McfGraph.TypedValue dcidTv = entityDcids[i];
          if (dcidTv == null || dcidTv.getValue().isEmpty()) {
            // Case of malformed/empty DCID. Skip this node (counters were updated above).
            continue;
          }
          currentNodeId = Vocabulary.DCID_PREFIX + dcidTv.getValue();
        } else if (entity.nodeIdPrefix != null) {
          currentNodeId = entity.nodeIdPrefix + rowId;
        } else {
          LogCb logCb =
              new LogCb(logCtx, Debug.Log.Level.LEVEL_ERROR, csvFileName, lineNumber)
                  .setDetail(LogCb.VALUE_KEY, entity.entityKey);
          currentNodeId = fallbackEntityNodeName(entity.entityKey, rowId, logCb);
          if (currentNodeId == null) continue;
        }

        Mcf.McfGraph.PropertyValues.Builder nodeBuilder = Mcf.McfGraph.PropertyValues.newBuilder();
        BoundProperty[] props = entity.props;
        for (int p = 0; p < props.length; p++) {
          BoundProperty prop = props[p];
          if (prop.constantValues != null) {
            nodeBuilder.putPvs(prop.name, prop.constantValues);
            continue;
          }

          Mcf.McfGraph.Values values =
              prop.singleColumnSpec != null
                  ? parseSingleColumnProperty(
                      entity.entityKey, prop, prop.singleColumnSpec, dataRow, lineNumber, logCtx)
                  : parseValues(
                      entity.entityKey,
                      prop,
                      dataRow,
                      lineNumber,
                      rowId,
                      entityDcids,
                      entityHasDcidEntry,
                      logCtx);
          if (values != null && values.getTypedValuesCount() > 0) {
            nodeBuilder.putPvs(prop.name, values);
          }
        }
        nodeBuilder.setTemplateNode(entity.entityKey);
        nodeBuilder.addLocations(rowLocation);

        Mcf.McfGraph.PropertyValues newNode = nodeBuilder.build();
        boolean success =
            McfChecker.checkNode(Mcf.McfType.INSTANCE_MCF, currentNodeId, newNode, logCtx);
        if (success) {
          instanceMcf.putNodes(currentNodeId, newNode);
        }
      }

      return instanceMcf.build();
    }

    private Mcf.McfGraph.Values parseSingleColumnProperty(
        String templateEntity,
        BoundProperty prop,
        BoundValueSpec spec,
        CSVRecord dataRow,
        long lineNumber,
        LogWrapper logCtx) {
      int colIdx = spec.columnIndex;
      if (colIdx >= dataRow.size()) {
        logCtx.addEntry(
            Debug.Log.Level.LEVEL_WARNING,
            "CSV_UnexpectedRow",
            "Found row with fewer columns than expected :: row: '" + dataRow.toString() + "'",
            csvFileName,
            lineNumber);
        return null;
      }

      String origValue = dataRow.get(colIdx);
      int scanState = classifySimpleCell(origValue);
      if (scanState == CELL_SIMPLE_NON_EMPTY) {
        String trimmed = origValue.trim();
        LogCb errCb =
            trimmed.charAt(0) == '['
                ? new LogCb(logCtx, Debug.Log.Level.LEVEL_ERROR, csvFileName, lineNumber)
                    .setDetail(LogCb.PROP_KEY, prop.name)
                    .setDetail(LogCb.NODE_KEY, templateEntity)
                    .setDetail(LogCb.VALUE_KEY, trimmed)
                : null;
        Mcf.McfGraph.TypedValue.Builder tv =
            McfParser.parseTypedValue(Mcf.McfType.INSTANCE_MCF, false, prop.name, trimmed, errCb);
        if (tv == null) {
          return null;
        }
        tv.setColumn(spec.columnName);
        return Mcf.McfGraph.Values.newBuilder().addTypedValues(tv).build();
      }
      if (scanState == CELL_SIMPLE_EMPTY
          && logCtx.isCounterSaturated(Debug.Log.Level.LEVEL_WARNING, prop.emptyTokenCounter)) {
        logCtx.incrementWarningCounterBy(prop.emptyTokenCounter, 1L);
        return null;
      }

      // Slow path: empty cell needing exemplar log, or cell containing delimiter/quotes/escapes/\n.
      Mcf.McfGraph.Values.Builder instanceValues = Mcf.McfGraph.Values.newBuilder();
      LogCb errCb =
          new LogCb(logCtx, Debug.Log.Level.LEVEL_ERROR, csvFileName, lineNumber)
              .setDetail(LogCb.PROP_KEY, prop.name)
              .setDetail(LogCb.NODE_KEY, templateEntity);
      LogCb warnCb =
          new LogCb(logCtx, Debug.Log.Level.LEVEL_WARNING, csvFileName, lineNumber)
              .setDetail(LogCb.PROP_KEY, prop.name)
              .setDetail(LogCb.NODE_KEY, templateEntity);
      parseColumnCellSlow(origValue, prop.name, spec.columnName, errCb, warnCb, instanceValues);
      return instanceValues.getTypedValuesCount() > 0 ? instanceValues.build() : null;
    }

    private static final int CELL_COMPLEX = 0;
    private static final int CELL_SIMPLE_NON_EMPTY = 1;
    private static final int CELL_SIMPLE_EMPTY = 2;

    private int classifySimpleCell(String origValue) {
      int len = origValue.length();
      if (len == 0) {
        return CELL_SIMPLE_EMPTY;
      }
      boolean hasNonWhitespace = false;
      for (int i = 0; i < len; i++) {
        char c = origValue.charAt(i);
        if (c == delimiter || c == '"' || c == '\\' || c == '\n') {
          return CELL_COMPLEX;
        }
        if (c > ' ') {
          hasNonWhitespace = true;
        }
      }
      return hasNonWhitespace ? CELL_SIMPLE_NON_EMPTY : CELL_SIMPLE_EMPTY;
    }

    private void parseColumnCellSlow(
        String origValue,
        String propName,
        String columnName,
        LogCb errCb,
        LogCb warnCb,
        Mcf.McfGraph.Values.Builder instanceValues) {
      StringUtil.SplitAndStripArg ssArg = new StringUtil.SplitAndStripArg();
      ssArg.delimiter = delimiter;
      ssArg.includeEmpty = false;
      ssArg.stripEnclosingQuotes = false;
      ssArg.stripEscapesBeforeQuotes = true;
      warnCb.setDetail(LogCb.VALUE_KEY, origValue);
      warnCb.setDetail(LogCb.COLUMN_KEY, columnName);
      warnCb.setCounterSuffix(propName);
      List<String> values = StringUtil.splitAndStripWithQuoteEscape(origValue, ssArg, warnCb);
      for (int i = 0; i < values.size(); i++) {
        String value = values.get(i);
        errCb.setDetail(LogCb.VALUE_KEY, value);
        Mcf.McfGraph.TypedValue.Builder newTypedValue =
            McfParser.parseTypedValue(Mcf.McfType.INSTANCE_MCF, false, propName, value, errCb);
        if (newTypedValue != null) {
          newTypedValue.setColumn(columnName);
          instanceValues.addTypedValues(newTypedValue.build());
        }
      }
    }

    private Mcf.McfGraph.Values parseValues(
        String templateEntity,
        BoundProperty prop,
        CSVRecord dataRow,
        long lineNumber,
        String rowId,
        Mcf.McfGraph.TypedValue[] entityDcids,
        boolean[] entityHasDcidEntry,
        LogWrapper logCtx) {
      if (prop.constantValues != null) {
        return prop.constantValues;
      }
      Mcf.McfGraph.Values.Builder instanceValues = Mcf.McfGraph.Values.newBuilder();
      LogCb errCb = null;
      LogCb warnCb = null;

      BoundValueSpec[] specs = prop.specs;
      for (int i = 0; i < specs.length; i++) {
        BoundValueSpec spec = specs[i];
        if (spec.kind == ValueSpec.Kind.ENTITY) {
          if (prop.name.equals(Vocabulary.DCID)) {
            logCtx.addEntry(
                Debug.Log.Level.LEVEL_ERROR,
                "TMCF_TmcfEntityAsDcid",
                "Value of dcid property is an 'E:' entity; must be a 'C:' column or "
                    + "a constant :: value: '"
                    + templateEntity
                    + "'",
                csvFileName,
                lineNumber);
            continue;
          }
          int targetIdx = spec.targetEntityIndex;
          if (targetIdx >= 0 && entityHasDcidEntry != null && entityHasDcidEntry[targetIdx]) {
            Mcf.McfGraph.TypedValue dcidTypedVal = entityDcids[targetIdx];
            if (dcidTypedVal == null || dcidTypedVal.getValue().isEmpty()) {
              logCtx.addEntry(
                  Debug.Log.Level.LEVEL_WARNING,
                  "CSV_EmptyDcidReferences",
                  "In dcid:{entity} reference, found {entity} to be empty :: property: '"
                      + prop.name
                      + "', node: '"
                      + templateEntity
                      + "'",
                  csvFileName,
                  lineNumber);
              continue;
            }
            Mcf.McfGraph.TypedValue.Builder newTypedValue = Mcf.McfGraph.TypedValue.newBuilder();
            newTypedValue.setType(Mcf.ValueType.RESOLVED_REF);
            newTypedValue.setValue(dcidTypedVal.getValue());
            if (dcidTypedVal.hasColumn()) {
              newTypedValue.setColumn(dcidTypedVal.getColumn());
            }
            instanceValues.addTypedValues(newTypedValue.build());
          } else {
            String referenceNode;
            if (spec.targetNodeIdPrefix != null) {
              referenceNode = spec.targetNodeIdPrefix + rowId;
            } else {
              if (errCb == null) {
                errCb =
                    new LogCb(logCtx, Debug.Log.Level.LEVEL_ERROR, csvFileName, lineNumber)
                        .setDetail(LogCb.PROP_KEY, prop.name)
                        .setDetail(LogCb.NODE_KEY, templateEntity);
              }
              errCb.setDetail(LogCb.VALUE_KEY, spec.rawValue);
              referenceNode = fallbackEntityNodeName(spec.rawValue, rowId, errCb);
            }
            Mcf.McfGraph.TypedValue.Builder newTypedValue = Mcf.McfGraph.TypedValue.newBuilder();
            newTypedValue.setType(Mcf.ValueType.UNRESOLVED_REF);
            newTypedValue.setValue(Vocabulary.INTERNAL_REF_PREFIX + referenceNode);
            instanceValues.addTypedValues(newTypedValue.build());
          }
        } else if (spec.kind == ValueSpec.Kind.COLUMN) {
          if (!spec.validColumn) {
            if (errCb == null) {
              errCb =
                  new LogCb(logCtx, Debug.Log.Level.LEVEL_ERROR, csvFileName, lineNumber)
                      .setDetail(LogCb.PROP_KEY, prop.name)
                      .setDetail(LogCb.NODE_KEY, templateEntity);
            }
            errCb.setDetail(LogCb.VALUE_KEY, spec.rawValue);
            McfParser.SchemaTerm term = McfParser.parseSchemaTerm(spec.rawValue, errCb);
            if (term != null && term.type != McfParser.SchemaTerm.Type.COLUMN) {
              logCtx.addEntry(
                  Debug.Log.Level.LEVEL_ERROR,
                  "TMCF_UnexpectedNonColumn",
                  "Expected value to be a TMCF column that starts with 'C:' :: value: '"
                      + spec.rawValue
                      + "', property: '"
                      + prop.name
                      + "', node: '"
                      + templateEntity
                      + "'",
                  csvFileName,
                  lineNumber);
            }
            continue;
          }
          if (spec.columnIndex < 0) {
            logCtx.addEntry(
                Debug.Log.Level.LEVEL_ERROR,
                "CSV_TmcfMissingColumn",
                "Column referred to in TMCF is missing from CSV header :: column: '"
                    + spec.columnName
                    + "'",
                csvFileName,
                lineNumber);
            continue;
          }
          if (spec.columnIndex >= dataRow.size()) {
            logCtx.addEntry(
                Debug.Log.Level.LEVEL_WARNING,
                "CSV_UnexpectedRow",
                "Found row with fewer columns than expected :: row: '" + dataRow.toString() + "'",
                csvFileName,
                lineNumber);
            continue;
          }

          String origValue = dataRow.get(spec.columnIndex);
          int scanState = classifySimpleCell(origValue);
          if (scanState == CELL_SIMPLE_NON_EMPTY) {
            String trimmed = origValue.trim();
            LogCb cellErrCb = null;
            if (trimmed.charAt(0) == '[') {
              if (errCb == null) {
                errCb =
                    new LogCb(logCtx, Debug.Log.Level.LEVEL_ERROR, csvFileName, lineNumber)
                        .setDetail(LogCb.PROP_KEY, prop.name)
                        .setDetail(LogCb.NODE_KEY, templateEntity);
              }
              errCb.setDetail(LogCb.VALUE_KEY, trimmed);
              cellErrCb = errCb;
            }
            Mcf.McfGraph.TypedValue.Builder tv =
                McfParser.parseTypedValue(
                    Mcf.McfType.INSTANCE_MCF, false, prop.name, trimmed, cellErrCb);
            if (tv != null) {
              tv.setColumn(spec.columnName);
              instanceValues.addTypedValues(tv.build());
            }
          } else if (scanState == CELL_SIMPLE_EMPTY
              && logCtx.isCounterSaturated(Debug.Log.Level.LEVEL_WARNING, prop.emptyTokenCounter)) {
            logCtx.incrementWarningCounterBy(prop.emptyTokenCounter, 1L);
          } else {
            if (errCb == null) {
              errCb =
                  new LogCb(logCtx, Debug.Log.Level.LEVEL_ERROR, csvFileName, lineNumber)
                      .setDetail(LogCb.PROP_KEY, prop.name)
                      .setDetail(LogCb.NODE_KEY, templateEntity);
            }
            if (warnCb == null) {
              warnCb =
                  new LogCb(logCtx, Debug.Log.Level.LEVEL_WARNING, csvFileName, lineNumber)
                      .setDetail(LogCb.PROP_KEY, prop.name)
                      .setDetail(LogCb.NODE_KEY, templateEntity);
            }
            parseColumnCellSlow(
                origValue, prop.name, spec.columnName, errCb, warnCb, instanceValues);
          }
        } else {
          instanceValues.addTypedValues(spec.constantValue);
        }
      }
      return instanceValues.build();
    }

    private static String fallbackEntityNodeName(String entityId, String rowId, LogCb logCb) {
      McfParser.SchemaTerm term = McfParser.parseSchemaTerm(entityId, logCb);
      if (term == null) return null;
      if (term.type != McfParser.SchemaTerm.Type.ENTITY) {
        logCb.logError(
            "CSV_UnexpectedNonEntity", "Expected value to be a TMCF entity that starts with 'E:'");
        return null;
      }
      return term.table + "/" + term.value + "/" + rowId;
    }

    private static String newUUID() {
      return new UUID(
              ThreadLocalRandom.current().nextLong(), ThreadLocalRandom.current().nextLong())
          .toString();
    }
  }

  private static final class EntityTemplate {
    final String entityKey;
    final String nodeIdPrefix;
    final int rawPvCount;
    final boolean hasDcidProp;
    final PropertyTemplate dcidProp;
    final PropertyTemplate[] props;

    EntityTemplate(
        String entityKey,
        String nodeIdPrefix,
        int rawPvCount,
        boolean hasDcidProp,
        PropertyTemplate dcidProp,
        PropertyTemplate[] props) {
      this.entityKey = entityKey;
      this.nodeIdPrefix = nodeIdPrefix;
      this.rawPvCount = rawPvCount;
      this.hasDcidProp = hasDcidProp;
      this.dcidProp = dcidProp;
      this.props = props;
    }
  }

  private static final class PropertyTemplate {
    final String name;
    final String emptyTokenCounter;
    final Mcf.McfGraph.Values constantValues;
    final ValueSpec[] specs;

    PropertyTemplate(String name, Mcf.McfGraph.Values constantValues, ValueSpec[] specs) {
      this.name = name;
      this.emptyTokenCounter = "StrSplit_EmptyToken_" + name;
      this.constantValues = constantValues;
      this.specs = specs;
    }
  }

  private static final class ValueSpec {
    enum Kind {
      CONSTANT,
      COLUMN,
      ENTITY
    }

    final Kind kind;
    final Mcf.McfGraph.TypedValue constantValue;
    final String rawValue;
    final String columnName;
    final boolean validColumn;
    final int targetEntityIndex;
    final String targetNodeIdPrefix;

    private ValueSpec(
        Kind kind,
        Mcf.McfGraph.TypedValue constantValue,
        String rawValue,
        String columnName,
        boolean validColumn,
        int targetEntityIndex,
        String targetNodeIdPrefix) {
      this.kind = kind;
      this.constantValue = constantValue;
      this.rawValue = rawValue;
      this.columnName = columnName;
      this.validColumn = validColumn;
      this.targetEntityIndex = targetEntityIndex;
      this.targetNodeIdPrefix = targetNodeIdPrefix;
    }

    static ValueSpec constant(Mcf.McfGraph.TypedValue tv) {
      return new ValueSpec(Kind.CONSTANT, tv, null, null, false, -1, null);
    }

    static ValueSpec column(String rawValue, String columnName, boolean validColumn) {
      return new ValueSpec(Kind.COLUMN, null, rawValue, columnName, validColumn, -1, null);
    }

    static ValueSpec entity(String rawValue, int targetEntityIndex, String targetNodeIdPrefix) {
      return new ValueSpec(
          Kind.ENTITY, null, rawValue, null, false, targetEntityIndex, targetNodeIdPrefix);
    }
  }

  private static final class BoundEntity {
    final String entityKey;
    final String nodeIdPrefix;
    final int rawPvCount;
    final boolean hasDcidProp;
    final BoundProperty dcidProp;
    final BoundProperty[] props;

    BoundEntity(
        String entityKey,
        String nodeIdPrefix,
        int rawPvCount,
        boolean hasDcidProp,
        BoundProperty dcidProp,
        BoundProperty[] props) {
      this.entityKey = entityKey;
      this.nodeIdPrefix = nodeIdPrefix;
      this.rawPvCount = rawPvCount;
      this.hasDcidProp = hasDcidProp;
      this.dcidProp = dcidProp;
      this.props = props;
    }
  }

  private static final class BoundProperty {
    final String name;
    final String emptyTokenCounter;
    final Mcf.McfGraph.Values constantValues;
    final BoundValueSpec[] specs;
    final BoundValueSpec singleColumnSpec;

    BoundProperty(
        String name,
        String emptyTokenCounter,
        Mcf.McfGraph.Values constantValues,
        BoundValueSpec[] specs,
        BoundValueSpec singleColumnSpec) {
      this.name = name;
      this.emptyTokenCounter = emptyTokenCounter;
      this.constantValues = constantValues;
      this.specs = specs;
      this.singleColumnSpec = singleColumnSpec;
    }
  }

  private static final class BoundValueSpec {
    final ValueSpec.Kind kind;
    final Mcf.McfGraph.TypedValue constantValue;
    final String rawValue;
    final String columnName;
    final boolean validColumn;
    final int columnIndex;
    final int targetEntityIndex;
    final String targetNodeIdPrefix;

    private BoundValueSpec(
        ValueSpec.Kind kind,
        Mcf.McfGraph.TypedValue constantValue,
        String rawValue,
        String columnName,
        boolean validColumn,
        int columnIndex,
        int targetEntityIndex,
        String targetNodeIdPrefix) {
      this.kind = kind;
      this.constantValue = constantValue;
      this.rawValue = rawValue;
      this.columnName = columnName;
      this.validColumn = validColumn;
      this.columnIndex = columnIndex;
      this.targetEntityIndex = targetEntityIndex;
      this.targetNodeIdPrefix = targetNodeIdPrefix;
    }

    static BoundValueSpec constant(Mcf.McfGraph.TypedValue tv) {
      return new BoundValueSpec(ValueSpec.Kind.CONSTANT, tv, null, null, false, -1, -1, null);
    }

    static BoundValueSpec column(
        String rawValue, String columnName, boolean validColumn, int columnIndex) {
      return new BoundValueSpec(
          ValueSpec.Kind.COLUMN, null, rawValue, columnName, validColumn, columnIndex, -1, null);
    }

    static BoundValueSpec entity(
        String rawValue, int targetEntityIndex, String targetNodeIdPrefix) {
      return new BoundValueSpec(
          ValueSpec.Kind.ENTITY,
          null,
          rawValue,
          null,
          false,
          -1,
          targetEntityIndex,
          targetNodeIdPrefix);
    }
  }
}
