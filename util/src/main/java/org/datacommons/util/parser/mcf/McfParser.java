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

import static org.datacommons.proto.Mcf.ValueType.RESOLVED_REF;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.*;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.datacommons.proto.Debug;
import org.datacommons.proto.LogLocation;
import org.datacommons.proto.Mcf;
import org.datacommons.proto.Mcf.McfGraph;

// A parser for converting text in Instance or Template MCF format into the McfGraph proto.
//
// NOTE: Expects caller to set location file in LogWrapper.
public class McfParser implements AutoCloseable {
  private static final Logger logger = LogManager.getLogger(McfParser.class);
  private static final int FILE_READER_BUFFER_BYTES = 256 * 1024;
  private static final int CHUNK_READER_BUFFER_BYTES = 64 * 1024;

  static String IN_MEMORY_FILE_NAME = "InMemory";

  private Mcf.McfType mcfType;
  private LogWrapper logCtx;
  private boolean isResolved;
  private String curEntity;
  private long lineNum = 0;
  private int curEntityLineIdx = 0;
  private boolean finished = false;
  private String fileName;
  private BufferedReader reader;

  // Per-node mutable accumulator built in O(K) instead of O(K^2) proto rebuilds.
  // Each value is either a single McfGraph.TypedValue (common case) or a
  // HashSet<McfGraph.TypedValue> when a property has multiple distinct values.
  private HashMap<String, Object> curProps;
  private List<LogLocation.Location> curLocations;
  private McfGraph pendingNode;

  // Create an McfParser instance based on type and a bool indicating whether the MCF is resolved
  // (DCIDs assigned).
  public static McfParser init(
      Mcf.McfType type, String fileName, boolean isResolved, LogWrapper logCtx) throws IOException {
    BufferedReader reader =
        new BufferedReader(
            new InputStreamReader(new FileInputStream(fileName), StandardCharsets.UTF_8),
            FILE_READER_BUFFER_BYTES);
    return init(type, reader, Path.of(fileName).getFileName().toString(), 1L, isResolved, logCtx);
  }

  /**
   * Creates an {@link McfParser} over a UTF-8 byte chunk starting at a 1-based line number.
   *
   * @param type INSTANCE_MCF or TEMPLATE_MCF
   * @param fileName basename of the file for location/error reporting
   * @param utf8Bytes chunk payload bytes (UTF-8)
   * @param length valid byte length inside {@code utf8Bytes}
   * @param startingLineNumber 1-based line number of the first line in this chunk
   * @param isResolved whether the MCF is already resolved (forbids {@code l:} refs)
   * @param logCtx log context (may be null or a {@link ChunkLog})
   */
  public static McfParser initFromChunk(
      Mcf.McfType type,
      String fileName,
      byte[] utf8Bytes,
      int length,
      long startingLineNumber,
      boolean isResolved,
      LogWrapper logCtx) {
    BufferedReader reader =
        new BufferedReader(
            new InputStreamReader(
                new ByteArrayInputStream(utf8Bytes, 0, length), StandardCharsets.UTF_8),
            CHUNK_READER_BUFFER_BYTES);
    return init(type, reader, fileName, startingLineNumber, isResolved, logCtx);
  }

  /**
   * Creates an {@link McfParser} over an existing {@link BufferedReader} starting at a 1-based line
   * number.
   */
  public static McfParser init(
      Mcf.McfType type,
      BufferedReader reader,
      String fileName,
      long startingLineNumber,
      boolean isResolved,
      LogWrapper logCtx) {
    McfParser parser = init(type, isResolved);
    parser.logCtx = logCtx;
    parser.reader = reader;
    parser.fileName = fileName;
    parser.lineNum = startingLineNumber - 1L;
    return parser;
  }

  // Parse a string with instance nodes in MCF format into the McfGraph proto.
  public static McfGraph parseInstanceMcfString(
      String mcfString, boolean isResolved, LogWrapper logCtx) {
    return parseMcfString(mcfString, Mcf.McfType.INSTANCE_MCF, isResolved, logCtx);
  }

  // Parse a file with instance nodes in MCF format into the McfGraph proto.
  public static McfGraph parseInstanceMcfFile(
      String fileName, boolean isResolved, LogWrapper logCtx) throws IOException {
    return parseMcfFile(fileName, Mcf.McfType.INSTANCE_MCF, isResolved, logCtx);
  }

  // Parse a string with template nodes in MCF format into the McfGraph proto.
  public static McfGraph parseTemplateMcfString(String mcfString, LogWrapper logCtx) {
    return parseMcfString(mcfString, Mcf.McfType.TEMPLATE_MCF, false, logCtx);
  }

  // Parse a file with template nodes in MCF format into the McfGraph proto.
  public static McfGraph parseTemplateMcfFile(String fileName, LogWrapper logCtx)
      throws IOException {
    return parseMcfFile(fileName, Mcf.McfType.TEMPLATE_MCF, false, logCtx);
  }

  @Override
  public void close() throws IOException {
    if (reader != null) {
      reader.close();
      reader = null;
    }
  }

  public McfGraph parseNextNode() {
    if (finished) return null;
    try {
      String line;
      while (reader != null && (line = reader.readLine()) != null) {
        lineNum++;
        parseLine(line);
        if (pendingNode != null) {
          McfGraph g = pendingNode;
          pendingNode = null;
          return g;
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    // End of file.
    return finish();
  }

  // Parse a line of MCF file.
  private void parseLine(String line) throws AssertionError {
    if (finished) {
      throw new AssertionError("Calling after finish()");
    }
    line = line.trim();

    // Skip empty lines and comments.
    if (line.isEmpty() || line.startsWith("//") || line.startsWith("#")) {
      return;
    }

    // Split across the first ':' (but not at the colon in an HTTP url)
    int prefixLen = 0;
    if (line.startsWith("http:")) {
      prefixLen = 5;
    } else if (line.startsWith("https:")) {
      prefixLen = 6;
    }
    int colon =
        prefixLen == 0
            ? line.indexOf(Vocabulary.REFERENCE_DELIMITER)
            : line.substring(prefixLen).indexOf(Vocabulary.REFERENCE_DELIMITER);
    if (colon < 1) {
      logError(
          "MCF_MalformedColonLessLine",
          "Malformed line without a colon delimiter :: line: '" + line + "'");
      return;
    }

    String lhs = line.substring(0, colon).trim();
    String rhs = line.substring(colon + 1).trim();
    if (lhs.equals(Vocabulary.NODE)) {
      if (rhs.indexOf(',') != -1) {
        logError(
            "MCF_MalformedNodeName",
            "Found malformed Node value with a comma; must be a unary value :: node: '"
                + rhs
                + "'");
        return;
      }
      if (rhs.startsWith("\"")) {
        logError(
            "MCF_MalformedNodeName",
            "Found malformed Node value with quotes; must be a non-quoted value :: node: '"
                + rhs
                + "'");
        return;
      }
      if (mcfType == Mcf.McfType.TEMPLATE_MCF) {
        LogCb logCb = getLogCb().setDetail(LogCb.VALUE_KEY, rhs);
        SchemaTerm term = parseSchemaTerm(rhs, logCb);
        if (term == null) {
          return;
        }
        if (term.type != SchemaTerm.Type.ENTITY) {
          logError(
              "TMCF_MalformedEntity",
              "Found malformed entity name that is not an entity prefix (E:) :: name: '"
                  + rhs
                  + "'");
          return;
        }
      }

      if (!curEntity.isEmpty()) {
        pendingNode = buildCurrentNodeGraph();
      }
      curEntity = rhs;
      curEntityLineIdx = 0;
      curProps = new HashMap<>();
      curLocations = new ArrayList<>(1);
      if (mcfType != Mcf.McfType.TEMPLATE_MCF) {
        // New entity scope begins.
        parseNodeName(rhs);
      }
      addNodeLocation();
    } else {
      if (curEntity.isEmpty()) {
        logError(
            "MCF_UnexpectedProperty",
            "Property found without a preceding line with 'Node' :: line: '" + line + "'");
        return;
      }
      parseValues(lhs, rhs);

      curEntityLineIdx++;
    }
  }

  private void addNodeLocation() {
    assert !curEntity.isEmpty();
    assert curEntityLineIdx == 0;

    curLocations.add(
        LogLocation.Location.newBuilder().setFile(fileName).setLineNumber(lineNum).build());
  }

  private static McfParser init(Mcf.McfType type, boolean isResolved) {
    McfParser parser = new McfParser();
    parser.mcfType = type;
    parser.isResolved = isResolved;
    parser.curEntity = "";
    return parser;
  }

  @SuppressWarnings("unchecked")
  private McfGraph buildCurrentNodeGraph() {
    McfGraph.Builder result = McfGraph.newBuilder();
    result.setType(mcfType);
    if (curProps == null || curProps.isEmpty()) {
      // Matches McfUtil.mergeGraphs(singletonList(g)) which omits nodes with 0 PVs.
      return result.build();
    }
    McfGraph.PropertyValues.Builder pvs = McfGraph.PropertyValues.newBuilder();
    for (Map.Entry<String, Object> entry : curProps.entrySet()) {
      Object val = entry.getValue();
      McfGraph.Values.Builder valsBuilder = McfGraph.Values.newBuilder();
      if (val instanceof McfGraph.TypedValue) {
        valsBuilder.addTypedValues((McfGraph.TypedValue) val);
      } else {
        for (McfGraph.TypedValue tv : (HashSet<McfGraph.TypedValue>) val) {
          valsBuilder.addTypedValues(tv);
        }
      }
      pvs.putPvs(entry.getKey(), valsBuilder.build());
    }
    if (curLocations != null) {
      pvs.addAllLocations(curLocations);
    }
    result.putNodes(curEntity, pvs.build());
    return result.build();
  }

  // To be called after processing all lines of an MCF file (by calling parseLine()).
  private McfGraph finish() throws AssertionError {
    if (finished) {
      throw new AssertionError("Called finish() more than once!");
    }
    finished = true;
    if (curEntity.length() == 0) {
      return null;
    }
    if (curEntityLineIdx == 0) {
      // TODO: This should happen on seeing a new node too.
      logError(
          "MCF_MalformedNode", "Found a 'Node' without properties :: node: '" + curEntity + "'");
    }
    McfGraph g = buildCurrentNodeGraph();
    curProps = null;
    curLocations = null;
    return g;
  }

  private static McfGraph parseMcfString(
      String mcfString, Mcf.McfType type, boolean isResolved, LogWrapper logCtx) {
    McfParser parser =
        init(
            type,
            new BufferedReader(new StringReader(mcfString)),
            IN_MEMORY_FILE_NAME,
            1L,
            isResolved,
            logCtx);
    return parser.parseLines();
  }

  private static McfGraph parseMcfFile(
      String fileName, Mcf.McfType type, boolean isResolved, LogWrapper logCtx) throws IOException {
    try (McfParser parser = McfParser.init(type, fileName, isResolved, logCtx)) {
      return parser.parseLines();
    }
  }

  private McfGraph parseLines() {
    McfGraph g;
    ArrayList<McfGraph> graphs = new ArrayList<>();
    while ((g = parseNextNode()) != null) {
      graphs.add(g);
    }
    return McfUtil.mergeGraphs(graphs);
  }

  private void parseNodeName(String node) {
    if (Vocabulary.isGlobalReference(node)) {
      McfGraph.TypedValue tval =
          McfGraph.TypedValue.newBuilder()
              .setValue(node.substring(node.indexOf(Vocabulary.REFERENCE_DELIMITER) + 1))
              .setType(Mcf.ValueType.TEXT)
              .build();
      addTypedValueToCurProps(Vocabulary.DCID, tval);
    }
  }

  @SuppressWarnings("unchecked")
  private void addTypedValueToCurProps(String prop, McfGraph.TypedValue tv) {
    Object existing = curProps.get(prop);
    if (existing == null) {
      curProps.put(prop, tv);
    } else if (existing instanceof McfGraph.TypedValue) {
      if (!existing.equals(tv)) {
        HashSet<McfGraph.TypedValue> set = new HashSet<>(4);
        set.add((McfGraph.TypedValue) existing);
        set.add(tv);
        curProps.put(prop, set);
      }
    } else {
      ((HashSet<McfGraph.TypedValue>) existing).add(tv);
    }
  }

  private static boolean isSimpleSingleMcfValue(String values) {
    int len = values.length();
    if (len == 0) return false;
    char first = values.charAt(0);
    if (first == '"') {
      if (len < 2 || values.charAt(len - 1) != '"') {
        return false;
      }
      for (int i = 1; i < len - 1; i++) {
        char c = values.charAt(i);
        if (c == '"' || c == '\\' || c == '\n') {
          return false;
        }
      }
      return true;
    }
    for (int i = 0; i < len; i++) {
      char c = values.charAt(i);
      if (c == Vocabulary.VALUE_SEPARATOR || c == '"' || c == '\\' || c == '\n') {
        return false;
      }
    }
    return true;
  }

  private void parseValues(String prop, String values) {
    if (prop.isEmpty() || values.isEmpty()) return;

    boolean clearExplicitDcid =
        prop.equals(Vocabulary.DCID) && Vocabulary.isGlobalReference(curEntity);

    // Fast path for the common single-value property line (no comma, escapes, or complex quotes).
    if (isSimpleSingleMcfValue(values)) {
      boolean needsLogCb =
          mcfType == Mcf.McfType.TEMPLATE_MCF
              || values.charAt(0) == '['
              || (values.charAt(0) == '"' && Vocabulary.isReferenceProperty(prop))
              || (isResolved && values.startsWith(Vocabulary.INTERNAL_REF_PREFIX));
      LogCb logCb =
          needsLogCb
              ? getLogCb()
                  .setDetail(LogCb.PROP_KEY, prop)
                  .setDetail(LogCb.VALUE_KEY, values)
                  .setDetail(LogCb.NODE_KEY, curEntity)
              : null;
      McfGraph.TypedValue.Builder newTypedValue =
          parseTypedValue(mcfType, isResolved, prop, values, logCb);
      if (newTypedValue != null) {
        if (clearExplicitDcid) {
          curProps.remove(prop);
        }
        addTypedValueToCurProps(prop, newTypedValue.build());
      }
      return;
    }

    StringUtil.SplitAndStripArg ssArg = new StringUtil.SplitAndStripArg();
    ssArg.delimiter = Vocabulary.VALUE_SEPARATOR;
    ssArg.includeEmpty = false;
    ssArg.stripEnclosingQuotes = false;
    ssArg.stripEscapesBeforeQuotes = true;
    LogCb logCb =
        getLogCb()
            .setDetail(LogCb.PROP_KEY, prop)
            .setDetail(LogCb.VALUE_KEY, values)
            .setDetail(LogCb.NODE_KEY, curEntity)
            .setCounterSuffix(prop);
    List<String> fields = StringUtil.splitAndStripWithQuoteEscape(values, ssArg, logCb);
    logCb.setCounterSuffix("");
    boolean cleared = false;
    for (String field : fields) {
      logCb.setDetail(LogCb.VALUE_KEY, field);
      McfGraph.TypedValue.Builder newTypedValue =
          parseTypedValue(mcfType, isResolved, prop, field, logCb);
      if (newTypedValue != null) {
        if (clearExplicitDcid && !cleared) {
          curProps.remove(prop);
          cleared = true;
        }
        addTypedValueToCurProps(prop, newTypedValue.build());
      }
    }
  }

  private void logError(String counter, String message) {
    if (logCtx != null) {
      logCtx.addEntry(Debug.Log.Level.LEVEL_ERROR, counter, message, fileName, lineNum);
    } else {
      logger.error(counter + " :: " + message);
    }
  }

  private LogCb getLogCb() {
    if (logCtx == null) {
      return new LogCb(null, Debug.Log.Level.LEVEL_ERROR, fileName, lineNum) {
        @Override
        public void logError(String counter, String problemMessage) {
          logger.error(counter + " :: " + problemMessage);
        }
      };
    }
    return new LogCb(logCtx, Debug.Log.Level.LEVEL_ERROR, fileName, lineNum);
  }

  public static McfGraph.TypedValue.Builder parseTypedValue(
      Mcf.McfType mcfType, boolean isResolved, String prop, String val, LogCb logCb) {
    McfGraph.TypedValue.Builder tval = McfGraph.TypedValue.newBuilder();
    if (mcfType == Mcf.McfType.TEMPLATE_MCF) {
      if (prop.equals("C")) {
        logCb.logError(
            "TMCF_UnsupportedColumnNameInProperty",
            "TMCF properties cannot refer to CSV columns yet");
        return null;
      }
      SchemaTerm term = parseSchemaTerm(val, logCb);
      if (term == null) return null;
      if (term.type == SchemaTerm.Type.ENTITY) {
        tval.setValue(val);
        tval.setType(Mcf.ValueType.TABLE_ENTITY);
        return tval;
      } else if (term.type == SchemaTerm.Type.COLUMN) {
        tval.setValue(val);
        tval.setType(Mcf.ValueType.TABLE_COLUMN);
        return tval;
      }
      // Fallthrough...
    }

    boolean expectRef = Vocabulary.isReferenceProperty(prop);

    if (val.startsWith("\"")) {
      // If a value starts with double quotes, consider it a string.
      //
      // Strip enclosing double quotes.
      val = StringUtil.stripEnclosingQuotePair(val);

      if (!expectRef) {
        tval.setValue(val);
        tval.setType(Mcf.ValueType.TEXT);
        return tval;
      }
    }

    if (val.startsWith("[")) {
      if (!val.endsWith("]")) {
        logCb.logError(
            "MCF_MalformedComplexValue",
            "Found malformed Complex value without a closing ] bracket");
        return null;
      }
      tval.setValue(val);
      tval.setType(Mcf.ValueType.COMPLEX_VALUE);
      return tval;
    }

    int colon = val.indexOf(Vocabulary.REFERENCE_DELIMITER);
    if (colon != -1) {
      // This maybe a reference, or something with an unfortunate ":" in it which
      // the user failed to encapsulate in quotes (e.g., url: http://goo.gl).
      if (Vocabulary.isGlobalReference(val)) {
        // Strip the prefix and set the value.
        tval.setValue(val.substring(colon + 1));
        tval.setType(RESOLVED_REF);
        return tval;
      } else if (Vocabulary.isInternalReference(val)) {
        if (isResolved) {
          logCb.logError(
              "MCF_LocalReferenceInResolvedFile",
              "Found an internal 'l:' reference in resolved entity value");
          return null;
        }
        tval.setValue(val);
        tval.setType(Mcf.ValueType.UNRESOLVED_REF);
        return tval;
      }
      // Fallthrough...
    }

    if (expectRef) {
      // If we're here, user likely forgot to add a "dcid:", "dcs:" or "schema:"
      // prefix.
      //
      // NOTE: We cannot tell apart if they failed to add an internal reference
      // prefix ("l:"), but we err on the side of user being careful about adding
      // local refs and accept the MCF without failing.
      tval.setValue(val);
      tval.setType(RESOLVED_REF);
      return tval;
    }

    if (StringUtil.isNumber(val) || StringUtil.isBool(val)) {
      // This parses to a number or bool.
      tval.setValue(val);
      tval.setType(Mcf.ValueType.NUMBER);
      return tval;
    }

    // Instead of failing an unquoted value, treat it as a string.
    //
    // NOTE: This could be an uncommon reference property that user forgot to add
    // a "dcid:" prefix for. We err on the side of accepting the value as a string
    // instead of failing.
    tval.setValue(val);
    tval.setType(Mcf.ValueType.TEXT);
    return tval;
  }

  // Parses a token into a schema term.  This is relevant for values in a template MCF format.
  public static final class SchemaTerm {
    public enum Type {
      COLUMN,
      ENTITY,
      CONSTANT
    }

    public Type type;
    // For CONSTANT, this is raw MCF value. For ENTITY and COLUMN it is the entity name (E1, E2) or
    // column name.
    public String value;
    // Set only when type != CONSTANT
    public String table;
  }

  public static SchemaTerm parseSchemaTerm(String value, LogCb logCb) {
    SchemaTerm term = new SchemaTerm();
    boolean isEntity = value.startsWith(Vocabulary.ENTITY_PREFIX);
    boolean isColumn = value.startsWith(Vocabulary.COLUMN_PREFIX);
    if (isEntity || isColumn) {
      term.type = isEntity ? SchemaTerm.Type.ENTITY : SchemaTerm.Type.COLUMN;
      String strippedValue =
          value.substring(
              isEntity ? Vocabulary.ENTITY_PREFIX.length() : Vocabulary.COLUMN_PREFIX.length());
      int delimiter = strippedValue.indexOf(Vocabulary.TABLE_DELIMITER);
      if (delimiter == -1) {
        logCb.logError(
            "TMCF_MalformedSchemaTerm",
            "Malformed " + (isEntity ? "entity" : "column") + " value; must have a '->' delimiter");
        return null;
      }
      term.table = strippedValue.substring(0, delimiter);
      term.value = strippedValue.substring(delimiter + Vocabulary.TABLE_DELIMITER.length());
    } else {
      term.type = SchemaTerm.Type.CONSTANT;
      term.value = value;
    }
    return term;
  }
}
