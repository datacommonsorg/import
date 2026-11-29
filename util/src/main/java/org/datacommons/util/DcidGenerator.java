package org.datacommons.util;

import static org.datacommons.util.Vocabulary.*;

import com.google.common.base.Charsets;
import com.google.common.hash.Hashing;
import java.util.*;
import org.datacommons.proto.Debug;
import org.datacommons.proto.Mcf;

// Helper functions to generate dcids for various class types.
// Unless a node passes checks, its dcid cannot be generated. The functions in this class assume
// those checks have already happened. So they do not report anything in LogWrapper. If a dcid
// was not successfully generated, then a prior check will say why that is. This is to avoid
// double counting failures.
//
// TODO: Have a way to assert that node whose dcid cannot be generated has an ERROR entry in
//  LogWrapper.
// TODO: Support hashed short-IDs for places. farmhash32 doesn't seem to exist in Java.
public class DcidGenerator {
  public static boolean TEST_MODE = false;

  private static final String DC_NAMESPACE = "dc/";
  private static final String OBS_NAMESPACE = "o/";
  private static final String SVOBS_NAMESPACE = "o/";
  private static final String POP_NAMESPACE = "p/";
  private static final String DC_OBS_PREFIX = DC_NAMESPACE + OBS_NAMESPACE;
  private static final String DC_SVOBS_PREFIX = DC_NAMESPACE + SVOBS_NAMESPACE;
  private static final String DC_POP_PREFIX = DC_NAMESPACE + POP_NAMESPACE;
  private static final int MAX_REUSABLE_BUF_LEN = 8192;

  private static final class Scratch {
    final StringBuilder sb = new StringBuilder(256);
    byte[] utf8Buf = new byte[512];
    final char[] idBuf = new char[20];
  }

  private static final ThreadLocal<Scratch> SCRATCH = ThreadLocal.withInitial(Scratch::new);

  private static Scratch getScratch() {
    Scratch s = SCRATCH.get();
    if (s.sb.capacity() > MAX_REUSABLE_BUF_LEN) {
      s.sb.setLength(0);
      s.sb.trimToSize();
    } else {
      s.sb.setLength(0);
    }
    return s;
  }

  // This is an int->char map of 32 chars.
  private static final char[] DCID_BASE32_MAP = {
    '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'b', 'c', 'd', 'f', 'g', 'h', 'j', 'k', 'l',
    'm', 'n', 'p', 'q', 'r', 's', 't', 'v', 'w', 'x', 'y', 'z', 'e'
  };
  // Max length of a base 32 encoded version of a 64-bit string: ceil(64 / 5)
  private static final int MAX_LONG_ID_LEN = 13;
  // Max number of bits of a 32-bit encoding
  private static final int MAX_NUM_BITS = 5;

  // Set of place types that use random short-ID. Typically though their IDs are derived from
  // external IDs (like geoId/06).
  private static final Set<String> TYPES_USING_SHORT_ID =
      Set.of(
          SOURCE_TYPE,
          CURATOR_TYPE,
          PROVENANCE_TYPE,
          CITY,
          COUNTY,
          PROVINCE,
          STATE,
          COUNTRY,
          CONTINENT,
          ADMIN_AREA,
          ADMIN_AREA_1,
          ADMIN_AREA_2,
          ADMIN_AREA_3,
          ADMIN_AREA_4,
          ADMIN_AREA_5,
          PLACE_TYPE,
          TOWN,
          VILLAGE,
          NEIGHBORHOOD,
          "CollegeOrUniversity");

  private static final Set<String> FIXED_STAT_VAR_PROPS =
      Set.of(
          Vocabulary.TYPE_OF,
          Vocabulary.POPULATION_TYPE,
          Vocabulary.MEASURED_PROP,
          Vocabulary.STAT_TYPE,
          Vocabulary.MEASUREMENT_QUALIFIER,
          Vocabulary.MEASUREMENT_DENOMINATOR);

  private static final List<String> ORDERED_STAT_VAR_OBS_KEY_PROPS =
      List.of(
          Vocabulary.OBSERVATION_ABOUT,
          Vocabulary.VARIABLE_MEASURED,
          Vocabulary.OBSERVATION_DATE,
          Vocabulary.GENERIC_VALUE,
          Vocabulary.OBSERVATION_PERIOD,
          Vocabulary.UNIT,
          Vocabulary.MEASUREMENT_METHOD,
          Vocabulary.SCALING_FACTOR);
  private static final String[] STAT_VAR_OBS_KEY_PROPS =
      ORDERED_STAT_VAR_OBS_KEY_PROPS.toArray(new String[0]);
  private static final String[] STAT_VAR_OBS_KEY_PROP_EQS =
      buildPropEqPrefixes(STAT_VAR_OBS_KEY_PROPS);
  static final int LAST_REQUIRED_STAT_VAR_OBS_PROP_INDEX =
      ORDERED_STAT_VAR_OBS_KEY_PROPS.indexOf(Vocabulary.GENERIC_VALUE);

  private static final List<String> ORDERED_LEGACY_OBS_KEY_PROPS =
      List.of(
          Vocabulary.OBSERVED_NODE,
          Vocabulary.OBSERVATION_DATE,
          Vocabulary.MEASURED_PROP,
          Vocabulary.OBSERVATION_PERIOD,
          Vocabulary.UNIT,
          Vocabulary.MEASURED_VALUE,
          Vocabulary.MIN_VALUE,
          Vocabulary.MAX_VALUE,
          Vocabulary.SUM_VALUE,
          Vocabulary.MEAN_VALUE,
          Vocabulary.MEDIAN_VALUE,
          Vocabulary.MARGIN_OF_ERROR,
          Vocabulary.MEASUREMENT_METHOD,
          Vocabulary.MEASUREMENT_RESULT,
          Vocabulary.STD_ERROR,
          Vocabulary.SAMPLE_SIZE,
          Vocabulary.PERCENTILE_10,
          Vocabulary.PERCENTILE_25,
          Vocabulary.PERCENTILE_75,
          Vocabulary.PERCENTILE_90,
          Vocabulary.MEAN_STD_ERROR,
          Vocabulary.GROWTH_RATE,
          Vocabulary.STD_DEVIATION_VALUE,
          Vocabulary.CONFIDENCE_INTERVAL_LOWER_LIMIT,
          Vocabulary.CONFIDENCE_INTERVAL_UPPER_LIMIT,
          Vocabulary.KURTOSIS,
          Vocabulary.SKEWNESS,
          Vocabulary.MEASUREMENT_DENOMINATOR,
          Vocabulary.MEASUREMENT_QUALIFIER,
          Vocabulary.SCALING_FACTOR);
  private static final String[] LEGACY_OBS_KEY_PROPS =
      ORDERED_LEGACY_OBS_KEY_PROPS.toArray(new String[0]);
  private static final String[] LEGACY_OBS_KEY_PROP_EQS = buildPropEqPrefixes(LEGACY_OBS_KEY_PROPS);
  static final int LAST_REQUIRED_LEGACY_OBS_PROP_INDEX =
      ORDERED_LEGACY_OBS_KEY_PROPS.indexOf(Vocabulary.MEASURED_PROP);

  private static String[] buildPropEqPrefixes(String[] props) {
    String[] eqs = new String[props.length];
    for (int i = 0; i < props.length; i++) {
      eqs[i] = props[i] + "=";
    }
    return eqs;
  }

  private static final LogWrapper dummyLogCtx = new LogWrapper(Debug.Log.newBuilder());

  public static class Result {
    // The dcid will be empty if there were any errors in the node. These should have been
    // reported earlier by McfChecker.
    // TODO: Consider return error message when dcid is empty.
    public String dcid = "";
    // For SVObs/Pop types, dcid is a content hash. This is the string that went into the ID, and
    // it is used for debugging purposes.
    public String keyString = "";
  }

  // The logic generally assumes "pvs" have already been sanity-checked.
  public static Result forStatVar(String nodeId, Mcf.McfGraph.PropertyValues pvs) {
    List<String> props = new ArrayList<>();
    var pvMap = pvs.getPvsMap();
    for (String p : pvMap.keySet()) {
      // We should include in the key all fixed properties of StatVar and all
      // constraint-props.  "typeOf" is included because there can be multiple
      // StatVar-like types (StatisticalVariable, StatisticalVariableSlice) and it
      // helps disambiguating.
      if (FIXED_STAT_VAR_PROPS.contains(p)
          || !Vocabulary.NON_CONSTRAINT_STAT_VAR_PROPERTIES.contains(p)) {
        props.add(p);
      }
    }
    Collections.sort(props);

    Result result = new Result();
    String typeOf = McfUtil.getPropVal(pvs, Vocabulary.TYPE_OF);
    if (typeOf.isEmpty()) {
      return result;
    }
    Scratch scratch = getScratch();
    StringBuilder sb = scratch.sb;
    for (int i = 0, n = props.size(); i < n; i++) {
      String prop = props.get(i);
      Mcf.McfGraph.Values vals = pvMap.get(prop);
      if (vals == null) continue;
      if (vals.getTypedValuesCount() == 1) {
        var tv = vals.getTypedValues(0);
        if (tv.getType() == Mcf.ValueType.COMPLEX_VALUE) {
          ComplexValueParser cvp =
              new ComplexValueParser(nodeId, pvs, prop, tv.getValue(), null, dummyLogCtx);
          if (!cvp.parse()) {
            // Failed. Return empty Result.
            return result;
          }
          sb.append(prop).append('=').append(cvp.getDcid());
        } else {
          sb.append(prop).append('=').append(tv.getValue());
        }
      }
    }
    result.keyString = sb.toString();
    result.dcid = forSerializedPropVals(typeOf, result.keyString, scratch);
    return result;
  }

  public static Result forStatVarObs(String nodeId, Mcf.McfGraph.PropertyValues pvs) {
    String typeOf = McfUtil.getPropVal(pvs, Vocabulary.TYPE_OF);
    Result result = new Result();
    if (typeOf.isEmpty()) {
      return result;
    }

    Scratch scratch = getScratch();
    StringBuilder sb = scratch.sb;
    for (int i = 0; i < STAT_VAR_OBS_KEY_PROPS.length; i++) {
      String prop = STAT_VAR_OBS_KEY_PROPS[i];
      Mcf.McfGraph.Values vals = pvs.getPvsOrDefault(prop, null);
      if (vals == null || vals.getTypedValuesCount() == 0) {
        if (i <= LAST_REQUIRED_STAT_VAR_OBS_PROP_INDEX) {
          // Failure.  A missing property is required, and this should have been reported earlier.
          return result;
        }
        continue;
      }
      if (vals.getTypedValuesCount() != 1) {
        // Rest of the properties should be singleton.
        return result;
      }
      String val = vals.getTypedValues(0).getValue();
      if (i <= 1 && val.startsWith(Vocabulary.INTERNAL_REF_PREFIX)) {
        // One of the values is still a local-ref, cannot assign DCID.
        return result;
      }
      sb.append(STAT_VAR_OBS_KEY_PROP_EQS[i]).append(val);
    }
    result.keyString = sb.toString();
    result.dcid = forSerializedPropVals(typeOf, result.keyString, scratch);
    return result;
  }

  public static Result forPlace(Mcf.McfGraph.PropertyValues pvs) {
    Result result = new Result();
    for (var prop : Vocabulary.PLACE_RESOLVABLE_AND_ASSIGNABLE_IDS) {
      var val = McfUtil.getPropVal(pvs, prop);
      if (!val.isEmpty()) {
        String prefix = prop;
        if (prop.equals(Vocabulary.ISO_CODE)) {
          prefix = "iso";
        } else if (prop.equals(Vocabulary.NUTS_CODE)) {
          prefix = "nuts";
        }
        result.dcid = prefix + "/" + val;
        break;
      }
    }
    return result;
  }

  public static String getRandomDcid(String schemaType) {
    String randomStr =
        TEST_MODE ? schemaType + "22" : String.valueOf(UUID.randomUUID().getLeastSignificantBits());
    return forSerializedPropVals(schemaType, randomStr, getScratch());
  }

  public static Result forPopulation(String nodeId, Mcf.McfGraph.PropertyValues pvs) {
    Result result = new Result();
    // Do a pass to build pvConstraints if provided. Also strip refs.
    Map<String, String> pvMap = new HashMap<>();
    Set<String> constraints = new HashSet<>();
    for (var pv : pvs.getPvsMap().entrySet()) {
      var prop = pv.getKey();
      var vals = pv.getValue();
      if (vals.getTypedValuesCount() == 0) continue;
      if (prop.equals(Vocabulary.CONSTRAINT_PROPS)) {
        for (var tv : vals.getTypedValuesList()) {
          constraints.add(tv.getValue());
        }
      } else {
        var tv = vals.getTypedValues(0);
        if (tv.getType() == Mcf.ValueType.COMPLEX_VALUE) {
          ComplexValueParser cvp =
              new ComplexValueParser(nodeId, pvs, prop, tv.getValue(), null, dummyLogCtx);
          if (!cvp.parse()) {
            // Failed. Return empty Result.
            return result;
          }
          pvMap.put(prop, cvp.getDcid());
        } else {
          if (prop.equals(Vocabulary.LOCATION)
              && tv.getValue().startsWith(Vocabulary.INTERNAL_REF_PREFIX)) {
            // Location has local-ref, so return empty dcid.
            return result;
          }
          pvMap.put(prop, tv.getValue());
        }
      }
    }

    List<String> ordered_cprops = new ArrayList<>();
    for (var prop : pvMap.keySet()) {
      if (Vocabulary.NON_CONSTRAINT_STAT_VAR_PROPERTIES.contains(prop)) {
        // Avoid the well-known props that don't go into PV.
        continue;
      }
      if (!constraints.isEmpty() && !constraints.contains(prop)) {
        // 'constraintProperties' was provided and it doesn't include this prop.
        continue;
      }
      ordered_cprops.add(prop);
    }
    Collections.sort(ordered_cprops);

    var popType = McfUtil.getPropVal(pvs, Vocabulary.POPULATION_TYPE);
    if (popType.isEmpty()) return result;

    var location = McfUtil.getPropVal(pvs, Vocabulary.LOCATION);
    if (location.isEmpty()) return result;

    Scratch scratch = getScratch();
    StringBuilder sb = scratch.sb;
    sb.append(popType).append(location).append(McfUtil.getPropVal(pvs, Vocabulary.MEMBER_OF));
    for (int i = 0, n = ordered_cprops.size(); i < n; i++) {
      String cprop = ordered_cprops.get(i);
      sb.append(cprop).append(pvMap.get(cprop));
    }
    result.keyString = sb.toString();
    result.dcid =
        forSerializedPropVals(Vocabulary.LEGACY_POPULATION_TYPE_SUFFIX, result.keyString, scratch);
    return result;
  }

  public static Result forObservation(String nodeId, Mcf.McfGraph.PropertyValues pvs) {
    Result result = new Result();
    Scratch scratch = getScratch();
    StringBuilder sb = scratch.sb;
    for (int i = 0; i < LEGACY_OBS_KEY_PROPS.length; i++) {
      String prop = LEGACY_OBS_KEY_PROPS[i];
      Mcf.McfGraph.Values vals = pvs.getPvsOrDefault(prop, null);
      if (vals == null || vals.getTypedValuesCount() == 0) {
        if (i <= LAST_REQUIRED_LEGACY_OBS_PROP_INDEX) {
          // Failure.  A missing property is required, and this should have been reported earlier.
          return result;
        }
        continue;
      }
      if (vals.getTypedValuesCount() != 1) {
        // Rest of the properties should be singleton.
        return result;
      }
      String val = vals.getTypedValues(0).getValue();
      if (prop.equals(Vocabulary.LOCATION) && val.startsWith(Vocabulary.INTERNAL_REF_PREFIX)) {
        // One of the values is still a local-ref, cannot assign DCID.
        return result;
      }
      sb.append(LEGACY_OBS_KEY_PROP_EQS[i]).append(val);
    }
    result.keyString = sb.toString();
    result.dcid =
        forSerializedPropVals(Vocabulary.LEGACY_OBSERVATION_TYPE_SUFFIX, result.keyString, scratch);
    return result;
  }

  private static String forSerializedPropVals(
      String schemaType, String serializedPropVals, Scratch scratch) {
    String prefix;
    if (schemaType.equals(Vocabulary.STAT_VAR_OBSERVATION_TYPE)) {
      prefix = DC_SVOBS_PREFIX;
    } else if (schemaType.endsWith(Vocabulary.LEGACY_POPULATION_TYPE_SUFFIX)) {
      prefix = DC_POP_PREFIX;
    } else if (schemaType.endsWith(Vocabulary.LEGACY_OBSERVATION_TYPE_SUFFIX)) {
      prefix = DC_OBS_PREFIX;
    } else if (TYPES_USING_SHORT_ID.contains(schemaType)) {
      throw new UnsupportedOperationException(
          "Opaque short ID for type "
              + schemaType
              + " is "
              + "unsupported! Please use the DC prod tooling!");
    } else {
      prefix = DC_NAMESPACE;
    }
    long fp = farmHash64Utf8(serializedPropVals, scratch);
    return encodePrefixedLongId(prefix, fp, scratch);
  }

  private static long farmHash64Utf8(String input, Scratch scratch) {
    int len = input.length();
    if (len <= MAX_REUSABLE_BUF_LEN) {
      byte[] buf = scratch.utf8Buf;
      if (buf.length < len) {
        buf = new byte[Math.min(MAX_REUSABLE_BUF_LEN, Math.max(len, buf.length * 2))];
        scratch.utf8Buf = buf;
      }
      boolean ascii = true;
      for (int i = 0; i < len; i++) {
        char c = input.charAt(i);
        if (c > 0x7F) {
          ascii = false;
          break;
        }
        buf[i] = (byte) c;
      }
      if (ascii) {
        return Hashing.farmHashFingerprint64().hashBytes(buf, 0, len).asLong();
      }
    }
    return Hashing.farmHashFingerprint64().hashString(input, Charsets.UTF_8).asLong();
  }

  // Performs base32 encoding and returns the end offset in idBuf.
  private static int base32Encode(char[] idBuf, int offset, long id) {
    int i = offset;
    int limit = offset + MAX_LONG_ID_LEN;
    for (; i < limit; ++i) {
      idBuf[i] = DCID_BASE32_MAP[(int) (id & 0x1fL)];
      // NOTE: It is important that this is a logical right shift (>>>) without sign extension.
      id >>>= MAX_NUM_BITS;
      if (id == 0L) {
        return i + 1;
      }
    }
    throw new ArithmeticException(
        "Unexpected base32Encoding error: '"
            + new String(idBuf, offset, MAX_LONG_ID_LEN)
            + "' : "
            + (i - offset));
  }

  private static String encodePrefixedLongId(String prefix, long fp, Scratch scratch) {
    char[] buf = scratch.idBuf;
    int prefixLen = prefix.length();
    prefix.getChars(0, prefixLen, buf, 0);
    int end = base32Encode(buf, prefixLen, fp);
    return new String(buf, 0, end);
  }
}
