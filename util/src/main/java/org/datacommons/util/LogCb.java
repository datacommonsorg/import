package org.datacommons.util;

import org.datacommons.proto.Debug;
import org.datacommons.proto.Mcf;

// A class to hold information for logging errors or warnings
public class LogCb {
  public static final String VALUE_KEY = "value";
  public static final String PREF_KEY = "property-ref";
  public static final String VREF_KEY = "value-ref";
  public static final String COLUMN_KEY = "column";
  public static final String PROP_KEY = "property";
  public static final String SUB_KEY = "subject";
  public static final String PRED_KEY = "predicate";
  public static final String OBJ_KEY = "object";
  public static final String NODE_KEY = "node";

  private static final int BIT_VALUE = 1 << 0;
  private static final int BIT_PREF = 1 << 1;
  private static final int BIT_VREF = 1 << 2;
  private static final int BIT_COLUMN = 1 << 3;
  private static final int BIT_PROP = 1 << 4;
  private static final int BIT_SUB = 1 << 5;
  private static final int BIT_PRED = 1 << 6;
  private static final int BIT_OBJ = 1 << 7;
  private static final int BIT_NODE = 1 << 8;
  private static final int BIT_OTHER = 1 << 9;

  private final LogWrapper logCtx;
  private final Debug.Log.Level logLevel;
  private Mcf.McfGraph.PropertyValues node; // Optional
  private long lineNum;
  private String fileName;
  // Inline detail fields in display order to avoid allocating a HashMap per LogCb.
  private int presentMask = 0;
  private String valueDetail;
  private String prefDetail;
  private String vrefDetail;
  private String columnDetail;
  private String propDetail;
  private String subDetail;
  private String predDetail;
  private String objDetail;
  private String nodeDetail;
  private String counter_prefix = "";
  private String counter_suffix = "";

  public LogCb(LogWrapper logCtx, Debug.Log.Level logLevel, String fileName, long lineNum) {
    this.logCtx = logCtx;
    this.logLevel = logLevel;
    this.fileName = fileName;
    this.lineNum = lineNum;
  }

  public LogCb(LogWrapper logCtx, Debug.Log.Level logLevel, Mcf.McfGraph.PropertyValues node) {
    this.logCtx = logCtx;
    this.logLevel = logLevel;
    this.node = node;
  }

  public org.datacommons.util.LogCb setDetail(String key, String val) {
    if (key == null) {
      presentMask |= BIT_OTHER;
      return this;
    }
    switch (key) {
      case VALUE_KEY:
        valueDetail = val;
        presentMask |= BIT_VALUE;
        break;
      case PREF_KEY:
        prefDetail = val;
        presentMask |= BIT_PREF;
        break;
      case VREF_KEY:
        vrefDetail = val;
        presentMask |= BIT_VREF;
        break;
      case COLUMN_KEY:
        columnDetail = val;
        presentMask |= BIT_COLUMN;
        break;
      case PROP_KEY:
        propDetail = val;
        presentMask |= BIT_PROP;
        break;
      case SUB_KEY:
        subDetail = val;
        presentMask |= BIT_SUB;
        break;
      case PRED_KEY:
        predDetail = val;
        presentMask |= BIT_PRED;
        break;
      case OBJ_KEY:
        objDetail = val;
        presentMask |= BIT_OBJ;
        break;
      case NODE_KEY:
        nodeDetail = val;
        presentMask |= BIT_NODE;
        break;
      default:
        presentMask |= BIT_OTHER;
        break;
    }
    return this;
  }

  public org.datacommons.util.LogCb setCounterPrefix(String prefix) {
    counter_prefix = prefix;
    return this;
  }

  public org.datacommons.util.LogCb setCounterSuffix(String suffix) {
    counter_suffix = suffix;
    return this;
  }

  public void logError(String counter, String problemMessage) {
    if (!counter_prefix.isEmpty()) {
      counter = counter_prefix + "_" + counter;
    }
    if (!counter_suffix.isEmpty()) {
      counter = counter + "_" + counter_suffix;
    }
    String finalMessage = getFinalMessage(problemMessage);
    if (node != null) {
      logCtx.addEntry(logLevel, counter, finalMessage, node.getLocationsList());
    } else {
      logCtx.addEntry(logLevel, counter, finalMessage, fileName, lineNum);
    }
  }

  private String getFinalMessage(String problemMessage) {
    if (presentMask == 0) return problemMessage;

    StringBuilder message = new StringBuilder(problemMessage.length() + 64);
    message.append(problemMessage).append(" :: ");
    boolean isFirstDetail = true;
    if ((presentMask & BIT_VALUE) != 0) {
      isFirstDetail = appendDetail(message, VALUE_KEY, valueDetail, isFirstDetail);
    }
    if ((presentMask & BIT_PREF) != 0) {
      isFirstDetail = appendDetail(message, PREF_KEY, prefDetail, isFirstDetail);
    }
    if ((presentMask & BIT_VREF) != 0) {
      isFirstDetail = appendDetail(message, VREF_KEY, vrefDetail, isFirstDetail);
    }
    if ((presentMask & BIT_COLUMN) != 0) {
      isFirstDetail = appendDetail(message, COLUMN_KEY, columnDetail, isFirstDetail);
    }
    if ((presentMask & BIT_PROP) != 0) {
      isFirstDetail = appendDetail(message, PROP_KEY, propDetail, isFirstDetail);
    }
    if ((presentMask & BIT_SUB) != 0) {
      isFirstDetail = appendDetail(message, SUB_KEY, subDetail, isFirstDetail);
    }
    if ((presentMask & BIT_PRED) != 0) {
      isFirstDetail = appendDetail(message, PRED_KEY, predDetail, isFirstDetail);
    }
    if ((presentMask & BIT_OBJ) != 0) {
      isFirstDetail = appendDetail(message, OBJ_KEY, objDetail, isFirstDetail);
    }
    if ((presentMask & BIT_NODE) != 0) {
      appendDetail(message, NODE_KEY, nodeDetail, isFirstDetail);
    }
    return message.toString();
  }

  private static boolean appendDetail(
      StringBuilder message, String key, String value, boolean isFirstDetail) {
    if (!isFirstDetail) {
      message.append(", ");
    }
    message.append(key).append(": '").append(value).append("'");
    return false;
  }
}
