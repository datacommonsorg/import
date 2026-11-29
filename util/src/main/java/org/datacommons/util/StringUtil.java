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

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.util.JsonFormat;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.apache.commons.text.StringEscapeUtils;

// Common set of utils to handle strings
public class StringUtil {
  private static final String PAT_YYYY = "yyyy";
  private static final String PAT_YYYY_M = "yyyy-M";
  private static final String PAT_YYYY_M_D = "yyyy-M-d";
  private static final String PAT_YYYYMM = "yyyyMM";
  private static final String PAT_YYYYMMDD = "yyyyMMdd";
  private static final String PAT_YYYY_MM_DD_T_HH_MM = "yyyy-MM-dd'T'HH:mm";
  private static final String PAT_YYYY_MM_DD_T_HH_MM_SS = "yyyy-MM-dd'T'HH:mm:ss";
  private static final String PAT_YYYY_MM_DD_T_HH_MM_SS_SSS = "yyyy-MM-dd'T'HH:mm:ss.SSS";
  private static final String PAT_YYYY_MM_DD_T_HH_MM_SS_SSSXXX = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX";
  private static final String EXTRA_PAT_5 = "^\\d{5}$";
  private static final String EXTRA_PAT_7 = "^\\d{7}$";

  // Precompiled DateTimeFormatters for exact validation fallback and LocalDateTime parsing.
  private static final DateTimeFormatter FMT_YYYY_MM_DD_T_HH_MM =
      DateTimeFormatter.ofPattern(PAT_YYYY_MM_DD_T_HH_MM, Locale.ENGLISH);
  private static final DateTimeFormatter FMT_YYYY_MM_DD_T_HH_MM_SS =
      DateTimeFormatter.ofPattern(PAT_YYYY_MM_DD_T_HH_MM_SS, Locale.ENGLISH);
  private static final DateTimeFormatter FMT_YYYY_MM_DD_T_HH_MM_SS_SSS =
      DateTimeFormatter.ofPattern(PAT_YYYY_MM_DD_T_HH_MM_SS_SSS, Locale.ENGLISH);
  private static final DateTimeFormatter FMT_YYYY_MM_DD_T_HH_MM_SS_SSSXXX =
      DateTimeFormatter.ofPattern(PAT_YYYY_MM_DD_T_HH_MM_SS_SSSXXX, Locale.ENGLISH);

  private static final DateTimeFormatter LDT_FMT_YYYY = buildDefaultingFormatter(PAT_YYYY);
  private static final DateTimeFormatter LDT_FMT_YYYY_M = buildDefaultingFormatter(PAT_YYYY_M);
  private static final DateTimeFormatter LDT_FMT_YYYY_M_D = buildDefaultingFormatter(PAT_YYYY_M_D);
  private static final DateTimeFormatter LDT_FMT_YYYYMM = buildDefaultingFormatter(PAT_YYYYMM);
  private static final DateTimeFormatter LDT_FMT_YYYYMMDD = buildDefaultingFormatter(PAT_YYYYMMDD);
  private static final DateTimeFormatter LDT_FMT_YYYY_MM_DD_T_HH_MM =
      buildDefaultingFormatter(PAT_YYYY_MM_DD_T_HH_MM);
  private static final DateTimeFormatter LDT_FMT_YYYY_MM_DD_T_HH_MM_SS =
      buildDefaultingFormatter(PAT_YYYY_MM_DD_T_HH_MM_SS);
  private static final DateTimeFormatter LDT_FMT_YYYY_MM_DD_T_HH_MM_SS_SSS =
      buildDefaultingFormatter(PAT_YYYY_MM_DD_T_HH_MM_SS_SSS);
  private static final DateTimeFormatter LDT_FMT_YYYY_MM_DD_T_HH_MM_SS_SSSXXX =
      buildDefaultingFormatter(PAT_YYYY_MM_DD_T_HH_MM_SS_SSSXXX);

  private static final Set<String> VALID_DATE_TEMPLATES =
      Set.of(
          PAT_YYYY,
          PAT_YYYY_M,
          PAT_YYYY_M_D,
          PAT_YYYYMM,
          PAT_YYYYMMDD,
          PAT_YYYY_MM_DD_T_HH_MM,
          PAT_YYYY_MM_DD_T_HH_MM_SS,
          PAT_YYYY_MM_DD_T_HH_MM_SS_SSS,
          PAT_YYYY_MM_DD_T_HH_MM_SS_SSSXXX);

  private static DateTimeFormatter buildDefaultingFormatter(String pattern) {
    return new DateTimeFormatterBuilder()
        .appendPattern(pattern)
        .parseDefaulting(ChronoField.DAY_OF_MONTH, 1)
        .parseDefaulting(ChronoField.MONTH_OF_YEAR, 1)
        .parseDefaulting(ChronoField.HOUR_OF_DAY, 0)
        .toFormatter(Locale.ENGLISH);
  }

  // Splits a line using the given delimiter and places the columns into "columns". Delimiters
  // within an expression (within a pair of expressionSymbol). Characters can be escaped, but those
  // characters will be replicated in the output columns rather than being consumed (ie. using \" to
  // escape a double quote would pass this unchanged).
  public static boolean SplitStructuredLineWithEscapes(
      String line, char delimiter, char expressionSymbol, List<String> columns) {
    boolean inExpression = false;
    int startIdx = 0;
    boolean inEscape = false;
    for (int i = 0; i < line.length(); i++) {
      char c = line.charAt(i);
      if (inEscape) {
        // c is an escaped character so don't handle specially below
        inEscape = false;
      } else if (c == '\\') {
        // next character is going to be an escaped character
        inEscape = true;
      } else if (!inExpression && c == delimiter) {
        // delimiter outside of expression, so split line here
        columns.add(line.substring(startIdx, i));
        startIdx = i + 1;
      } else if (c == expressionSymbol) {
        // If we're in an expression, close the expression. If we're not in an expression,
        // open a new expression.
        inExpression = !inExpression;
      }
    }
    columns.add(line.substring(startIdx));
    // all opened expressions must be closed.
    return !inExpression;
  }

  public static boolean isAscii(String val) {
    for (int i = 0, len = val.length(); i < len; i++) {
      if (val.charAt(i) > 0x7F) {
        return false;
      }
    }
    return true;
  }

  public static boolean isNumber(String val) {
    int end = val.length();
    if (end == 0) {
      return false;
    }
    int start = 0;
    while (start < end && val.charAt(start) <= ' ') {
      start++;
    }
    while (end > start && val.charAt(end - 1) <= ' ') {
      end--;
    }
    if (start == end) {
      return false;
    }

    int i = start;
    char c = val.charAt(i);
    if (c == '+' || c == '-') {
      i++;
      if (i == end) {
        return false;
      }
      c = val.charAt(i);
    }

    if (c > 0x7F) {
      return isNumberSlow(val);
    }

    // Handle NaN and Infinity (case-sensitive, matching Double.parseDouble).
    if (c == 'N') {
      return (end - i) == 3 && val.charAt(i + 1) == 'a' && val.charAt(i + 2) == 'N';
    }
    if (c == 'I') {
      return (end - i) == 8 && val.regionMatches(i, "Infinity", 0, 8);
    }

    // Handle hex floating-point literals: 0x...p... / 0X...P...
    if (c == '0' && i + 1 < end) {
      char c1 = val.charAt(i + 1);
      if (c1 == 'x' || c1 == 'X') {
        return isAsciiHexFloat(val, i + 2, end);
      }
    }

    boolean hasDigits = false;
    while (i < end) {
      c = val.charAt(i);
      if (c >= '0' && c <= '9') {
        hasDigits = true;
        i++;
      } else {
        break;
      }
    }

    if (i < end && val.charAt(i) == '.') {
      i++;
      while (i < end) {
        c = val.charAt(i);
        if (c >= '0' && c <= '9') {
          hasDigits = true;
          i++;
        } else {
          break;
        }
      }
    }

    if (!hasDigits) {
      if (i < end && val.charAt(i) > 0x7F) {
        return isNumberSlow(val);
      }
      return false;
    }

    if (i < end) {
      c = val.charAt(i);
      if (c == 'e' || c == 'E') {
        i++;
        if (i == end) {
          return false;
        }
        c = val.charAt(i);
        if (c == '+' || c == '-') {
          i++;
          if (i == end) {
            return false;
          }
        }
        boolean hasExpDigits = false;
        while (i < end) {
          c = val.charAt(i);
          if (c >= '0' && c <= '9') {
            hasExpDigits = true;
            i++;
          } else {
            break;
          }
        }
        if (!hasExpDigits) {
          return false;
        }
      }
    }

    if (i < end) {
      c = val.charAt(i);
      if (c > 0x7F) {
        return isNumberSlow(val);
      }
      if ((c == 'f' || c == 'F' || c == 'd' || c == 'D') && i + 1 == end) {
        return true;
      }
      return false;
    }
    return true;
  }

  private static boolean isAsciiHexFloat(String val, int i, int end) {
    boolean hasHexDigits = false;
    while (i < end) {
      char c = val.charAt(i);
      if (isHexDigit(c)) {
        hasHexDigits = true;
        i++;
      } else {
        break;
      }
    }
    if (i < end && val.charAt(i) == '.') {
      i++;
      while (i < end) {
        char c = val.charAt(i);
        if (isHexDigit(c)) {
          hasHexDigits = true;
          i++;
        } else {
          break;
        }
      }
    }
    if (!hasHexDigits || i >= end) {
      return false;
    }
    char c = val.charAt(i);
    if (c != 'p' && c != 'P') {
      return false;
    }
    i++;
    if (i == end) {
      return false;
    }
    c = val.charAt(i);
    if (c == '+' || c == '-') {
      i++;
      if (i == end) {
        return false;
      }
    }
    boolean hasExpDigits = false;
    while (i < end) {
      c = val.charAt(i);
      if (c >= '0' && c <= '9') {
        hasExpDigits = true;
        i++;
      } else {
        break;
      }
    }
    if (!hasExpDigits) {
      return false;
    }
    if (i < end) {
      c = val.charAt(i);
      return (c == 'f' || c == 'F' || c == 'd' || c == 'D') && i + 1 == end;
    }
    return true;
  }

  private static boolean isHexDigit(char c) {
    return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
  }

  private static boolean isNumberSlow(String val) {
    try {
      Long.parseLong(val);
      return true;
    } catch (NumberFormatException e) {
    }
    try {
      Long.parseUnsignedLong(val);
      return true;
    } catch (NumberFormatException e) {
    }
    try {
      Double.parseDouble(val);
      return true;
    } catch (NumberFormatException e) {
    }
    return false;
  }

  public static boolean isBool(String val) {
    int len = val.length();
    if (len == 1) {
      char c = val.charAt(0);
      return c == '0' || c == '1';
    }
    if (len == 4) {
      return (val.charAt(0) | 0x20) == 't'
          && (val.charAt(1) | 0x20) == 'r'
          && (val.charAt(2) | 0x20) == 'u'
          && (val.charAt(3) | 0x20) == 'e';
    }
    if (len == 5) {
      return (val.charAt(0) | 0x20) == 'f'
          && (val.charAt(1) | 0x20) == 'a'
          && (val.charAt(2) | 0x20) == 'l'
          && (val.charAt(3) | 0x20) == 's'
          && (val.charAt(4) | 0x20) == 'e';
    }
    return false;
  }

  public static String getValidISO8601DatePattern(String dateValue) {
    int len = dateValue.length();
    switch (len) {
      case 4:
        return parseAsciiDigits(dateValue, 0, 4) >= 1 ? PAT_YYYY : "";
      case 5:
        return allAsciiDigits(dateValue, 0, 5) ? EXTRA_PAT_5 : "";
      case 6:
        if (dateValue.charAt(4) == '-') {
          // Without DAY_OF_MONTH, DateTimeFormatter.parse() resolves YEAR_OF_ERA (>= 1)
          // without range-checking MONTH_OF_YEAR; accept any single ASCII digit for M.
          int y = parseAsciiDigits(dateValue, 0, 4);
          int m = parseAsciiDigits(dateValue, 5, 1);
          return (y >= 1 && m >= 0) ? PAT_YYYY_M : "";
        } else {
          int y = parseAsciiDigits(dateValue, 0, 4);
          int m = parseAsciiDigits(dateValue, 4, 2);
          return (y >= 1 && m >= 0) ? PAT_YYYYMM : "";
        }
      case 7:
        if (dateValue.charAt(4) == '-') {
          int y = parseAsciiDigits(dateValue, 0, 4);
          int m = parseAsciiDigits(dateValue, 5, 2);
          return (y >= 1 && m >= 0) ? PAT_YYYY_M : "";
        } else {
          return allAsciiDigits(dateValue, 0, 7) ? EXTRA_PAT_7 : "";
        }
      case 8:
        if (dateValue.charAt(4) == '-') {
          if (dateValue.charAt(6) != '-') {
            return "";
          }
          int y = parseAsciiDigits(dateValue, 0, 4);
          int m = parseAsciiDigits(dateValue, 5, 1);
          int d = parseAsciiDigits(dateValue, 7, 1);
          return (y >= 1 && m >= 1 && d >= 1) ? PAT_YYYY_M_D : "";
        } else {
          int y = parseAsciiDigits(dateValue, 0, 4);
          int m = parseAsciiDigits(dateValue, 4, 2);
          int d = parseAsciiDigits(dateValue, 6, 2);
          return (y >= 1 && m >= 1 && m <= 12 && d >= 1 && d <= 31) ? PAT_YYYYMMDD : "";
        }
      case 9:
        if (dateValue.charAt(4) != '-') {
          return "";
        }
        int y9 = parseAsciiDigits(dateValue, 0, 4);
        if (y9 < 1) {
          return "";
        }
        if (dateValue.charAt(6) == '-') {
          int m = parseAsciiDigits(dateValue, 5, 1);
          int d = parseAsciiDigits(dateValue, 7, 2);
          return (m >= 1 && d >= 1 && d <= 31) ? PAT_YYYY_M_D : "";
        } else if (dateValue.charAt(7) == '-') {
          int m = parseAsciiDigits(dateValue, 5, 2);
          int d = parseAsciiDigits(dateValue, 8, 1);
          return (m >= 1 && m <= 12 && d >= 1) ? PAT_YYYY_M_D : "";
        }
        return "";
      case 10:
        if (dateValue.charAt(4) != '-' || dateValue.charAt(7) != '-') {
          return "";
        }
        int y10 = parseAsciiDigits(dateValue, 0, 4);
        int m10 = parseAsciiDigits(dateValue, 5, 2);
        int d10 = parseAsciiDigits(dateValue, 8, 2);
        return (y10 >= 1 && m10 >= 1 && m10 <= 12 && d10 >= 1 && d10 <= 31) ? PAT_YYYY_M_D : "";
      case 16:
        return isValidDateTimePrefix(dateValue, FMT_YYYY_MM_DD_T_HH_MM, false, false, false)
            ? PAT_YYYY_MM_DD_T_HH_MM
            : "";
      case 19:
        return isValidDateTimePrefix(dateValue, FMT_YYYY_MM_DD_T_HH_MM_SS, true, false, false)
            ? PAT_YYYY_MM_DD_T_HH_MM_SS
            : "";
      case 23:
        return isValidDateTimePrefix(dateValue, FMT_YYYY_MM_DD_T_HH_MM_SS_SSS, true, true, false)
            ? PAT_YYYY_MM_DD_T_HH_MM_SS_SSS
            : "";
      case 29:
        return isValidDateTimePrefix(dateValue, FMT_YYYY_MM_DD_T_HH_MM_SS_SSSXXX, true, true, true)
            ? PAT_YYYY_MM_DD_T_HH_MM_SS_SSSXXX
            : "";
      default:
        return "";
    }
  }

  private static boolean isValidDateTimePrefix(
      String s, DateTimeFormatter fallbackFmt, boolean hasSec, boolean hasMs, boolean hasOffset) {
    if (s.charAt(4) != '-' || s.charAt(7) != '-' || s.charAt(10) != 'T' || s.charAt(13) != ':') {
      return false;
    }
    int y = parseAsciiDigits(s, 0, 4);
    int m = parseAsciiDigits(s, 5, 2);
    int d = parseAsciiDigits(s, 8, 2);
    int hh = parseAsciiDigits(s, 11, 2);
    int mm = parseAsciiDigits(s, 14, 2);
    if (y < 1 || m < 1 || m > 12 || d < 1 || d > 31 || hh < 0 || hh > 24 || mm < 0 || mm > 59) {
      return false;
    }
    if (hasSec) {
      if (s.charAt(16) != ':') {
        return false;
      }
      int ss = parseAsciiDigits(s, 17, 2);
      if (ss < 0 || ss > 59) {
        return false;
      }
    }
    if (hasMs) {
      if (s.charAt(19) != '.') {
        return false;
      }
      if (parseAsciiDigits(s, 20, 3) < 0) {
        return false;
      }
    }
    if (hasOffset) {
      char sign = s.charAt(23);
      if ((sign != '+' && sign != '-') || s.charAt(26) != ':') {
        return false;
      }
      int offH = parseAsciiDigits(s, 24, 2);
      int offM = parseAsciiDigits(s, 27, 2);
      if (offH < 0 || offH > 18 || offM < 0 || offM > 59 || offH * 60 + offM > 18 * 60) {
        return false;
      }
    }
    if (hh == 24) {
      return tryParse(fallbackFmt, s);
    }
    return true;
  }

  private static boolean tryParse(DateTimeFormatter fmt, String s) {
    try {
      fmt.parse(s);
      return true;
    } catch (DateTimeParseException ex) {
      return false;
    }
  }

  private static int parseAsciiDigits(String s, int start, int count) {
    int val = 0;
    for (int i = start, end = start + count; i < end; i++) {
      int d = s.charAt(i) - '0';
      if (d < 0 || d > 9) {
        return -1;
      }
      val = val * 10 + d;
    }
    return val;
  }

  private static boolean allAsciiDigits(String s, int start, int count) {
    for (int i = start, end = start + count; i < end; i++) {
      char c = s.charAt(i);
      if (c < '0' || c > '9') {
        return false;
      }
    }
    return true;
  }

  public static LocalDateTime getValidISO8601Date(String dateValue) {
    // TODO: handle the extra date patterns
    DateTimeFormatter fmt;
    switch (dateValue.length()) {
      case 4:
        fmt = LDT_FMT_YYYY;
        break;
      case 6:
        fmt = dateValue.charAt(4) == '-' ? LDT_FMT_YYYY_M : LDT_FMT_YYYYMM;
        break;
      case 7:
        fmt = LDT_FMT_YYYY_M;
        break;
      case 8:
        fmt = dateValue.charAt(4) == '-' ? LDT_FMT_YYYY_M_D : LDT_FMT_YYYYMMDD;
        break;
      case 9:
      case 10:
        fmt = LDT_FMT_YYYY_M_D;
        break;
      case 16:
        fmt = LDT_FMT_YYYY_MM_DD_T_HH_MM;
        break;
      case 19:
        fmt = LDT_FMT_YYYY_MM_DD_T_HH_MM_SS;
        break;
      case 23:
        fmt = LDT_FMT_YYYY_MM_DD_T_HH_MM_SS_SSS;
        break;
      case 29:
        fmt = LDT_FMT_YYYY_MM_DD_T_HH_MM_SS_SSSXXX;
        break;
      default:
        return null;
    }
    try {
      return LocalDateTime.parse(dateValue, fmt);
    } catch (DateTimeParseException ex) {
      return null;
    }
  }

  public static String getValidISO8601DateTemplate(String datePattern) {
    return VALID_DATE_TEMPLATES.contains(datePattern) ? datePattern : "";
  }

  // Splits a string using the delimiter character. A field is not split if the delimiter is within
  // a pair of double
  // quotes. If "includeEmpty" is true, then empty field is included.
  //
  // For example "1,2,3" will be split into ["1","2","3"] but "'1,234',5" will be
  // split into ["1,234", "5"].
  public static final class SplitAndStripArg {
    public char delimiter = ',';
    public boolean includeEmpty = false;
    public boolean stripEnclosingQuotes = true;
    public boolean stripEscapesBeforeQuotes = false;
  }

  // NOTE: We do not strip enclosing quotes in this function.
  public static List<String> splitAndStripWithQuoteEscape(
      String orig, SplitAndStripArg arg, LogCb logCb) throws AssertionError {
    int len = orig.length();
    boolean simple = true;
    for (int i = 0; i < len; i++) {
      char c = orig.charAt(i);
      if (c == '\n') {
        if (logCb != null) {
          logCb.logError("StrSplit_MultiToken", "Found a new-line in value");
        }
        return new ArrayList<>(0);
      }
      if (c == arg.delimiter || c == '"' || c == '\\') {
        simple = false;
      }
    }
    if (simple) {
      String ss = orig.trim();
      if (arg.includeEmpty || !ss.isEmpty()) {
        List<String> results = new ArrayList<>(1);
        results.add(ss);
        return results;
      }
      if (logCb != null) {
        logCb.logError("StrSplit_EmptyToken", "Empty value found");
      }
      return new ArrayList<>(0);
    }

    List<String> results = new ArrayList<>();
    List<String> parts = new ArrayList<>();
    if (!SplitStructuredLineWithEscapes(orig, arg.delimiter, '"', parts)) {
      if (logCb != null) {
        logCb.logError(
            "StrSplit_BadQuotesInToken", "Found token with incorrectly double-quoted value");
      }
      return results;
    }
    for (String s : parts) {
      String ss = arg.stripEnclosingQuotes ? stripEnclosingQuotePair(s.trim()) : s.trim();
      // After stripping whitespace some terms could become empty.
      if (arg.includeEmpty || !ss.isEmpty()) {
        if (arg.stripEscapesBeforeQuotes) {
          // replace instances of \" with just "
          results.add(ss.replace("\\\"", "\""));
        } else {
          results.add(ss);
        }
      }
    }
    if (results.isEmpty()) {
      if (logCb != null) {
        logCb.logError("StrSplit_EmptyToken", "Empty value found");
      }
      return results;
    }
    return results;
  }

  public static String stripEnclosingQuotePair(String val) {
    if (val.length() > 1) {
      if (val.charAt(0) == '"' && val.charAt(val.length() - 1) == '"') {
        return val.length() == 2 ? "" : val.substring(1, val.length() - 1);
      }
    }
    return val;
  }

  public static String msgToJson(Message msg) throws InvalidProtocolBufferException {
    // Without the un-escaping something like 'Node' shows up as \u0027Node\u0027
    return StringEscapeUtils.unescapeJson(JsonFormat.printer().print(msg));
  }
}
