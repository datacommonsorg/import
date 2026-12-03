package org.datacommons.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import com.google.common.base.Charsets;
import com.google.common.hash.Hashing;
import java.io.IOException;
import java.io.StringWriter;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.regex.Pattern;
import org.datacommons.proto.Debug;
import org.datacommons.proto.LogLocation;
import org.datacommons.proto.Mcf;
import org.junit.Test;

public class FastPathEquivalenceTest {

  private static final List<Map.Entry<String, Set<Integer>>> REF_DATE_PATTERNS =
      List.of(
          Map.entry("yyyy", Set.of(4)),
          Map.entry("yyyy-M", Set.of(6, 7)),
          Map.entry("yyyy-M-d", Set.of(8, 9, 10)),
          Map.entry("yyyyMM", Set.of(6)),
          Map.entry("yyyyMMdd", Set.of(8)),
          Map.entry("yyyy-MM-dd'T'HH:mm", Set.of(16)),
          Map.entry("yyyy-MM-dd'T'HH:mm:ss", Set.of(19)),
          Map.entry("yyyy-MM-dd'T'HH:mm:ss.SSS", Set.of(23)),
          Map.entry("yyyy-MM-dd'T'HH:mm:ss.SSSXXX", Set.of(29)));

  private static final List<String> REF_EXTRA_DATE_PATTERNS = List.of("^\\d{5}$", "^\\d{7}$");

  private static final Pattern REF_VALID_DCID = Pattern.compile("^[\\w&/%\\)\\(+\\-\\.:]+$");
  private static final Pattern REF_VALID_BIO_DCID =
      Pattern.compile("^[\\w&/%\\)\\(+\\-\\.'\\*><\\]\\[|:; ]+$");

  private static boolean refIsNumber(String val) {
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

  private static boolean refIsBool(String val) {
    String v = val.toLowerCase();
    return v.equals("true") || v.equals("1") || v.equals("false") || v.equals("0");
  }

  private static String refGetValidISO8601DatePattern(String dateValue) {
    for (Map.Entry<String, Set<Integer>> entry : REF_DATE_PATTERNS) {
      if (entry.getValue().contains(dateValue.length())) {
        String pattern = entry.getKey();
        try {
          DateTimeFormatter.ofPattern(pattern, Locale.ENGLISH).parse(dateValue);
          return pattern;
        } catch (DateTimeParseException ex) {
        }
      }
    }
    for (String pattern : REF_EXTRA_DATE_PATTERNS) {
      if (Pattern.matches(pattern, dateValue)) {
        return pattern;
      }
    }
    return "";
  }

  private static LocalDateTime refGetValidISO8601Date(String dateValue) {
    for (Map.Entry<String, Set<Integer>> entry : REF_DATE_PATTERNS) {
      if (entry.getValue().contains(dateValue.length())) {
        String pattern = entry.getKey();
        try {
          DateTimeFormatter dateFormat =
              new DateTimeFormatterBuilder()
                  .appendPattern(pattern)
                  .parseDefaulting(ChronoField.DAY_OF_MONTH, 1)
                  .parseDefaulting(ChronoField.MONTH_OF_YEAR, 1)
                  .parseDefaulting(ChronoField.HOUR_OF_DAY, 0)
                  .toFormatter(Locale.ENGLISH);
          return LocalDateTime.parse(dateValue, dateFormat);
        } catch (DateTimeParseException ex) {
        }
      }
    }
    return null;
  }

  @Test
  public void isNumberEquivalenceAndFuzz() {
    // Null throws NPE identically.
    try {
      StringUtil.isNumber(null);
      fail("Expected NullPointerException");
    } catch (NullPointerException expected) {
    }

    List<String> tricky =
        Arrays.asList(
            "",
            " ",
            "\t\r\n\u0000\u001f ",
            "+",
            "-",
            ".",
            "..",
            "+.",
            "-.",
            ".e0",
            "1e",
            "1e+",
            "1e-",
            "1e+0",
            "1e-0",
            "1E999999999999999999999999999999999",
            "1e-999999999999999999999999999999999",
            "1f",
            "1F",
            "1d",
            "1D",
            "1ff",
            "1fd",
            "1df",
            "1.f",
            ".1d",
            "1e1F",
            "1e-1D",
            ".f",
            ".d",
            "1_000",
            "+-1",
            "-+1",
            "+ 1",
            "- 1",
            "1 2",
            "NaN",
            "+NaN",
            "-NaN",
            "nan",
            "NAN",
            "NaNf",
            "NaNd",
            " NaN\t",
            "\u0000+NaN\u001f",
            "Infinity",
            "+Infinity",
            "-Infinity",
            "infinity",
            "INFINITY",
            "Inf",
            "Infinityf",
            "Infinityd",
            " -Infinity ",
            "\u0000Infinity\u0020",
            "\u001f-123.45e+6f\u0001",
            "0x1p0",
            "0X1P0",
            "0x1.0p0",
            "0x.1p0",
            "0x1.p0",
            "0x.p0",
            "0x1p+0",
            "0x1p-0",
            "0x1p0f",
            "0x1p0F",
            "0x1p0d",
            "0x1p0D",
            "0x1p0ff",
            "0x1p9999999999999999999999999",
            "0x1p-9999999999999999999999999",
            "0x0.0p0",
            "0x.0p0",
            "0x0.p0",
            "0x1.fffffffffffffp1023",
            "0x1p+2147483647",
            "0x1p+2147483648",
            "0x1p-2147483648",
            "0x1p-2147483649",
            "0x1p9223372036854775807",
            "0x1p9223372036854775808",
            "0x1p-9223372036854775808",
            "0x1p0\u0661",
            "0x\u0661p0",
            "-0xdead.beefP-10d",
            "+0XAB.CDp+42F",
            "0xdeadbeef",
            "0x",
            "0X",
            "0xp0",
            "0x1p",
            "0x1p+",
            "0x1p-",
            "0x1g0p0",
            "0x1.2.3p0",
            " 0x1.fp+3 ",
            Long.toString(Long.MIN_VALUE),
            Long.toString(Long.MAX_VALUE),
            "-9223372036854775809",
            "9223372036854775808",
            "18446744073709551615",
            "18446744073709551616",
            "+18446744073709551615",
            "-18446744073709551615",
            "000000000000000000000000000000000",
            "-0",
            "+0",
            "2022-06-01",
            "P1Y",
            "geoId/06",
            "true",
            "false",
            "\u0660",
            "\u0661\u0662\u0663",
            "+\u0661\u0662",
            "-\u0661\u0662",
            "1\u0662",
            "+1\u0662",
            "-1\u0662",
            "0\u0661",
            "00\u0661",
            "\u0661 ",
            " \u0661",
            "1\u0662 ",
            " 1\u0662",
            "1.\u0662",
            "1e\u0662",
            "0x1p\u0662",
            "99999999999999999999\u0661",
            "\u0966\u0967\u0968",
            "\uFF11\uFF12\uFF13",
            "\u00A0123",
            "123\u00A0",
            "123\u007F",
            "\u007F123",
            "\u0080",
            "1\u0080");
    for (String s : tricky) {
      assertEquals(
          "Mismatch for tricky input: " + escape(s), refIsNumber(s), StringUtil.isNumber(s));
    }

    // 60,000 seeded fuzz inputs mixing numeric syntax tokens, whitespace, hex, and Unicode digits.
    Random rng = new Random(0x5EED1234L);
    char[] alphabet =
        ("0123456789+-.,eEpPxXfFdDaAbBcCgG_ :/NaInfty\t\r\n\u0000\u001f\u007f\u00a0"
                + "\u0660\u0661\u0966\uFF10")
            .toCharArray();
    String[] tokens = {
      "",
      " ",
      "\t",
      "\u0000",
      "\u001f",
      "+",
      "-",
      "0",
      "1",
      "9",
      ".",
      "e",
      "E",
      "p",
      "P",
      "x",
      "X",
      "0x",
      "0X",
      "f",
      "F",
      "d",
      "D",
      "a",
      "B",
      "NaN",
      "Infinity",
      "inf",
      "\u0661",
      "\u00a0",
      "2020",
      "123",
      "999999999999999999999",
      "-"
    };

    for (int i = 0; i < 60_000; i++) {
      StringBuilder sb = new StringBuilder();
      if (i % 2 == 0) {
        int len = rng.nextInt(14);
        for (int j = 0; j < len; j++) {
          sb.append(alphabet[rng.nextInt(alphabet.length)]);
        }
      } else {
        int parts = 1 + rng.nextInt(7);
        for (int j = 0; j < parts; j++) {
          sb.append(tokens[rng.nextInt(tokens.length)]);
        }
      }
      String candidate = sb.toString();
      boolean expected = refIsNumber(candidate);
      boolean actual = StringUtil.isNumber(candidate);
      if (expected != actual) {
        fail(
            "isNumber mismatch at i="
                + i
                + " input="
                + escape(candidate)
                + " expected="
                + expected
                + " actual="
                + actual);
      }
    }
  }

  @Test
  public void isBoolExhaustiveEquivalence() {
    for (int c = 0; c <= 0xFFFF; c++) {
      String s = String.valueOf((char) c);
      assertEquals("Single char " + c, refIsBool(s), StringUtil.isBool(s));
    }
    // All case combinations of "true" and "false"
    for (int mask = 0; mask < 16; mask++) {
      char[] cs = "true".toCharArray();
      for (int b = 0; b < 4; b++) {
        if ((mask & (1 << b)) != 0) cs[b] = Character.toUpperCase(cs[b]);
      }
      String s = new String(cs);
      assertEquals(refIsBool(s), StringUtil.isBool(s));
    }
    for (int mask = 0; mask < 32; mask++) {
      char[] cs = "false".toCharArray();
      for (int b = 0; b < 5; b++) {
        if ((mask & (1 << b)) != 0) cs[b] = Character.toUpperCase(cs[b]);
      }
      String s = new String(cs);
      assertEquals(refIsBool(s), StringUtil.isBool(s));
    }
    List<String> tricky =
        List.of(
            "",
            " ",
            " true",
            "true ",
            "fal\u017fe",
            "FAL\u017fE",
            "00",
            "01",
            "10",
            "yes",
            "no",
            "tru\u0130",
            "truE!",
            "fals");
    for (String s : tricky) {
      assertEquals("isBool mismatch: " + escape(s), refIsBool(s), StringUtil.isBool(s));
    }
  }

  @Test
  public void isAsciiExhaustiveEquivalence() {
    var encoder = Charsets.US_ASCII.newEncoder();
    assertTrue(StringUtil.isAscii(""));
    for (int c = 0; c <= 0xFFFF; c++) {
      String s = String.valueOf((char) c);
      assertEquals("Char " + c, encoder.canEncode(s), StringUtil.isAscii(s));
    }
    assertTrue(StringUtil.isAscii("abc123_/:+-()."));
    assertFalse(StringUtil.isAscii("abc\u0080def"));
    assertFalse(StringUtil.isAscii("Plaçe"));
    assertFalse(StringUtil.isAscii("\uD83D\uDE00"));
  }

  @Test
  public void iso8601DatePatternAndParseEquivalence() {
    List<String> cases =
        Arrays.asList(
            "",
            "202",
            "0000",
            "0001",
            "2020",
            "9999",
            "-100",
            "+100",
            "202a",
            "00000",
            "20071",
            "2007a",
            "2020-0",
            "2020-1",
            "2020-9",
            "2020-00",
            "2020-01",
            "2020-12",
            "2020-13",
            "2020-99",
            "0000-01",
            "0000-1",
            "202000",
            "202001",
            "202012",
            "202013",
            "202099",
            "000001",
            "0000000",
            "2007101",
            "200710a",
            "2020-1-1",
            "2020-1-0",
            "2020-0-1",
            "2020-1-9",
            "2020-1-09",
            "2020-01-9",
            "2020-1-31",
            "2020-1-32",
            "2020-12-1",
            "2020-12-0",
            "2020-13-1",
            "2020-02-29",
            "2021-02-29",
            "2021-02-30",
            "2021-02-31",
            "2021-02-32",
            "2021-04-31",
            "2021-00-01",
            "2021-01-00",
            "0000-01-01",
            "20200229",
            "20210229",
            "20210231",
            "20210232",
            "20210001",
            "20210100",
            "00000101",
            "2020-11-09",
            "2020-11-09T00:00",
            "2020-11-09T23:59",
            "2020-11-09T24:00",
            "2020-11-09T24:01",
            "2020-11-09T25:00",
            "2020-11-09T12:60",
            "2020-11-09D22:00",
            "2020-11-09T00:00:00",
            "2020-11-09T23:59:59",
            "2020-11-09T24:00:00",
            "2020-11-09T24:00:01",
            "2020-11-09T23:59:60",
            "2020-11-09T00:00:00.000",
            "2020-11-09T23:59:59.999",
            "2020-11-09T24:00:00.000",
            "2020-11-09T24:00:00.001",
            "2020-11-09T12:34:56.789+00:00",
            "2020-11-09T12:34:56.789-00:00",
            "2020-11-09T12:34:56.789+05:30",
            "2020-11-09T12:34:56.789-08:00",
            "2020-11-09T12:34:56.789+18:00",
            "2020-11-09T12:34:56.789-18:00",
            "2020-11-09T12:34:56.789+18:01",
            "2020-11-09T12:34:56.789-18:01",
            "2020-11-09T12:34:56.789+19:00",
            "2020-11-09T12:34:56.789Z",
            "2020-11-09T24:00:00.000+05:30",
            "2020-11-09T24:00:00.000+18:00",
            "2020-11-09T24:00:00.000-18:00",
            "2020-11-09T24:00:00.000+18:01",
            "9999-12-31T24:00",
            "2021-02-31T12:00",
            "2021-04-31T12:00:00",
            "0000-01-01T00:00",
            "2021-02-29T12:34:56.789+00:00",
            "\u0662\u0660\u0662\u0660",
            "\u0662\u0660\u0662\u0660\u0661",
            "\u0662\u0660\u0662\u0660\u0661\u0660\u0661");

    for (String s : cases) {
      assertEquals(
          "Pattern mismatch for: " + escape(s),
          refGetValidISO8601DatePattern(s),
          StringUtil.getValidISO8601DatePattern(s));
      assertEquals(
          "LocalDateTime mismatch for: " + escape(s),
          refGetValidISO8601Date(s),
          StringUtil.getValidISO8601Date(s));
    }

    // Fuzz 10,000 date-like strings across all candidate lengths.
    Random rng = new Random(0xDA7E5EEDL);
    int[] targetLens = {4, 5, 6, 7, 8, 9, 10, 16, 19, 23, 29};
    char[] chars = "0123456789-T:+.Z \u0660a".toCharArray();
    for (int i = 0; i < 10_000; i++) {
      String candidate;
      if (i % 3 == 0) {
        int len = targetLens[rng.nextInt(targetLens.length)];
        StringBuilder sb = new StringBuilder(len);
        for (int j = 0; j < len; j++) {
          sb.append(chars[rng.nextInt(chars.length)]);
        }
        candidate = sb.toString();
      } else {
        int y = rng.nextInt(2500);
        int m = rng.nextInt(15);
        int d = rng.nextInt(35);
        int hh = rng.nextInt(26);
        int mm = rng.nextInt(62);
        int ss = rng.nextInt(62);
        int ms = rng.nextInt(1000);
        int mode = rng.nextInt(9);
        candidate =
            switch (mode) {
              case 0 -> String.format("%04d", y);
              case 1 -> String.format("%04d-%d", y, m);
              case 2 -> String.format("%04d-%02d", y, m);
              case 3 -> String.format("%04d-%d-%d", y, m, d);
              case 4 -> String.format("%04d-%02d-%02d", y, m, d);
              case 5 -> String.format("%04d%02d%02d", y, m, d);
              case 6 -> String.format("%04d-%02d-%02dT%02d:%02d", y, m, d, hh, mm);
              case 7 ->
                  String.format("%04d-%02d-%02dT%02d:%02d:%02d.%03d", y, m, d, hh, mm, ss, ms);
              default ->
                  String.format(
                      "%04d-%02d-%02dT%02d:%02d:%02d.%03d%s%02d:%02d",
                      y, m, d, hh, mm, ss, ms, rng.nextBoolean() ? "+" : "-", rng.nextInt(20), mm);
            };
      }
      assertEquals(
          "Pattern fuzz mismatch for: " + escape(candidate),
          refGetValidISO8601DatePattern(candidate),
          StringUtil.getValidISO8601DatePattern(candidate));
      assertEquals(
          "Date fuzz mismatch for: " + escape(candidate),
          refGetValidISO8601Date(candidate),
          StringUtil.getValidISO8601Date(candidate));
    }
  }

  @Test
  public void dcidCharTableEquivalence() {
    assertEquals(REF_VALID_DCID.matcher("").matches(), McfChecker.isValidDcid(""));
    assertEquals(REF_VALID_DCID.matcher("abc\n").matches(), McfChecker.isValidDcid("abc\n"));
    assertEquals(
        REF_VALID_BIO_DCID.matcher("bio/abc\n").matches(), McfChecker.isValidDcid("bio/abc\n"));
    for (int c = 0; c <= 0xFFFF; c++) {
      String s = String.valueOf((char) c);
      assertEquals(
          "Standard DCID char " + c,
          REF_VALID_DCID.matcher(s).matches(),
          McfChecker.isValidDcid(s));
      String bio = "bio/" + s;
      assertEquals(
          "Bio DCID char " + c,
          REF_VALID_BIO_DCID.matcher(bio).matches(),
          McfChecker.isValidDcid(bio));
    }
  }

  @Test
  public void mutatorZeroRebuildFastPath() throws IOException {
    String svobsMcf =
        "Node: SVObs1\n"
            + "typeOf: dcs:StatVarObservation\n"
            + "variableMeasured: dcid:Count_Person\n"
            + "observationAbout: dcid:geoId/06\n"
            + "observationDate: \"2020\"\n"
            + "value: 100\n";
    Mcf.McfGraph in = TestUtil.graphFromMcf(svobsMcf);
    LogWrapper lw = TestUtil.newLogCtx();
    assertFalse(McfMutator.needsMutation(in));
    Mcf.McfGraph out = McfMutator.mutate(in, lw, true, false);
    assertSame("Unchanged SVObs should return exact input reference", in, out);
    assertSame(
        "mutateIfNeeded should return exact input reference",
        in,
        McfMutator.mutateIfNeeded(in, lw, true, false));

    // StatVar MUST be mutated (not same reference).
    String svMcf =
        "Node: dcid:SV1\n"
            + "typeOf: dcs:StatisticalVariable\n"
            + "populationType: dcs:Person\n"
            + "measuredProperty: dcs:count\n"
            + "gender: dcs:Female\n";
    Mcf.McfGraph svIn = TestUtil.graphFromMcf(svMcf);
    assertTrue(McfMutator.needsMutation(svIn));
    Mcf.McfGraph svOut = McfMutator.mutate(svIn, lw, true, false);
    assertNotSame(svIn, svOut);
    assertEquals(
        List.of("gender"),
        McfUtil.getPropVals(svOut.getNodesOrThrow("dcid:SV1"), Vocabulary.CONSTRAINT_PROPS));

    // Complex value MUST be mutated.
    String cvMcf =
        "Node: N1\n" + "typeOf: dcs:Earthquake\n" + "location: [LatLong 37.3884812 -122.0834373]\n";
    Mcf.McfGraph cvIn = TestUtil.graphFromMcf(cvMcf);
    assertTrue(McfMutator.needsMutation(cvIn));
    Mcf.McfGraph cvOut = McfMutator.mutate(cvIn, lw, true, false);
    assertNotSame(cvIn, cvOut);
    assertEquals(2, cvOut.getNodesCount());

    // Missing typeOf MUST still log Mutator_MissingTypeOf.
    String noTypeMcf = "Node: N1\nname: \"Foo\"\n";
    Mcf.McfGraph noTypeIn = TestUtil.graphFromMcf(noTypeMcf);
    LogWrapper errLw = TestUtil.newLogCtx();
    assertTrue(McfMutator.needsMutation(noTypeIn));
    McfMutator.mutate(noTypeIn, errLw, true, false);
    assertEquals(1, TestUtil.getCounter(errLw.getLog(), "Mutator_MissingTypeOf"));
  }

  @Test
  public void checkPostMutateEquivalenceWithFullCheck() throws IOException, InterruptedException {
    String localSchema =
        "Node: dcid:Count_Person\n"
            + "typeOf: dcs:StatisticalVariable\n"
            + "populationType: dcs:Person\n"
            + "measuredProperty: dcs:count\n"
            + "statType: dcs:measuredValue\n\n"
            + "Node: dcid:geoId/06\n"
            + "typeOf: dcs:State\n\n"
            + "Node: dcid:typeOf\n"
            + "typeOf: dcs:Property\n\n"
            + "Node: dcid:variableMeasured\n"
            + "typeOf: dcs:Property\n\n"
            + "Node: dcid:observationAbout\n"
            + "typeOf: dcs:Property\n\n"
            + "Node: dcid:observationDate\n"
            + "typeOf: dcs:Property\n\n"
            + "Node: dcid:value\n"
            + "typeOf: dcs:Property\n\n"
            + "Node: dcid:measurementMethod\n"
            + "typeOf: dcs:Property\n\n"
            + "Node: dcid:CensusACS\n"
            + "typeOf: dcs:MeasurementMethodEnum\n";
    Mcf.McfGraph localGraph = TestUtil.graphFromMcf(localSchema);

    String[] testGraphs = {
      // Valid numeric SVObs
      "Node: N1\n"
          + "typeOf: dcs:StatVarObservation\n"
          + "variableMeasured: dcid:Count_Person\n"
          + "observationAbout: dcid:geoId/06\n"
          + "observationDate: \"2020\"\n"
          + "measurementMethod: dcid:dcAggregate/CensusACS\n"
          + "value: 42\n",
      // Valid text-valued SVObs (fails when allowNanSVObs=false)
      "Node: N2\n"
          + "typeOf: dcs:StatVarObservation\n"
          + "variableMeasured: dcid:Count_Person\n"
          + "observationAbout: dcid:geoId/06\n"
          + "observationDate: \"2020\"\n"
          + "value: \"DataSuppressed\"\n",
    };

    for (String mcf : testGraphs) {
      Mcf.McfGraph g = TestUtil.graphFromMcf(mcf);
      for (boolean checkObsAbout : new boolean[] {false, true}) {
        for (boolean allowNan : new boolean[] {false, true}) {
          LogWrapper fullLog = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
          ExistenceChecker fullEc = new ExistenceChecker(null, false, fullLog);
          fullEc.addLocalGraph(localGraph);
          boolean fullOk = McfChecker.check(g, fullEc, null, checkObsAbout, allowNan, fullLog);

          LogWrapper fastLog = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
          ExistenceChecker fastEc = new ExistenceChecker(null, false, fastLog);
          fastEc.addLocalGraph(localGraph);
          boolean fastOk =
              McfChecker.checkPostMutate(g, fastEc, null, checkObsAbout, allowNan, false, fastLog);

          assertEquals(fullOk, fastOk);
          assertEquals(
              fullLog.getLog().getLevelSummaryMap(), fastLog.getLog().getLevelSummaryMap());
          assertEquals(fullLog.getLog().getEntriesList(), fastLog.getLog().getEntriesList());
        }
      }
    }
  }

  @Test
  public void resolverFastPathAndMultiRoundEdgeCases() throws IOException {
    // 1. Single-node SVObs fast path preserves exact PV order (keyString then dcid last).
    String svobs =
        "Node: T/E1/1\n"
            + "typeOf: dcs:StatVarObservation\n"
            + "variableMeasured: dcid:Count_Person\n"
            + "observationAbout: dcid:geoId/06001\n"
            + "observationDate: \"2017-01\"\n"
            + "value: 1000\n";
    LogWrapper lw = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    McfResolver r1 = new McfResolver(TestUtil.graphFromMcf(svobs), false, null, lw);
    r1.resolve();
    assertEquals(0, r1.failedGraph().getNodesCount());
    Mcf.McfGraph res1 = r1.resolvedGraph();
    assertSame(
        "Repeated resolvedGraph() calls should return cached graph", res1, r1.resolvedGraph());
    List<String> keys = new ArrayList<>(res1.getNodesOrThrow("T/E1/1").getPvsMap().keySet());
    assertEquals(Vocabulary.KEY_STRING, keys.get(keys.size() - 2));
    assertEquals(Vocabulary.DCID, keys.get(keys.size() - 1));

    // 2. Single-node already having dcid returns exact input graph.
    String withDcid = "Node: P1\ntypeOf: dcs:City\ndcid: \"geoId/06\"\n";
    Mcf.McfGraph inWithDcid = TestUtil.graphFromMcf(withDcid);
    McfResolver r2 = new McfResolver(inWithDcid, false, null, lw);
    r2.resolve();
    assertSame(inWithDcid, r2.resolvedGraph());
    assertEquals(0, r2.failedGraph().getNodesCount());

    // 3. Cycle of local refs produces both Resolution_IrreplaceableLocalRef and
    // Resolution_UnassignableNodeDcid.
    String cycle =
        "Node: A\n"
            + "typeOf: dcs:StatisticalPopulation\n"
            + "populationType: schema:Person\n"
            + "location: l:B\n\n"
            + "Node: B\n"
            + "typeOf: dcs:StatisticalPopulation\n"
            + "populationType: schema:Person\n"
            + "location: l:A\n";
    LogWrapper cycleLog = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    McfResolver rCycle = new McfResolver(TestUtil.graphFromMcf(cycle), false, null, cycleLog);
    rCycle.resolve();
    assertEquals(0, rCycle.resolvedGraph().getNodesCount());
    assertEquals(2, rCycle.failedGraph().getNodesCount());
    assertEquals(2, TestUtil.getCounter(cycleLog.getLog(), "Resolution_IrreplaceableLocalRef"));
    assertEquals(2, TestUtil.getCounter(cycleLog.getLog(), "Resolution_UnassignableNodeDcid"));

    // 4. Multi-value PV with 2 local refs resolved in different rounds.
    String multiRef =
        "Node: Place1\n"
            + "dcid: \"geoId/06\"\n"
            + "typeOf: schema:State\n\n"
            + "Node: Pop1\n"
            + "typeOf: dcs:StatisticalPopulation\n"
            + "populationType: schema:Person\n"
            + "location: l:Place1\n\n"
            + "Node: Holder\n"
            + "dcid: \"holder/1\"\n"
            + "typeOf: schema:Thing\n"
            + "links: l:Place1, l:Pop1\n";
    LogWrapper multiLog = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    McfResolver rMulti = new McfResolver(TestUtil.graphFromMcf(multiRef), false, null, multiLog);
    rMulti.resolve();
    assertEquals(0, rMulti.failedGraph().getNodesCount());
    String popDcid =
        McfUtil.getPropVal(rMulti.resolvedGraph().getNodesOrThrow("Pop1"), Vocabulary.DCID);
    assertEquals(
        Set.of("geoId/06", popDcid),
        new HashSet<>(
            McfUtil.getPropVals(rMulti.resolvedGraph().getNodesOrThrow("Holder"), "links")));
  }

  @Test
  public void dcidGeneratorNonAsciiAndLongKeyString() {
    // Non-ASCII value must match Guava UTF-8 FarmHash64 bit-for-bit.
    Mcf.McfGraph.PropertyValues nonAsciiNode =
        Mcf.McfGraph.PropertyValues.newBuilder()
            .putPvs(
                Vocabulary.TYPE_OF,
                McfUtil.newValues(Mcf.ValueType.RESOLVED_REF, Vocabulary.STAT_VAR_OBSERVATION_TYPE))
            .putPvs(
                Vocabulary.OBSERVATION_ABOUT,
                McfUtil.newValues(Mcf.ValueType.RESOLVED_REF, "geoId/06"))
            .putPvs(
                Vocabulary.VARIABLE_MEASURED,
                McfUtil.newValues(Mcf.ValueType.RESOLVED_REF, "Count_Person"))
            .putPvs(Vocabulary.OBSERVATION_DATE, McfUtil.newValues(Mcf.ValueType.TEXT, "2020"))
            .putPvs(Vocabulary.VALUE, McfUtil.newValues(Mcf.ValueType.TEXT, "café_日本語_100"))
            .build();
    DcidGenerator.Result r = DcidGenerator.forStatVarObs("N", nonAsciiNode);
    long expectedFp =
        Hashing.farmHashFingerprint64().hashString(r.keyString, Charsets.UTF_8).asLong();
    assertTrue(r.dcid.startsWith("dc/o/"));
    assertEquals(refBase32("dc/o/", expectedFp), r.dcid);

    // Very long (> 8192) keyString should also match Guava UTF-8 FarmHash64 bit-for-bit.
    String longVal = "x".repeat(10_000);
    Mcf.McfGraph.PropertyValues longNode =
        nonAsciiNode.toBuilder()
            .putPvs(Vocabulary.VALUE, McfUtil.newValues(Mcf.ValueType.TEXT, longVal))
            .build();
    DcidGenerator.Result rLong = DcidGenerator.forStatVarObs("N", longNode);
    long expectedLongFp =
        Hashing.farmHashFingerprint64().hashString(rLong.keyString, Charsets.UTF_8).asLong();
    assertEquals(refBase32("dc/o/", expectedLongFp), rLong.dcid);
  }

  @Test
  public void streamingSerializeMcfGraphMatchesReference() throws IOException {
    Mcf.McfGraph.PropertyValues n1 =
        Mcf.McfGraph.PropertyValues.newBuilder()
            .setErrorMessage("Sample error")
            .addLocations(
                LogLocation.Location.newBuilder().setFile("a.csv").setLineNumber(42).build())
            .putPvs("typeOf", McfUtil.newValues(Mcf.ValueType.RESOLVED_REF, "StatVarObservation"))
            .putPvs("emptyNum", McfUtil.newValues(Mcf.ValueType.NUMBER, ""))
            .putPvs("emptyText", McfUtil.newValues(Mcf.ValueType.TEXT, ""))
            .putPvs("emptyRef", McfUtil.newValues(Mcf.ValueType.RESOLVED_REF, ""))
            .putPvs(
                "multi",
                Mcf.McfGraph.Values.newBuilder()
                    .addTypedValues(
                        Mcf.McfGraph.TypedValue.newBuilder()
                            .setType(Mcf.ValueType.NUMBER)
                            .setValue(""))
                    .addTypedValues(
                        Mcf.McfGraph.TypedValue.newBuilder()
                            .setType(Mcf.ValueType.TEXT)
                            .setValue("b"))
                    .addTypedValues(
                        Mcf.McfGraph.TypedValue.newBuilder()
                            .setType(Mcf.ValueType.RESOLVED_REF)
                            .setValue("a"))
                    .build())
            .build();
    Mcf.McfGraph graph =
        Mcf.McfGraph.newBuilder()
            .setType(Mcf.McfType.INSTANCE_MCF)
            .putNodes("NodeB", n1)
            .putNodes(
                "NodeA",
                Mcf.McfGraph.PropertyValues.newBuilder()
                    .putPvs("dcid", McfUtil.newValues(Mcf.ValueType.TEXT, "x"))
                    .build())
            .build();

    for (boolean sort : new boolean[] {false, true}) {
      String ref = refSerializeMcfGraph(graph, sort);
      assertEquals(ref, McfUtil.serializeMcfGraph(graph, sort));

      StringBuilder sb = new StringBuilder();
      McfUtil.serializeMcfGraph(graph, sb, sort);
      assertEquals(ref, sb.toString());

      StringWriter sw = new StringWriter();
      McfUtil.serializeMcfGraph(graph, sw, sort);
      assertEquals(ref, sw.toString());
    }
  }

  @Test
  public void mergeGraphsPreservesExactOrderAndDedup() throws IOException {
    Mcf.McfGraph g1 =
        Mcf.McfGraph.newBuilder()
            .setType(Mcf.McfType.INSTANCE_MCF)
            .putNodes(
                "N1",
                Mcf.McfGraph.PropertyValues.newBuilder()
                    .putPvs("p1", McfUtil.newValues(Mcf.ValueType.TEXT, "v1"))
                    .putPvs("p2", McfUtil.newValues(Mcf.ValueType.TEXT, "v2"))
                    .putPvs("p3", McfUtil.newValues(Mcf.ValueType.NUMBER, "3"))
                    .addLocations(
                        LogLocation.Location.newBuilder().setFile("f1").setLineNumber(1).build())
                    .build())
            .putNodes("EmptyNode", Mcf.McfGraph.PropertyValues.getDefaultInstance())
            .build();
    Mcf.McfGraph g2 =
        Mcf.McfGraph.newBuilder()
            .setType(Mcf.McfType.INSTANCE_MCF)
            .putNodes(
                "N1",
                Mcf.McfGraph.PropertyValues.newBuilder()
                    .putPvs("p1", McfUtil.newValues(Mcf.ValueType.TEXT, "v1"))
                    .putPvs("p2", McfUtil.newValues(Mcf.ValueType.TEXT, "v2b"))
                    .addLocations(
                        LogLocation.Location.newBuilder().setFile("f2").setLineNumber(2).build())
                    .build())
            .build();
    List<Mcf.McfGraph> list = List.of(g1, g2);
    Mcf.McfGraph actual = McfUtil.mergeGraphs(list);
    Mcf.McfGraph expected = refMergeGraphs(list);
    assertEquals(
        McfUtil.serializeMcfGraph(expected, false), McfUtil.serializeMcfGraph(actual, false));
    assertEquals(
        expected.getNodesOrThrow("N1").getLocationsList(),
        actual.getNodesOrThrow("N1").getLocationsList());
    assertFalse(actual.containsNodes("EmptyNode"));
  }

  @Test
  public void logCbInlineFieldsExactFormatting() {
    Debug.Log.Builder log = Debug.Log.newBuilder();
    LogWrapper lw = new LogWrapper(log);
    LogCb cb =
        new LogCb(lw, Debug.Log.Level.LEVEL_ERROR, "f.csv", 10)
            .setDetail(LogCb.NODE_KEY, "n1")
            .setDetail(LogCb.OBJ_KEY, "o1")
            .setDetail(LogCb.PRED_KEY, "pr1")
            .setDetail(LogCb.SUB_KEY, "s1")
            .setDetail(LogCb.PROP_KEY, "p1")
            .setDetail(LogCb.COLUMN_KEY, "c1")
            .setDetail(LogCb.VREF_KEY, "vr1")
            .setDetail(LogCb.PREF_KEY, "pf1")
            .setDetail(LogCb.VALUE_KEY, "v1");
    cb.logError("Cnt", "msg");
    assertEquals(
        "msg :: value: 'v1', property-ref: 'pf1', value-ref: 'vr1', column: 'c1', "
            + "property: 'p1', subject: 's1', predicate: 'pr1', object: 'o1', node: 'n1'",
        lw.getLog().getEntries(0).getUserMessage());

    // Unknown key only still appends " :: " identically to HashMap implementation.
    Debug.Log.Builder log2 = Debug.Log.newBuilder();
    LogWrapper lw2 = new LogWrapper(log2);
    new LogCb(lw2, Debug.Log.Level.LEVEL_WARNING, "f.csv", 2)
        .setDetail("custom", "x")
        .logError("Cnt2", "msg2");
    assertEquals("msg2 :: ", lw2.getLog().getEntries(0).getUserMessage());
  }

  @Test
  public void splitAndStripFastPathEdgeCases() {
    StringUtil.SplitAndStripArg arg = new StringUtil.SplitAndStripArg();

    // Simple fast path
    assertEquals(
        List.of("123.45"), StringUtil.splitAndStripWithQuoteEscape("  123.45  ", arg, null));

    // Empty token logs StrSplit_EmptyToken
    LogWrapper emptyLog = new LogWrapper(Debug.Log.newBuilder());
    LogCb emptyCb = new LogCb(emptyLog, Debug.Log.Level.LEVEL_WARNING, "f.csv", 1);
    assertEquals(List.of(), StringUtil.splitAndStripWithQuoteEscape("   ", arg, emptyCb));
    assertEquals(1, TestUtil.getCounter(emptyLog.getLog(), "StrSplit_EmptyToken"));

    // includeEmpty=true keeps empty string without logging
    StringUtil.SplitAndStripArg keepEmpty = new StringUtil.SplitAndStripArg();
    keepEmpty.includeEmpty = true;
    LogWrapper keepLog = new LogWrapper(Debug.Log.newBuilder());
    LogCb keepCb = new LogCb(keepLog, Debug.Log.Level.LEVEL_WARNING, "f.csv", 1);
    assertEquals(List.of(""), StringUtil.splitAndStripWithQuoteEscape("   ", keepEmpty, keepCb));
    assertEquals(-1, TestUtil.getCounter(keepLog.getLog(), "StrSplit_EmptyToken"));

    // Newline after quotes/delimiter still triggers StrSplit_MultiToken (not BadQuotes)
    LogWrapper nlLog = new LogWrapper(Debug.Log.newBuilder());
    LogCb nlCb = new LogCb(nlLog, Debug.Log.Level.LEVEL_WARNING, "f.csv", 1);
    assertEquals(List.of(), StringUtil.splitAndStripWithQuoteEscape("\"unclosed,a\nb", arg, nlCb));
    assertEquals(1, TestUtil.getCounter(nlLog.getLog(), "StrSplit_MultiToken"));
  }

  @Test
  public void checkPostMutateWithStatVarStateAndMutatedFlag()
      throws IOException, InterruptedException {
    String sv1 =
        "Node: SV1\n"
            + "typeOf: dcs:StatisticalVariable\n"
            + "dcid: \"Count_Person_Test\"\n"
            + "populationType: dcs:Person\n"
            + "measuredProperty: dcs:count\n"
            + "statType: dcs:measuredValue\n"
            + "gender: dcs:Male\n";
    String sv2 =
        "Node: SV2\n"
            + "typeOf: dcs:StatisticalVariable\n"
            + "dcid: \"Count_Person_Test\"\n"
            + "populationType: dcs:Person\n"
            + "measuredProperty: dcs:count\n"
            + "statType: dcs:measuredValue\n"
            + "gender: dcs:Female\n";
    LogWrapper lw = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    StatVarState svState = new StatVarState(lw);
    assertTrue(
        McfChecker.checkPostMutate(
            TestUtil.graphFromMcf(sv1), null, svState, false, true, false, lw));
    assertFalse(
        McfChecker.checkPostMutate(
            TestUtil.graphFromMcf(sv2), null, svState, false, true, false, lw));
    assertEquals(1, TestUtil.getCounter(lw.getLog(), "Sanity_SameDcidForDifferentStatVars"));

    // When mutated=true, deterministic checks run in full (e.g., invalid date caught).
    String badDate =
        "Node: N1\n"
            + "typeOf: dcs:StatVarObservation\n"
            + "variableMeasured: dcid:Count_Person\n"
            + "observationAbout: dcid:geoId/06\n"
            + "observationDate: \"NotADate\"\n"
            + "value: 10\n";
    LogWrapper lw2 = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    assertFalse(
        McfChecker.checkPostMutate(
            TestUtil.graphFromMcf(badDate), null, null, false, true, true, lw2));
    assertEquals(1, TestUtil.getCounter(lw2.getLog(), "Sanity_InvalidObsDate"));
  }

  private static String refBase32(String prefix, long fp) {
    char[] map = {
      '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'b', 'c', 'd', 'f', 'g', 'h', 'j', 'k', 'l',
      'm', 'n', 'p', 'q', 'r', 's', 't', 'v', 'w', 'x', 'y', 'z', 'e'
    };
    char[] buf = new char[13];
    int i = 0;
    long v = fp;
    for (; i < 13; i++) {
      buf[i] = map[(int) (v & 0x1fL)];
      v >>>= 5;
      if (v == 0) {
        return prefix + new String(buf, 0, i + 1);
      }
    }
    throw new AssertionError();
  }

  private static String refSerializeMcfGraph(Mcf.McfGraph graph, boolean sort) {
    StringBuilder result = new StringBuilder();
    String sentinel = graph.getType() == Mcf.McfType.TEMPLATE_MCF ? "Template" : "Node";
    List<String> keys = new ArrayList<>(graph.getNodesMap().keySet());
    if (sort) Collections.sort(keys);
    for (String key : keys) {
      Mcf.McfGraph.PropertyValues node = graph.getNodesMap().get(key);
      if (node.hasErrorMessage()) {
        for (var loc : node.getLocationsList()) {
          result.append("# From " + loc.getFile() + ":" + loc.getLineNumber() + "\n");
        }
        result.append("# Error: " + node.getErrorMessage() + "\n");
      }
      result.append(sentinel + ": " + key + "\n");
      List<String> lines = new ArrayList<>();
      for (Map.Entry<String, Mcf.McfGraph.Values> pv : node.getPvsMap().entrySet()) {
        if (pv.getValue().getTypedValuesCount() == 0) continue;
        List<String> vals = new ArrayList<>();
        for (Mcf.McfGraph.TypedValue tv : pv.getValue().getTypedValuesList()) {
          String value;
          if (tv.getType() == Mcf.ValueType.TEXT) {
            value = "\"" + tv.getValue() + "\"";
          } else if (tv.getType() == Mcf.ValueType.RESOLVED_REF) {
            value = Vocabulary.DCID_PREFIX + tv.getValue();
          } else {
            value = tv.getValue();
          }
          if (!value.isEmpty()) vals.add(value);
        }
        if (sort) Collections.sort(vals);
        if (!vals.isEmpty()) {
          lines.add(pv.getKey() + ": " + String.join(", ", vals) + "\n");
        }
      }
      if (sort) Collections.sort(lines);
      result.append(String.join("", lines));
      result.append("\n");
    }
    return result.toString();
  }

  private static Mcf.McfGraph refMergeGraphs(List<Mcf.McfGraph> graphs) {
    HashMap<String, HashMap<String, HashSet<Mcf.McfGraph.TypedValue>>> dedupMap = new HashMap<>();
    HashMap<String, List<LogLocation.Location>> locationMap = new HashMap<>();
    for (Mcf.McfGraph graph : graphs) {
      for (Map.Entry<String, Mcf.McfGraph.PropertyValues> node : graph.getNodesMap().entrySet()) {
        for (Map.Entry<String, Mcf.McfGraph.Values> pv : node.getValue().getPvsMap().entrySet()) {
          dedupMap
              .computeIfAbsent(node.getKey(), k -> new HashMap<>())
              .computeIfAbsent(pv.getKey(), k -> new HashSet<>())
              .addAll(pv.getValue().getTypedValuesList());
        }
        for (LogLocation.Location loc : node.getValue().getLocationsList()) {
          locationMap.computeIfAbsent(node.getKey(), k -> new ArrayList<>()).add(loc);
        }
      }
    }
    Mcf.McfGraph.Builder result = Mcf.McfGraph.newBuilder().setType(graphs.get(0).getType());
    for (var node : dedupMap.entrySet()) {
      Mcf.McfGraph.PropertyValues.Builder pvs = Mcf.McfGraph.PropertyValues.newBuilder();
      for (var pv : node.getValue().entrySet()) {
        Mcf.McfGraph.Values.Builder tvs = Mcf.McfGraph.Values.newBuilder();
        for (var tv : pv.getValue()) {
          tvs.addTypedValues(tv);
        }
        pvs.putPvs(pv.getKey(), tvs.build());
      }
      if (locationMap.containsKey(node.getKey())) {
        pvs.addAllLocations(locationMap.get(node.getKey()));
      }
      result.putNodes(node.getKey(), pvs.build());
    }
    return result.build();
  }

  private static String escape(String s) {
    StringBuilder sb = new StringBuilder("\"");
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      if (c >= 0x20 && c < 0x7F && c != '"' && c != '\\') {
        sb.append(c);
      } else {
        sb.append(String.format("\\u%04x", (int) c));
      }
    }
    return sb.append('"').toString();
  }
}
