package org.datacommons.util;

import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import org.datacommons.proto.Debug.DataPoint;
import org.datacommons.proto.Debug.DataPoint.DataValue;
import org.datacommons.proto.Debug.StatValidationResult;
import org.datacommons.proto.LogLocation.Location;
import org.datacommons.proto.Mcf.McfGraph;
import org.datacommons.proto.Mcf.McfGraph.TypedValue;
import org.datacommons.proto.Mcf.ValueType;
import org.datacommons.util.SummaryReportGenerator.StatVarSummary;
import org.jfree.data.time.Day;
import org.jfree.data.time.TimeSeries;

// An object to hold all the series information for all the statistical variables for a place.
public class PlaceSeriesSummary {
  private static final int MAX_DATE_CACHE_SIZE = 100_000;
  private static final ConcurrentHashMap<String, Optional<LocalDateTime>> ISO_DATE_CACHE =
      new ConcurrentHashMap<>();

  static LocalDateTime parseIsoDateCached(String date) {
    Optional<LocalDateTime> cached = ISO_DATE_CACHE.get(date);
    if (cached != null) {
      return cached.orElse(null);
    }
    LocalDateTime parsed = StringUtil.getValidISO8601Date(date);
    if (ISO_DATE_CACHE.size() < MAX_DATE_CACHE_SIZE) {
      ISO_DATE_CACHE.putIfAbsent(date, Optional.ofNullable(parsed));
    }
    return parsed;
  }

  static final class CompactDataValue {
    final ValueType type;
    final String value;
    final String column;
    final byte locMode;
    final String file;
    final long lineNumber;
    final List<Location> multiLocations;

    CompactDataValue(
        ValueType type,
        String value,
        String column,
        byte locMode,
        String file,
        long lineNumber,
        List<Location> multiLocations) {
      this.type = type;
      this.value = value;
      this.column = column;
      this.locMode = locMode;
      this.file = file;
      this.lineNumber = lineNumber;
      this.multiLocations = multiLocations;
    }

    DataValue toDataValue() {
      TypedValue.Builder tv = TypedValue.newBuilder().setType(type).setValue(value);
      if (column != null) {
        tv.setColumn(column);
      }
      DataValue.Builder dv = DataValue.newBuilder().setValue(tv);
      if (locMode == 1) {
        dv.addLocations(Location.newBuilder().setFile(file).setLineNumber(lineNumber));
      } else if (locMode == 2 && multiLocations != null) {
        dv.addAllLocations(multiLocations);
      }
      return dv.build();
    }
  }

  static final class CompactDataPoint {
    final String date;
    final ValueType firstType;
    final String firstValue;
    final String firstColumn;
    final byte firstLocMode;
    final String firstFile;
    final long firstLineNumber;
    final List<Location> firstMultiLocations;
    ArrayList<CompactDataValue> extraValues;

    CompactDataPoint(
        String date,
        ValueType firstType,
        String firstValue,
        String firstColumn,
        byte firstLocMode,
        String firstFile,
        long firstLineNumber,
        List<Location> firstMultiLocations) {
      this.date = date;
      this.firstType = firstType;
      this.firstValue = firstValue;
      this.firstColumn = firstColumn;
      this.firstLocMode = firstLocMode;
      this.firstFile = firstFile;
      this.firstLineNumber = firstLineNumber;
      this.firstMultiLocations = firstMultiLocations;
    }

    void addValue(
        ValueType type,
        String value,
        String column,
        byte locMode,
        String file,
        long lineNumber,
        List<Location> multiLocations) {
      if (extraValues == null) {
        extraValues = new ArrayList<>(2);
      }
      extraValues.add(
          new CompactDataValue(type, value, column, locMode, file, lineNumber, multiLocations));
    }

    int valueCount() {
      return 1 + (extraValues == null ? 0 : extraValues.size());
    }

    DataPoint toDataPoint() {
      DataPoint.Builder dp = DataPoint.newBuilder().setDate(date);
      TypedValue.Builder tv = TypedValue.newBuilder().setType(firstType).setValue(firstValue);
      if (firstColumn != null) {
        tv.setColumn(firstColumn);
      }
      DataValue.Builder dv = DataValue.newBuilder().setValue(tv);
      if (firstLocMode == 1) {
        dv.addLocations(Location.newBuilder().setFile(firstFile).setLineNumber(firstLineNumber));
      } else if (firstLocMode == 2 && firstMultiLocations != null) {
        dv.addAllLocations(firstMultiLocations);
      }
      dp.addValues(dv);
      if (extraValues != null) {
        for (int i = 0; i < extraValues.size(); i++) {
          dp.addValues(extraValues.get(i).toDataValue());
        }
      }
      return dp.build();
    }
  }

  public static class SeriesSummary {
    StatValidationResult.Builder validationResult;
    // Compact date-sorted storage avoiding per-observation protobuf trees and O(k^2) duplicate-date
    // rebuilds.
    final TreeMap<String, CompactDataPoint> compactPoints = new TreeMap<>();
    // Lazily materialized view for callers that request full DataPoint protos.
    TreeMap<String, DataPoint> timeSeries;
    private boolean materializedDirty = true;

    void addPoint(
        String obsDate,
        ValueType valType,
        String rawValue,
        String column,
        byte locMode,
        String file,
        long lineNumber,
        List<Location> multiLocations) {
      CompactDataPoint existing = compactPoints.get(obsDate);
      if (existing == null) {
        compactPoints.put(
            obsDate,
            new CompactDataPoint(
                obsDate, valType, rawValue, column, locMode, file, lineNumber, multiLocations));
      } else {
        existing.addValue(valType, rawValue, column, locMode, file, lineNumber, multiLocations);
      }
      materializedDirty = true;
    }

    public StatValidationResult.Builder getValidationResult() {
      return this.validationResult;
    }

    public TreeMap<String, DataPoint> getTimeSeries() {
      if (timeSeries == null || materializedDirty) {
        TreeMap<String, DataPoint> materialized = new TreeMap<>();
        for (Map.Entry<String, CompactDataPoint> entry : compactPoints.entrySet()) {
          materialized.put(entry.getKey(), entry.getValue().toDataPoint());
        }
        this.timeSeries = materialized;
        this.materializedDirty = false;
      }
      return this.timeSeries;
    }

    public int getNumDates() {
      return compactPoints.size();
    }

    public List<DataPoint> getTimeSeriesAsList() {
      List<DataPoint> list = new ArrayList<>(compactPoints.size());
      for (CompactDataPoint cp : compactPoints.values()) {
        list.add(cp.toDataPoint());
      }
      return list;
    }

    public String getDatesString() {
      return String.join(" | ", this.compactPoints.keySet());
    }

    public String getValueString() {
      if (compactPoints.isEmpty()) {
        return "";
      }
      StringBuilder sb = new StringBuilder(compactPoints.size() * 12);
      boolean first = true;
      for (CompactDataPoint cp : compactPoints.values()) {
        if (!first) {
          sb.append(" | ");
        }
        sb.append(cp.firstValue);
        first = false;
      }
      return sb.toString();
    }

    public ValueType getValueType() {
      // Return the type of the first DataPoint in O(1) without copying the whole series.
      if (!compactPoints.isEmpty()) {
        return compactPoints.firstEntry().getValue().firstType;
      }
      return null;
    }

    public String getTimeSeriesSVGChart() {
      TimeSeries ts = new TimeSeries("ts");

      // compactPoints is kept sorted with a TreeMap, so iterating entrySet() visits dates in sorted
      // order.
      for (Map.Entry<String, CompactDataPoint> entry : this.compactPoints.entrySet()) {
        LocalDateTime localDateTime = parseIsoDateCached(entry.getKey());
        if (localDateTime == null) continue;

        // The JFreeChart library we are using does not support years before 1900.
        if (localDateTime.getYear() < 1900) {
          return "<b>Charts for years before 1900 are not supported yet</b>";
        }

        CompactDataPoint cp = entry.getValue();
        if (cp.firstType != ValueType.NUMBER) continue;

        double numericVal;
        try {
          numericVal = Double.parseDouble(cp.firstValue);
        } catch (NumberFormatException e) {
          continue;
        }
        ts.addOrUpdate(
            new Day(
                localDateTime.getDayOfMonth(),
                localDateTime.getMonthValue(),
                localDateTime.getYear()),
            numericVal);
      }

      if (ts.getItemCount() == 0) {
        return "<b>Charts for non-numeric types are not supported yet</b>";
      }
      return StatVarSummary.constructSVGChartFromTimeSeries(ts);
    }

    // Helper functions to extract fields of interest from a DataPoint object.
    public static ValueType getTypeOfDataPoint(DataPoint dp) {
      return dp.getValues(0).getValue().getType();
    }

    public static String getValueOfDataPoint(DataPoint dp) {
      return dp.getValues(0).getValue().getValue();
    }

    public static Double getValueOfDataPointAsNumber(DataPoint dp) {
      return Double.parseDouble(SeriesSummary.getValueOfDataPoint(dp));
    }
  }

  private static final class SeriesKey {
    final String placeDcid;
    final String svDcid;
    final String mMethod;
    final String obsPeriod;
    final String scalingFactor;
    final String unit;
    final int hashCode;

    SeriesKey(
        String placeDcid,
        String svDcid,
        String mMethod,
        String obsPeriod,
        String scalingFactor,
        String unit) {
      this.placeDcid = placeDcid;
      this.svDcid = svDcid;
      this.mMethod = mMethod;
      this.obsPeriod = obsPeriod;
      this.scalingFactor = scalingFactor;
      this.unit = unit;
      this.hashCode = Objects.hash(placeDcid, svDcid, mMethod, obsPeriod, scalingFactor, unit);
    }

    @Override
    public int hashCode() {
      return hashCode;
    }

    @Override
    public boolean equals(Object obj) {
      if (this == obj) return true;
      if (!(obj instanceof SeriesKey)) return false;
      SeriesKey o = (SeriesKey) obj;
      return hashCode == o.hashCode
          && placeDcid.equals(o.placeDcid)
          && svDcid.equals(o.svDcid)
          && mMethod.equals(o.mMethod)
          && obsPeriod.equals(o.obsPeriod)
          && scalingFactor.equals(o.scalingFactor)
          && unit.equals(o.unit);
    }
  }

  public static boolean TEST_mode = false;
  // Key in svSeriesSummaryMap is stat var dcid & key in the Map<Long, SeriesSummary> is a hash
  // constructed using place dcid, stat var dcid, measurement method, observation period,
  // scaling factor, and unit of the stat var observations of the series summary
  private final Map<String, Map<Long, SeriesSummary>> svSeriesSummaryMap = new HashMap<>();
  // Caches the SeriesSummary per 6-tuple so protobuf TextFormat toString() + FarmHash64 only runs
  // once per distinct series instead of once per observation.
  private final HashMap<SeriesKey, SeriesSummary> seriesCache = new HashMap<>();

  // name of the place in English
  private String placeName;

  // Given a statVarObservation node, extract time series info and save it into svSeriesSummaryMap.
  public synchronized void extractSeriesFromNode(McfGraph.PropertyValues node) {
    List<TypedValue> valTvs = McfUtil.getPropTvs(node, Vocabulary.VALUE);
    if (valTvs == null || valTvs.isEmpty()) {
      return;
    }
    TypedValue typedValue = valTvs.get(0);

    int locCount = node.getLocationsCount();
    byte locMode = 0;
    String file = null;
    long lineNumber = 0L;
    List<Location> multiLocations = null;
    if (locCount == 1) {
      Location loc = node.getLocations(0);
      if (loc.hasFile() && loc.hasLineNumber()) {
        locMode = 1;
        file = loc.getFile();
        lineNumber = loc.getLineNumber();
      } else {
        locMode = 2;
        multiLocations = node.getLocationsList();
      }
    } else if (locCount > 1) {
      locMode = 2;
      multiLocations = node.getLocationsList();
    }

    addObservation(
        McfUtil.getPropVal(node, Vocabulary.OBSERVATION_ABOUT),
        McfUtil.getPropVal(node, Vocabulary.VARIABLE_MEASURED),
        McfUtil.getPropVal(node, Vocabulary.MEASUREMENT_METHOD),
        McfUtil.getPropVal(node, Vocabulary.OBSERVATION_PERIOD),
        McfUtil.getPropVal(node, Vocabulary.SCALING_FACTOR),
        McfUtil.getPropVal(node, Vocabulary.UNIT),
        McfUtil.getPropVal(node, Vocabulary.OBSERVATION_DATE),
        typedValue.getType(),
        typedValue.getValue(),
        typedValue.hasColumn() ? typedValue.getColumn() : null,
        locMode,
        file,
        lineNumber,
        multiLocations);
  }

  void addObservation(
      String placeDcid,
      String svDcid,
      String mMethod,
      String obsPeriod,
      String scalingFactor,
      String unit,
      String obsDate,
      ValueType valType,
      String rawValue,
      String column,
      byte locMode,
      String file,
      long lineNumber,
      List<Location> multiLocations) {
    SeriesKey key = new SeriesKey(placeDcid, svDcid, mMethod, obsPeriod, scalingFactor, unit);
    SeriesSummary summary = seriesCache.get(key);
    if (summary == null) {
      StatValidationResult.Builder vres = StatValidationResult.newBuilder();
      vres.setPlaceDcid(placeDcid);
      vres.setStatVarDcid(svDcid);
      vres.setMeasurementMethod(mMethod);
      vres.setObservationPeriod(obsPeriod);
      vres.setScalingFactor(scalingFactor);
      vres.setUnit(unit);

      Hasher hasher = Hashing.farmHashFingerprint64().newHasher();
      hasher.putString(vres.toString(), StandardCharsets.UTF_8);
      Long hash = hasher.hash().asLong();

      Map<Long, SeriesSummary> seriesSummaryMap =
          svSeriesSummaryMap.computeIfAbsent(svDcid, k -> new HashMap<>());
      summary = seriesSummaryMap.get(hash);
      if (summary == null) {
        summary = new SeriesSummary();
        summary.validationResult = vres;
        seriesSummaryMap.put(hash, summary);
      }
      seriesCache.put(key, summary);
    }

    summary.addPoint(obsDate, valType, rawValue, column, locMode, file, lineNumber, multiLocations);
  }

  public Map<String, Map<Long, SeriesSummary>> getSvSeriesSummaryMap() {
    return svSeriesSummaryMap;
  }

  /**
   * Returns StatVar DCIDs present for this place (sorted in {@link #TEST_mode}) without copying and
   * sorting time-series data points. Used by the HTML report Table of Contents.
   */
  public Collection<String> getStatVarDcids() {
    return TEST_mode ? new TreeSet<>(svSeriesSummaryMap.keySet()) : svSeriesSummaryMap.keySet();
  }

  // Generate a map of stat var id to StatVarSummary for that stat var from the stats information
  // saved to this object.
  public Map<String, StatVarSummary> getStatVarSummaryMap() {
    Map<String, StatVarSummary> statVarSummaryMap = new HashMap<>();
    for (Map.Entry<String, Map<Long, SeriesSummary>> svSeriesSummary :
        svSeriesSummaryMap.entrySet()) {
      StatVarSummary summary = new StatVarSummary();
      List<CompactDataPoint> seriesDataPoints = new ArrayList<>();
      for (SeriesSummary seriesSummary : svSeriesSummary.getValue().values()) {
        summary.numObservations += seriesSummary.compactPoints.size();
        if (!seriesSummary.validationResult.getMeasurementMethod().isEmpty()) {
          summary.mMethods.add(seriesSummary.validationResult.getMeasurementMethod());
        }
        if (!seriesSummary.validationResult.getUnit().isEmpty()) {
          summary.units.add(seriesSummary.validationResult.getUnit());
        }
        if (!seriesSummary.validationResult.getScalingFactor().isEmpty()) {
          summary.scalingFactors.add(seriesSummary.validationResult.getScalingFactor());
        }
        if (!seriesSummary.validationResult.getObservationPeriod().isEmpty()) {
          summary.observationPeriods.add(seriesSummary.validationResult.getObservationPeriod());
        }
        seriesDataPoints.addAll(seriesSummary.compactPoints.values());
      }
      seriesDataPoints.sort(Comparator.comparing(cp -> cp.date));
      for (CompactDataPoint dp : seriesDataPoints) {
        summary.seriesDates.add(dp.date);
        summary.seriesValues.add(dp.firstValue);
      }
      statVarSummaryMap.put(svSeriesSummary.getKey(), summary);
    }
    // When testing, we want the order of sections in the html file to be deterministic
    return TEST_mode ? new TreeMap<>(statVarSummaryMap) : statVarSummaryMap;
  }

  public void setPlaceName(String name) {
    placeName = name;
  }

  public String getPlaceName() {
    return placeName;
  }
}
