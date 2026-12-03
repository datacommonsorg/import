package org.datacommons.util;

import freemarker.template.Configuration;
import freemarker.template.Template;
import freemarker.template.TemplateException;
import java.awt.*;
import java.awt.geom.Ellipse2D;
import java.awt.geom.Rectangle2D;
import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.io.Writer;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.datacommons.proto.Debug;
import org.datacommons.util.PlaceSeriesSummary.SeriesSummary;
import org.jfree.chart.ChartFactory;
import org.jfree.chart.JFreeChart;
import org.jfree.chart.axis.AxisSpace;
import org.jfree.chart.axis.DateAxis;
import org.jfree.chart.axis.ValueAxis;
import org.jfree.chart.plot.XYPlot;
import org.jfree.chart.renderer.xy.XYItemRenderer;
import org.jfree.chart.renderer.xy.XYLineAndShapeRenderer;
import org.jfree.data.time.TimeSeries;
import org.jfree.data.time.TimeSeriesCollection;
import org.jfree.graphics2d.svg.SVGGraphics2D;

public class SummaryReportGenerator {

  public static boolean TEST_mode = false;
  public static final String SUMMARY_REPORT_HTML = "summary_report.html";
  public static final String SUMMARY_REPORT_CSV = "summary_report.csv";
  public static final String CHART_RENDER_THREADS_PROP = "dc.import.chartRenderThreads";
  private static final int DEFAULT_MAX_CHART_THREADS = 16;
  static final int MAX_CHART_LOOKAHEAD = 64;
  private static final int WRITER_BUFFER_CHARS = 65536;

  // Bounded lookahead parallel SVG renderer passed to FreeMarker. Keeps at most MAX_CHART_LOOKAHEAD
  // rendered SVGs in flight so HTML generation preserves full parallel chart throughput while using
  // O(1) memory even for tens of thousands of charts.
  public static final class ChartLookup implements AutoCloseable {
    private static final class InFlightChart {
      final SeriesSummary series;
      final Future<String> future;

      InFlightChart(SeriesSummary series, Future<String> future) {
        this.series = series;
        this.future = future;
      }
    }

    private final List<SeriesSummary> orderedSeries;
    private final int windowSize;
    private final ExecutorService executor;
    private final ArrayDeque<InFlightChart> queue;
    private int nextSubmitIdx;
    private boolean closed;

    ChartLookup(List<SeriesSummary> orderedSeries, int windowSize, ExecutorService executor) {
      this.orderedSeries = orderedSeries;
      this.windowSize = windowSize;
      this.executor = executor;
      this.queue = new ArrayDeque<>(Math.max(1, windowSize));
      fillWindow();
    }

    public String getChart(SeriesSummary summary) throws IOException {
      if (executor == null || closed) {
        return summary.getTimeSeriesSVGChart();
      }
      InFlightChart head = queue.peekFirst();
      if (head != null && head.series == summary) {
        queue.pollFirst();
        fillWindow();
        return awaitChart(head.future);
      }
      // Fallback if a template or caller ever requests charts out of pre-collected order.
      for (Iterator<InFlightChart> it = queue.iterator(); it.hasNext(); ) {
        InFlightChart entry = it.next();
        if (entry.series == summary) {
          it.remove();
          fillWindow();
          return awaitChart(entry.future);
        }
      }
      return summary.getTimeSeriesSVGChart();
    }

    int getWindowSize() {
      return windowSize;
    }

    int getInFlightCount() {
      return queue.size();
    }

    boolean isClosed() {
      return closed;
    }

    private void fillWindow() {
      if (executor == null || closed) {
        return;
      }
      while (queue.size() < windowSize && nextSubmitIdx < orderedSeries.size()) {
        SeriesSummary target = orderedSeries.get(nextSubmitIdx++);
        queue.addLast(new InFlightChart(target, executor.submit(target::getTimeSeriesSVGChart)));
      }
    }

    private String awaitChart(Future<String> future) throws IOException {
      try {
        return future.get();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IOException("Interrupted while rendering summary report charts", e);
      } catch (ExecutionException e) {
        Throwable cause = e.getCause();
        if (cause instanceof RuntimeException) {
          throw (RuntimeException) cause;
        }
        if (cause instanceof Error) {
          throw (Error) cause;
        }
        throw new IOException("Failed while rendering summary report charts", cause);
      }
    }

    @Override
    public void close() {
      if (closed) {
        return;
      }
      closed = true;
      while (!queue.isEmpty()) {
        queue.pollFirst().future.cancel(true);
      }
      if (executor != null) {
        executor.shutdownNow();
      }
    }
  }

  // An object to save the information about a stat var. This contains all the necessary getters to
  // access the information in this object from SummaryReport.ftl
  // TODO(chejennifer): Look into a cleaner way to handle information about a stat var
  public static final class StatVarSummary {
    private static final int CHART_WIDTH = 500;
    private static final int CHART_HEIGHT = 250;

    int numObservations = 0;
    long numObservationsLong = 0;
    Set<String> places;
    Set<String> mMethods = new HashSet<>();
    Set<String> units = new HashSet<>();
    Set<String> scalingFactors = new HashSet<>();
    Set<String> observationPeriods = new HashSet<>();
    // This set will not be populated when StatVarSummary is generated by PlaceSeriesSummary
    Set<String> dates;
    double minValue = Double.MAX_VALUE;
    double maxValue = Double.MIN_VALUE;

    // Compact dictionary-backed place/date sets used by StatChecker to avoid ~96 B/pair String
    // HashSet retention. Null when constructed with the legacy default constructor.
    final StringDictionary placeDict;
    final StringDictionary dateDict;
    final CompactIntSet placeIds;
    final CompactIntSet dateIds;
    String minDate;
    String maxDate;

    // The following two lists will only be populated for StatVarSummary generated by
    // PlaceSeriesSummary and the value at index n of seriesValues will correspond to the date at
    // index n of seriesDates.
    List<String> seriesDates = new ArrayList<>();
    List<String> seriesValues = new ArrayList<>();

    public StatVarSummary() {
      this.places = new HashSet<>();
      this.dates = new HashSet<>();
      this.placeDict = null;
      this.dateDict = null;
      this.placeIds = null;
      this.dateIds = null;
    }

    StatVarSummary(StringDictionary placeDict, StringDictionary dateDict) {
      this.places = Collections.emptySet();
      this.dates = Collections.emptySet();
      this.placeDict = placeDict;
      this.dateDict = dateDict;
      this.placeIds = new CompactIntSet();
      this.dateIds = new CompactIntSet();
    }

    void addPlaceId(int placeId) {
      placeIds.add(placeId);
    }

    void addDate(int dateId, String dateStr) {
      if (dateIds.add(dateId)) {
        updateDateBounds(dateStr, dateStr);
      }
    }

    void addDateId(int dateId) {
      dateIds.add(dateId);
    }

    void updateDateBounds(String otherMin, String otherMax) {
      if (otherMin != null && (minDate == null || otherMin.compareTo(minDate) < 0)) {
        minDate = otherMin;
      }
      if (otherMax != null && (maxDate == null || otherMax.compareTo(maxDate) > 0)) {
        maxDate = otherMax;
      }
    }

    void addObservations(long count) {
      this.numObservationsLong += count;
      this.numObservations = (int) Math.min(Integer.MAX_VALUE, this.numObservationsLong);
    }

    public int getNumObservations() {
      return this.numObservations;
    }

    public long getNumObservationsLong() {
      return this.numObservationsLong != 0 ? this.numObservationsLong : this.numObservations;
    }

    public int getNumPlaces() {
      return placeIds != null ? placeIds.size() : this.places.size();
    }

    public int getNumUniqueDates() {
      return dateIds != null ? dateIds.size() : this.dates.size();
    }

    public String getMinDate() {
      if (dateIds != null) {
        return minDate != null ? minDate : "";
      }
      String min = null;
      for (String d : this.dates) {
        if (min == null || d.compareTo(min) < 0) {
          min = d;
        }
      }
      return min != null ? min : "";
    }

    public String getMaxDate() {
      if (dateIds != null) {
        return maxDate != null ? maxDate : "";
      }
      String max = null;
      for (String d : this.dates) {
        if (max == null || d.compareTo(max) > 0) {
          max = d;
        }
      }
      return max != null ? max : "";
    }

    public double getMinValue() {
      if (minValue == Double.MAX_VALUE) {
        return Double.NaN;
      }
      return minValue;
    }

    public double getMaxValue() {
      if (maxValue == Double.MIN_VALUE) {
        return Double.NaN;
      }
      return maxValue;
    }

    public Set<String> getPlaces() {
      if (placeIds != null) {
        TreeSet<String> result = new TreeSet<>();
        placeIds.forEach(id -> result.add(placeDict.get(id)));
        return result;
      }
      return new TreeSet<>(this.places);
    }

    public Set<String> getMMethods() {
      return new TreeSet<>(this.mMethods);
    }

    public Set<String> getUnits() {
      return new TreeSet<>(this.units);
    }

    public Set<String> getSFactors() {
      return new TreeSet<>(this.scalingFactors);
    }

    public Set<String> getObservationPeriods() {
      return new TreeSet<>(this.observationPeriods);
    }

    public Set<String> getUniqueDates() {
      if (dateIds != null) {
        TreeSet<String> result = new TreeSet<>();
        dateIds.forEach(id -> result.add(dateDict.get(id)));
        return result;
      }
      return new TreeSet<>(this.dates);
    }

    public List<String> getSeriesDates() {
      return this.seriesDates;
    }

    public List<String> getSeriesValues() {
      return this.seriesValues;
    }

    public static String constructSVGChartFromTimeSeries(TimeSeries timeSeries) {
      TimeSeriesCollection dataset = new TimeSeriesCollection();
      if (timeSeries.isEmpty()) return "";
      dataset.addSeries(timeSeries);
      // create the time series chart with default settings
      JFreeChart chart = ChartFactory.createTimeSeriesChart("", "", "", null);
      XYPlot plot = chart.getXYPlot();
      // create and use separate renderers for the line and the shapes to be able
      // to customize their colors. we use the same dataset on each so that they have
      // the same outline.
      XYItemRenderer lineRenderer = new XYLineAndShapeRenderer(true, false);
      XYItemRenderer shapeRenderer = new XYLineAndShapeRenderer(false, true);
      lineRenderer.setSeriesPaint(0, Color.BLACK); // new Color(0x00, 0x00, 0xff));
      shapeRenderer.setSeriesPaint(0, Color.RED); // new Color(0x00, 0x00, 0xff));

      // shapeOffset is both in X and Y. 0 origin is anchored on the top-left of the shape
      // for Ellipse2D.Double, but the center of the shape for XYItemRenderer, so we offset
      // the Ellipse2D.Double shape to place it where it needs to be.
      double shapeSize = 4; // we may put this in a CLI flag if desired.
      double shapeOffset = -1.0 * (shapeSize / 2.0);
      lineRenderer.setSeriesShape(
          0, new Ellipse2D.Double(shapeOffset, shapeOffset, shapeSize, shapeSize));
      shapeRenderer.setSeriesShape(
          0, new Ellipse2D.Double(shapeOffset, shapeOffset, shapeSize, shapeSize));

      lineRenderer.setSeriesVisibleInLegend(0, false);
      shapeRenderer.setSeriesVisibleInLegend(0, false);

      // lower indices are painted over higher indices
      // this makes it such that the dots are over the lines, making them clear.
      plot.setRenderer(0, shapeRenderer);
      plot.setRenderer(1, lineRenderer);

      plot.setDataset(0, dataset);
      plot.setDataset(1, dataset);

      plot.setBackgroundPaint(Color.WHITE);
      ValueAxis yAxis = plot.getRangeAxis();
      if (timeSeries.findValueRange().getLength() == 0) {
        // Manually set the range when the values in the time series are all the same. Otherwise,
        // the chart library will draw an axis with multiple ticks all labeled with that same value.
        double singleValue = timeSeries.getValue(0).doubleValue();
        yAxis.setRange(singleValue - 1, singleValue + 1);
      }
      DateAxis xAxis = (DateAxis) plot.getDomainAxis();
      if (timeSeries.getTimePeriods().size() == 1) {
        // Override the date formatter for the x-axis when there is only one data point. Otherwise,
        // the chart library will label the single date as 00:00:00.
        String datePattern =
            StringUtil.getValidISO8601DatePattern(
                timeSeries.getTimePeriods().iterator().next().toString());
        if (StringUtil.getValidISO8601DateTemplate(datePattern).isEmpty()) {
          xAxis.setDateFormatOverride(new SimpleDateFormat("yyyy-MM-dd"));
        } else {
          xAxis.setDateFormatOverride(new SimpleDateFormat(datePattern));
        }
      }
      SVGGraphics2D svg = new SVGGraphics2D(CHART_WIDTH, CHART_HEIGHT);
      if (TEST_mode) {
        // When testing, we want the svg clipPath id to be consistent.
        svg.setDefsKeyPrefix("test");
        // When testing, We want to keep the font of the labels consistent.
        Font tickLabelFont = new Font("SansSerif", 0, 10);
        yAxis.setTickLabelFont(tickLabelFont);
        xAxis.setTickLabelFont(tickLabelFont);
        // When testing, we want to keep the sizes of the legends and data area consistent.
        AxisSpace xAxisSpace = new AxisSpace();
        xAxisSpace.setBottom(15);
        plot.setFixedDomainAxisSpace(xAxisSpace);
        AxisSpace yAxisSpace = new AxisSpace();
        yAxisSpace.setLeft(40);
        plot.setFixedRangeAxisSpace(yAxisSpace);
      }
      // draw the chart on the svg
      chart.draw(svg, new Rectangle2D.Double(0, 0, CHART_WIDTH, CHART_HEIGHT));
      return svg.getSVGElement();
    }
  }

  public static void generateReportSummary(
      Path outputDir,
      Debug.Log log,
      Map<String, StatVarSummary> svSummaryMap,
      Map<String, PlaceSeriesSummary> placeSeriesSummaryMap,
      Debug.RuntimeMetadata runtimeMetadata)
      throws IOException, TemplateException {
    Map<String, StatVarSummary> safeSvSummaryMap =
        svSummaryMap != null ? svSummaryMap : Collections.emptyMap();
    Map<String, PlaceSeriesSummary> safePlaceSeriesMap =
        placeSeriesSummaryMap != null ? placeSeriesSummaryMap : Collections.emptyMap();

    Configuration cfg = getConfiguration();
    Template template = cfg.getTemplate("SummaryReport.ftl");
    HashMap<String, Object> data = new HashMap<>();
    data.put("levelSummary", log.getLevelSummaryMap());
    data.put("commandArgs", log.getCommandArgs());
    // When testing, we want the order of the sections in the html file to be deterministic
    if (TEST_mode) {
      safeSvSummaryMap = new TreeMap<>(safeSvSummaryMap);
      safePlaceSeriesMap = new TreeMap<>(safePlaceSeriesMap);
      PlaceSeriesSummary.TEST_mode = true;
    }
    data.put("svSummaryMap", safeSvSummaryMap);
    data.put("placeSeriesSummaryMap", safePlaceSeriesMap);
    data.put("runtimeMetadata", runtimeMetadata);

    try (ChartLookup chartLookup = createStreamingChartLookup(safePlaceSeriesMap);
        Writer file =
            new BufferedWriter(
                new FileWriter(Paths.get(outputDir.toString(), SUMMARY_REPORT_HTML).toString()),
                WRITER_BUFFER_CHARS)) {
      data.put("chartLookup", chartLookup);
      template.process(data, file);
    }
    try (Writer csvFile =
        new BufferedWriter(
            new FileWriter(Paths.get(outputDir.toString(), SUMMARY_REPORT_CSV).toString()),
            WRITER_BUFFER_CHARS)) {
      CSVReportWriter.writeRecords(safeSvSummaryMap, csvFile);
    }
  }

  static ChartLookup createStreamingChartLookup(
      Map<String, PlaceSeriesSummary> placeSeriesSummaryMap) {
    List<SeriesSummary> allSeries = new ArrayList<>();
    for (PlaceSeriesSummary placeSummary : placeSeriesSummaryMap.values()) {
      for (Map<Long, SeriesSummary> seriesMap : placeSummary.getSvSeriesSummaryMap().values()) {
        allSeries.addAll(seriesMap.values());
      }
    }
    if (allSeries.isEmpty()) {
      return new ChartLookup(Collections.emptyList(), 0, null);
    }

    int maxThreads = resolveChartRenderThreads();
    int numWorkers = Math.min(maxThreads, allSeries.size());
    if (numWorkers <= 1) {
      return new ChartLookup(Collections.emptyList(), 0, null);
    }

    int windowSize = Math.min(allSeries.size(), Math.min(MAX_CHART_LOOKAHEAD, 4 * numWorkers));
    ExecutorService executor =
        Executors.newFixedThreadPool(
            numWorkers,
            r -> {
              Thread t = new Thread(r, "dc-chart-renderer");
              t.setDaemon(true);
              return t;
            });
    return new ChartLookup(allSeries, windowSize, executor);
  }

  private static int resolveChartRenderThreads() {
    long maxHeap = Runtime.getRuntime().maxMemory();
    int heapCap =
        maxHeap > 0L && maxHeap < 512L * 1024L * 1024L
            ? 4
            : (maxHeap > 0L && maxHeap < 1024L * 1024L * 1024L ? 8 : DEFAULT_MAX_CHART_THREADS);
    int defaultThreads = Math.max(1, Math.min(Runtime.getRuntime().availableProcessors(), heapCap));
    String raw = System.getProperty(CHART_RENDER_THREADS_PROP);
    if (raw == null || raw.isEmpty()) {
      return defaultThreads;
    }
    try {
      return Math.max(1, Integer.parseInt(raw.trim()));
    } catch (NumberFormatException e) {
      return defaultThreads;
    }
  }

  private static Configuration getConfiguration() throws IOException {
    Configuration cfg = new Configuration(Configuration.VERSION_2_3_31);
    cfg.setDefaultEncoding("UTF-8");
    cfg.setLocale(Locale.US);
    cfg.setClassForTemplateLoading(SummaryReportGenerator.class, "/");
    return cfg;
  }
}
