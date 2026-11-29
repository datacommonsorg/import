package org.datacommons.util;

import java.io.IOException;
import java.io.Writer;
import java.util.Map;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVPrinter;
import org.datacommons.util.SummaryReportGenerator.StatVarSummary;

/*
 * This class generates a CSV summary report of stats related to a dataset import.
 */
class CSVReportWriter {

  enum ReportHeaders {
    StatVar,
    NumPlaces,
    NumObservations,
    MinValue,
    MaxValue,
    NumObservationsDates,
    MinDate,
    MaxDate,
    MeasurementMethods,
    Units,
    ScalingFactors,
    observationPeriods
  }

  public static void writeRecords(Map<String, StatVarSummary> records, Writer sw)
      throws IOException {
    CSVFormat csvFormat = CSVFormat.DEFAULT.withHeader(ReportHeaders.class);

    try (final CSVPrinter printer = new CSVPrinter(sw, csvFormat)) {
      if (records == null) {
        return;
      }
      for (Map.Entry<String, StatVarSummary> entry : records.entrySet()) {
        StatVarSummary summary = entry.getValue();
        printer.printRecord(
            entry.getKey(),
            summary.getNumPlaces(),
            summary.getNumObservationsLong(),
            summary.getMinValue(),
            summary.getMaxValue(),
            summary.getNumUniqueDates(),
            summary.getMinDate(),
            summary.getMaxDate(),
            summary.mMethods.toString(),
            summary.units.toString(),
            summary.scalingFactors.toString(),
            summary.observationPeriods.toString());
      }
    }
  }
}
