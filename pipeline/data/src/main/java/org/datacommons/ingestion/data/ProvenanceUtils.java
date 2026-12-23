package org.datacommons.ingestion.data;

import java.io.Serializable;

/** Util functions for managing provenance prefixes. */
public class ProvenanceUtils implements Serializable {
  public static final String BASE_DC_PREFIX = "dc/base/";
  public static final String GENERATED_PREFIX = "generated/";

  /**
   * Generates the provenance DCID based on import name and whether it is base DC.
   *
   * @param importName The name of the import.
   * @param isBaseDc Whether the run is base DC.
   * @return The constructed provenance DCID.
   */
  public static String getProvenanceDcid(String importName, boolean isBaseDc) {
    String prefix = isBaseDc ? BASE_DC_PREFIX : "";
    return prefix + importName;
  }

  /**
   * Generates the scoped generated provenance DCID for derived/materialized data (e.g., {@code
   * dc/base/generated/Place} for Base DC or {@code generated/Place} for DCP).
   *
   * @param importName The raw import name (without {@code dc/base/} or {@code generated/} prefix).
   * @param isBaseDc Whether the run is base DC.
   * @return The constructed generated provenance DCID.
   */
  public static String getGeneratedProvenanceDcid(String importName, boolean isBaseDc) {
    return getProvenanceDcid(GENERATED_PREFIX + importName, isBaseDc);
  }

  /**
   * Converts a source provenance string (raw import name, {@code dc/base/}-prefixed provenance, or
   * already-generated provenance) into a scoped generated provenance DCID.
   *
   * <p>Matches {@code get_sql_generated_provenance_expr} in {@code aggregation-helper}.
   *
   * @param sourceProvenance The source provenance or import name.
   * @param isBaseDc Whether the run is base DC.
   * @return The normalized generated provenance DCID.
   */
  public static String toGeneratedProvenanceDcid(String sourceProvenance, boolean isBaseDc) {
    String normalized = sourceProvenance;
    if (isBaseDc && normalized.startsWith(BASE_DC_PREFIX)) {
      normalized = normalized.substring(BASE_DC_PREFIX.length());
    }
    if (normalized.startsWith(GENERATED_PREFIX)) {
      normalized = normalized.substring(GENERATED_PREFIX.length());
    }
    return getGeneratedProvenanceDcid(normalized, isBaseDc);
  }
}
