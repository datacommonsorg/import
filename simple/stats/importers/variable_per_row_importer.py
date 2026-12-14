# Copyright 2024 Google Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import json

from import_validation.nodes import Node
import pandas as pd
from stats import constants
from stats.graph.data import FileValidationError
from stats.graph.data import filter_invalid_observation_values
from stats.graph.data import ObservationProperties
from stats.graph.data import strip_namespace
from stats.graph.data import strip_namespace_series
from stats.graph.nodes import Nodes
from stats.importers.file_split import FilePart
from stats.importers.importer import column_coverage_errors
from stats.importers.importer import Importer
from stats.importers.importer import mapping_errors
from stats.importers.importer import missing_column_mappings_error
from stats.importers.importer import read_csv_columns
from stats.report.model.summary import ValidationErrorType
from stats.validation.node_validation import observation_nodes
from stats.writer.graph_writer import GraphWriter
from util.filesystem import File

# Mapping from official DCID keys in config.json to internal importer columns.
STANDARD_PROPERTY_MAPPING = {
    "dcid:variableMeasured": constants.COLUMN_VARIABLE,
    "dcid:observationDate": constants.COLUMN_DATE,
    "dcid:value": constants.COLUMN_VALUE,
    **{
        f"dcid:{p}": c for p, c in constants.STANDARD_PROPERTY_COLUMNS.items()
    },
}

# Max distinct custom-dimension tuples cached across chunks of one file.
# Large enough to hold census-tract-scale places (~72-85k) without thrashing.
_MAX_CUSTOM_DIM_CACHE = 1 << 17


def _apply_property_defaults(df: pd.DataFrame,
                             obs_props: ObservationProperties) -> pd.DataFrame:
  """Fills each standard property column from config where a cell is empty."""
  for col_name in constants.STANDARD_PROPERTY_COLUMNS.values():
    default_value = obs_props.standard.get(col_name, "")
    if col_name in df.columns:
      default_str = str(default_value)
      df[col_name] = [
          (v.strip() or default_str) if isinstance(v, str) else
          (str(v).strip() or default_str if pd.notna(v) else default_str)
          for v in df[col_name].tolist()
      ]
    else:
      df[col_name] = default_value
  return df


def _strip_namespaces(df: pd.DataFrame, provenance: str) -> pd.DataFrame:
  """Strip surrounding whitespace and namespace prefixes from DCID columns."""

  # Strip namespaces from columns that exist
  for col in constants.COLUMNS_TO_STRIP_NAMESPACES:
    if col == constants.COLUMN_PROVENANCE:
      # Provenance comes from parameter, not from dataframe
      df[constants.COLUMN_PROVENANCE] = strip_namespace(provenance)
    elif col in df.columns:
      df[col] = strip_namespace_series(df[col])

  if constants.COLUMN_DATE in df.columns:
    df[constants.COLUMN_DATE] = [
        v.strip() if isinstance(v, str) else v
        for v in df[constants.COLUMN_DATE].tolist()
    ]

  return df


class VariablePerRowImporter(Importer):
  """Imports a single observations CSV, one observation per row ("SVObs").

  The variable is named in a column rather than implied by the column heading,
  and up to three entity dimensions can be mapped via `columnMappings`.
  All entity DCIDs are expected to arrive pre-resolved in the CSV.
  """

  def __init__(self,
               input_file: File,
               graph_writer: GraphWriter,
               nodes: Nodes,
               part: FilePart | None = None) -> None:
    """
    Args:
      part: The part of `input_file` to import (see `stats.importers.file_split`), or
        None to import all of it.
    """
    super().__init__(input_file, graph_writer, nodes)
    self.part = part
    # Validated by validate_headers, which the runner calls before do_import.
    self.column_mappings, self.custom_dimensions = self._parse_column_mappings()
    self._custom_dim_cache: dict[tuple, str] = {}

  def do_import(self) -> None:
    self._write_observations()

  def validate_headers(self) -> list[FileValidationError]:
    mappings = self.get_column_mappings()
    if not mappings:
      return [missing_column_mappings_error(self.input_file.path)]
    errors = mapping_errors(self.input_file.path, mappings,
                            self.config.ignore_columns(self.input_file))
    if errors:
      return errors

    errors = self._validate_mappings(self.column_mappings,
                                     self.custom_dimensions)

    if errors:
      return errors

    actual_columns = read_csv_columns(self.input_file)
    if isinstance(actual_columns, FileValidationError):
      return [actual_columns]
    return column_coverage_errors(
        self.input_file.path, actual_columns,
        set(self.column_mappings.values()),
        set(self.config.ignore_columns(self.input_file)))

  def _parse_column_mappings(self) -> tuple[dict[str, str], list[str]]:
    config_mappings = self.get_column_mappings()
    column_mappings = {}
    custom_dimensions = []

    for key, physical_col in config_mappings.items():
      if key in STANDARD_PROPERTY_MAPPING:
        internal_col = STANDARD_PROPERTY_MAPPING[key]
        column_mappings[internal_col] = physical_col
      else:
        custom_dimensions.append(key)
        column_mappings[key] = physical_col

    return column_mappings, custom_dimensions

  def _validate_mappings(
      self, column_mappings: dict[str, str],
      custom_dimensions: list[str]) -> list[FileValidationError]:
    errors = []
    for req_col in [
        constants.COLUMN_VARIABLE, constants.COLUMN_DATE, constants.COLUMN_VALUE
    ]:
      if req_col not in column_mappings:
        official_key = [
            k for k, v in STANDARD_PROPERTY_MAPPING.items() if v == req_col
        ][0]
        errors.append(
            FileValidationError(
                file=self.input_file.path,
                error_type=ValidationErrorType.MISSING_REQUIRED_COLUMNS,
                problem_columns=[official_key],
                error_message=
                f"Missing required column mapping for: '{official_key}'"))

    entity_dims_count = len(custom_dimensions)

    if entity_dims_count < 1:
      errors.append(
          FileValidationError(
              file=self.input_file.path,
              error_type=ValidationErrorType.INVALID_CONFIGURATION,
              error_message=
              "Invalid configuration: An observation must have at least one entity dimension. Please map 'dcid:observationAbout' or map at least one custom dimension in 'columnMappings'."
          ))
    if entity_dims_count > 3:
      errors.append(
          FileValidationError(
              file=self.input_file.path,
              error_type=ValidationErrorType.INVALID_CONFIGURATION,
              error_message=
              f"Invalid configuration: Too many entity dimensions mapped ({entity_dims_count}). A maximum of 3 entity dimensions (including 'dcid:observationAbout') is allowed."
          ))
    return errors

  def _write_observations(self) -> None:
    provenance = self.nodes.provenance_id(self.input_file)
    obs_props = ObservationProperties.new(
        self.config.observation_properties(self.input_file))
    # Only mapped columns are read, so an ignored column named like an internal
    # column (e.g. "unit") can't end up in the observations.
    mapped = list(self.column_mappings.values())

    with self._open_rows() as stream:
      # Read cells verbatim so IDs like "NA" (Namibia) aren't turned into NaN;
      # NA tokens are filtered only on the value column.
      reader = pd.read_csv(stream,
                           keep_default_na=False,
                           chunksize=10000,
                           dtype=str,
                           usecols=mapped)

      for chunk_df in reader:
        self.rows_read += len(chunk_df)
        if chunk_df.empty:
          continue
        # Rows whose value is empty or an NA token are missing values, not
        # observations, so they are dropped before validation.
        mapped_df = (self._apply_column_mappings(chunk_df).pipe(
            filter_invalid_observation_values).pipe(_apply_property_defaults,
                                                    obs_props))
        if self.validation:
          self.validation.observe(self._observation_nodes(mapped_df))
        observations_df = (mapped_df.pipe(
            self._serialize_custom_dimensions, obs_props.properties).pipe(
                self._ensure_entity_column).pipe(_strip_namespaces, provenance))
        observations_df = observations_df[constants.OBSERVATION_COLUMNS]
        self.counts = self.counts.add(self.count_observations(observations_df))
        self.graph_writer.write_observations(
            observations_df,
            self.input_file,
            entity_properties=self.custom_dimensions)

  def _observation_nodes(self, df: pd.DataFrame) -> list[Node]:
    """Converts a chunk of mapped rows into nodes, for validation."""
    # Chunks keep the row index of the stream they were read from (+2: the
    # header is row 1). A part numbers its rows from its start; the Runner
    # shifts them by the rows of the parts before it.
    rows = [i + 2 for i in df.index]
    return observation_nodes(df, self.input_file.path, self.column_mappings,
                             self.custom_dimensions, rows)

  def _open_rows(self):
    """Opens a text stream of the CSV header and the rows to import."""
    if self.part is None:
      return self.input_file.open_stream()
    return self.input_file.open_part_stream(self.part.header_end,
                                            self.part.start, self.part.end)

  def _apply_column_mappings(self, df: pd.DataFrame) -> pd.DataFrame:
    """Rename physical CSV columns to logical column names."""
    reverse_mappings = {v: k for k, v in self.column_mappings.items()}
    return df.rename(columns=reverse_mappings)

  def _serialize_custom_dimensions(
      self, df: pd.DataFrame, static_props: dict[str, str]) -> pd.DataFrame:
    """Serializes dynamic custom dimensions and merges them with static custom properties."""
    custom_cols = [dim for dim in self.custom_dimensions if dim in df.columns]

    if not custom_cols:
      df[constants.COLUMN_PROPERTIES] = (json.dumps(static_props)
                                         if static_props else "")
      return df

    # Rows repeat the same dimension values across chunks (e.g. places across
    # dates), so cache distinct combinations across chunks with a bounded dict.
    # Missing values become "", which serializing skips too, so that they
    # compare equal (NaN != NaN).
    cache = self._custom_dim_cache
    if len(cache) >= _MAX_CUSTOM_DIM_CACHE:
      cache.clear()
    col_lists = [df[c].tolist() for c in custom_cols]
    serialized = []
    for raw_values in zip(*col_lists):
      key = tuple(v if isinstance(v, str) else ("" if pd.isna(v) else str(v))
                  for v in raw_values)
      res = cache.get(key)
      if res is None:
        res = _serialize_row_dimensions(dict(zip(custom_cols, key)),
                                        static_props)
        cache[key] = res
      serialized.append(res)
    df[constants.COLUMN_PROPERTIES] = serialized
    return df.drop(columns=custom_cols)

  def _ensure_entity_column(self, df: pd.DataFrame) -> pd.DataFrame:
    """Ensures the logical 'entity' column exists in the DataFrame, even if empty."""
    if constants.COLUMN_ENTITY not in df.columns:
      df[constants.COLUMN_ENTITY] = None
    return df


def _serialize_row_dimensions(row: dict[str, object],
                              static_props: dict[str, str]) -> str:
  """Serializes a row's custom dimensions merged with `static_props` into JSON."""
  props = dict(static_props)
  for col, val in row.items():
    if pd.notna(val):
      cleaned = strip_namespace(str(val))
      if cleaned:
        props[col] = cleaned
  return json.dumps(props) if props else ""
