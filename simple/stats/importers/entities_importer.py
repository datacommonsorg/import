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

import itertools
import logging

import pandas as pd
from stats.graph.data import FileValidationError
from stats.graph.data import PreprocessorError
from stats.graph.data import strip_namespace
from stats.graph.data import Triple
from stats.graph.nodes import Nodes
from stats.graph.util import has_namespace_prefix
from stats.importers.file_split import FilePart
from stats.importers.importer import column_coverage_errors
from stats.importers.importer import count_nodes_from_triples
from stats.importers.importer import Importer
from stats.importers.importer import mapping_errors
from stats.importers.importer import missing_column_mappings_error
from stats.importers.importer import read_csv_columns
from stats.report.model.summary import ValidationErrorType
from stats.writer.graph_writer import GraphWriter
from util.filesystem import File

# Properties whose columns give each row's DCID and type. Every entities CSV
# must map both; they are not written as properties.
_DCID_PROPERTY = "dcid"
_TYPE_OF_PROPERTY = "typeOf"
_INCLUDED_IN_PROPERTY = "includedIn"
_REQUIRED_PROPERTIES = (_DCID_PROPERTY, _TYPE_OF_PROPERTY)
# Most rows listed per column in an empty-value error.
_MAX_LISTED_ROWS = 10
_CHUNK_SIZE = 10000


def _missing_required_mappings_error(
    file_path: str, properties: set[str]) -> FileValidationError | None:
  """Returns the error if `properties` lacks `dcid` or `typeOf`, else None."""
  missing = [
      f"dcid:{prop}" for prop in _REQUIRED_PROPERTIES if prop not in properties
  ]
  if not missing:
    return None
  return FileValidationError(
      file=file_path,
      error_type=ValidationErrorType.INVALID_CONFIGURATION,
      problem_columns=missing,
      error_message=
      f"Missing required column mapping(s) for entities CSV file '{file_path}'"
      f" in config.json: {missing}. Map the column holding each row's DCID to"
      " 'dcid:dcid' and the column holding its type to 'dcid:typeOf'.")


def _empty_row_numbers(values: list[object], row_offset: int) -> list[int]:
  """Returns up to `_MAX_LISTED_ROWS` 1-based row numbers with empty values."""
  rows: list[int] = []
  for i, val in enumerate(values):
    if not isinstance(val, str) or not val.strip():
      rows.append(row_offset + i + 1)
      if len(rows) >= _MAX_LISTED_ROWS:
        break
  return rows


def _append_object_id_triples(triples: list[Triple], dcid: str, predicate: str,
                              val_str: str) -> None:
  """Appends object_id triple(s), splitting comma-separated entity references."""
  if "," in val_str:
    for part in val_str.split(","):
      triples.append(
          Triple(dcid, predicate, object_id=strip_namespace(part.strip())))
  else:
    triples.append(Triple(dcid, predicate, object_id=strip_namespace(val_str)))


class EntitiesImporter(Importer):
  """Imports a single entities input file.

  Key behaviors at this time:
  - `columnMappings` is required, and must map a `dcid:dcid` and a `dcid:typeOf` column: they give each row's DCID and type, so a row with either empty fails the file. Every other column must be mapped or ignored, and is encoded as property triples under its mapped predicate.
  - Cell values with a namespace prefix (e.g. `dcid:`) are entity references, encoded as object_id in the triples tables. Others are encoded as object_value.
    + Currently this importer does not resolve any entities and all entities are assumed to be pre-resolved into dcids.
    """

  def __init__(self,
               input_file: File,
               graph_writer: GraphWriter,
               nodes: Nodes,
               part: FilePart | None = None) -> None:
    super().__init__(input_file, graph_writer, nodes)
    self.part = part
    self.ignore_columns = self.config.ignore_columns(self.input_file)
    self.provenance_id = ""
    # Map from CSV column name to the predicate its values are written under.
    self.reverse_mappings = self.get_reverse_column_mappings()

  def do_import(self) -> None:
    self.provenance_id = self.nodes.provenance_id(self.input_file)
    self._write_row_entity_triples()

  def validate_headers(self) -> list[FileValidationError]:
    mappings = self.get_column_mappings()
    if not mappings:
      return [missing_column_mappings_error(self.input_file.path)]
    errors = mapping_errors(self.input_file.path, mappings, self.ignore_columns)
    if errors:
      return errors
    missing = _missing_required_mappings_error(
        self.input_file.path, set(self.reverse_mappings.values()))
    if missing:
      return [missing]
    actual_columns = read_csv_columns(self.input_file)
    if isinstance(actual_columns, FileValidationError):
      return [actual_columns]
    return column_coverage_errors(self.input_file.path, actual_columns,
                                  set(self.reverse_mappings),
                                  set(self.ignore_columns))

  def _open_stream(self):
    if self.part is None:
      return self.input_file.open_stream()
    return self.input_file.open_part_stream(self.part.header_end,
                                            self.part.start, self.part.end)

  def _check_required_values(self, required_columns: list[tuple[str, str,
                                                                list[object]]],
                             row_offset: int) -> None:
    """Raises PreprocessorError if any row in the chunk has no DCID or type."""
    problems = []
    for prop, column, values in required_columns:
      rows = _empty_row_numbers(values, row_offset)
      if rows:
        problems.append(f"column '{column}' (mapped to 'dcid:{prop}') at"
                        f" row(s) {rows}")
    if not problems:
      return
    raise PreprocessorError(
        f"Empty value(s) in entities CSV file '{self.input_file.path}': " +
        "; ".join(problems) + ". Rows are numbered from 1, the first row after"
        " the header. Every row needs a DCID and a type.",
        file_path=self.input_file.path)

  def _chunk_triples(self, chunk_df: pd.DataFrame, dcid_values: list[str],
                     type_values: list[str]) -> list[Triple]:
    """Converts a validated DataFrame chunk into entity triples."""
    prop_cols = [(col, self.reverse_mappings[col])
                 for col in chunk_df.columns
                 if col in self.reverse_mappings and
                 self.reverse_mappings[col] not in _REQUIRED_PROPERTIES]
    predicates = [pred for _, pred in prop_cols]
    col_lists = [chunk_df[col].tolist() for col, _ in prop_cols]
    row_prop_iter = zip(*col_lists) if col_lists else itertools.repeat(())

    provenance_id = self.provenance_id
    triples: list[Triple] = []
    for raw_dcid, raw_type, row_vals in zip(dcid_values, type_values,
                                            row_prop_iter):
      dcid = strip_namespace(raw_dcid)
      entity_type = strip_namespace(raw_type)
      triples.append(Triple(dcid, _TYPE_OF_PROPERTY, object_id=entity_type))
      if provenance_id:
        triples.append(
            Triple(dcid, _INCLUDED_IN_PROPERTY, object_id=provenance_id))
      for predicate, val in zip(predicates, row_vals):
        if not isinstance(val, str):
          continue
        if ":" in val and has_namespace_prefix(val):
          _append_object_id_triples(triples, dcid, predicate, val)
        else:
          triples.append(Triple(dcid, predicate, object_value=val))
    return triples

  def _write_row_entity_triples(self) -> None:
    column_by_property = {
        prop: col for col, prop in self.reverse_mappings.items()
    }
    dcid_col = column_by_property[_DCID_PROPERTY]
    type_col = column_by_property[_TYPE_OF_PROPERTY]
    usecols = list(self.reverse_mappings)

    total_rows = 0
    seen_nodes: set[tuple[str, str]] = set()
    with self._open_stream() as stream:
      reader = pd.read_csv(stream,
                           skipinitialspace=True,
                           dtype=str,
                           usecols=usecols,
                           chunksize=_CHUNK_SIZE)
      for chunk_df in reader:
        if chunk_df.empty:
          continue
        dcid_values = chunk_df[dcid_col].tolist()
        type_values = chunk_df[type_col].tolist()
        self._check_required_values([
            (_DCID_PROPERTY, dcid_col, dcid_values),
            (_TYPE_OF_PROPERTY, type_col, type_values),
        ], total_rows)
        triples = self._chunk_triples(chunk_df, dcid_values, type_values)
        self.counts = self.counts.add(
            count_nodes_from_triples(triples, seen_nodes))
        self.graph_writer.write_triples(triples, self.input_file)
        total_rows += len(chunk_df)
    logging.info("Read %s rows.", total_rows)
