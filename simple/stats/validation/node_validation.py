# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Node-level validation of the data the preprocessor imports (PROTOTYPE).

Importers convert what they hold into `Node`s of the Import Validation node
engine (datacommonsorg/data tools/import_validation/nodes), chunk by chunk and
before any row is dropped, and evaluate them. Each worker returns its merged
`BatchResult`; the Runner merges them and finalizes the report. See
VALIDATION.md.
"""

from collections.abc import Callable
import os
from typing import Any

from import_validation.nodes import BatchResult
from import_validation.nodes import Node
from import_validation.nodes import NodeEngine
from import_validation.nodes import SourceLocation
from import_validation.nodes import Value
from import_validation.nodes import ValueKind
import pandas as pd
from stats import constants
from stats.graph.data import strip_namespace
from stats.graph.data import Triple

# The rules every import is validated against, in the node engine's JSON rule
# language.
BUILTIN_RULES_PATH = os.path.join(os.path.dirname(__file__),
                                  "builtin_rules.json")

STAT_VAR_OBSERVATION = "StatVarObservation"
_TYPE_OF = "typeOf"


def _reference(text: str, column: str | None) -> Value:
  return Value.reference(strip_namespace(text), column)


def _text(text: str, column: str | None) -> Value:
  return Value.text(text, column)


def _literal(text: str, column: str | None) -> Value:
  return Value.literal(text, column)


# Observation columns: the property each holds, how its cells are read for
# `list[Node]`, and its `ValueKind` for the columnar fast-path.
_OBSERVATION_PROPERTIES: dict[str,
                              tuple[str, Callable[[str, str | None], Value],
                                    ValueKind]] = {
                                        constants.COLUMN_VARIABLE:
                                            ("variableMeasured", _reference,
                                             ValueKind.REFERENCE),
                                        constants.COLUMN_DATE:
                                            ("observationDate", _text,
                                             ValueKind.TEXT),
                                        constants.COLUMN_VALUE:
                                            ("value", _literal, ValueKind.NUMBER
                                            ),
                                        constants.COLUMN_UNIT:
                                            ("unit", _reference,
                                             ValueKind.REFERENCE),
                                        constants.COLUMN_SCALING_FACTOR:
                                            ("scalingFactor", _literal,
                                             ValueKind.NUMBER),
                                        constants.COLUMN_MEASUREMENT_METHOD:
                                            ("measurementMethod", _reference,
                                             ValueKind.REFERENCE),
                                        constants.COLUMN_OBSERVATION_PERIOD:
                                            ("observationPeriod", _text,
                                             ValueKind.TEXT),
                                    }

# Columns whose namespaces/whitespace are already stripped by
# `_apply_property_defaults` + `_strip_namespaces` in VariablePerRowImporter.
_PRE_STRIPPED_COLUMNS = frozenset({
    constants.COLUMN_VARIABLE,
    constants.COLUMN_DATE,
    constants.COLUMN_VALUE,
    constants.COLUMN_UNIT,
    constants.COLUMN_SCALING_FACTOR,
    constants.COLUMN_MEASUREMENT_METHOD,
    constants.COLUMN_OBSERVATION_PERIOD,
})

# Max distinct raw reference strings cached across chunks of one task.
_MAX_REF_CACHE = 1 << 17


def _strip_one_ref(v: Any) -> str:
  if isinstance(v, str):
    s = v.strip()
    idx = s.find(":")
    return s[idx + 1:].strip() if idx != -1 else s
  if v is None or pd.isna(v):
    return ""
  s = str(v).strip()
  idx = s.find(":")
  return s[idx + 1:].strip() if idx != -1 else s


def _strip_namespace_values(series: pd.Series,
                            cache: dict[str, str] | None = None) -> list[str]:
  """Strips whitespace and namespace prefixes from a Series into a list."""
  raw = series.tolist()
  if cache is None:
    return [_strip_one_ref(v) for v in raw]
  out = list(map(cache.get, raw))
  if None in out:
    for i, cleaned in enumerate(out):
      if cleaned is None:
        cell = raw[i]
        stripped = _strip_one_ref(cell)
        if isinstance(cell, str):
          if len(cache) >= _MAX_REF_CACHE:
            cache.clear()
          cache[cell] = stripped
        out[i] = stripped
  return out


def _strip_text_values(series: pd.Series) -> list[str]:
  """Strips surrounding whitespace from a Series into a list."""
  return [
      v.strip() if isinstance(v, str) else
      ("" if v is None or pd.isna(v) else str(v).strip())
      for v in series.tolist()
  ]


def load_engine() -> NodeEngine:
  """Compiles the built-in rules. Raises ConfigError if they are invalid."""
  return NodeEngine.from_json(BUILTIN_RULES_PATH)


def _cell_text(cell: object) -> str:
  if isinstance(cell, str):
    return cell.strip()
  return "" if cell is None or pd.isna(cell) else str(cell).strip()


def observation_nodes(df: pd.DataFrame, file_path: str,
                      csv_columns: dict[str, str], entity_properties: list[str],
                      rows: list[int]) -> list[Node]:
  """Converts a chunk of observation rows into StatVarObservation nodes.

  Args:
    df: The rows, with columns renamed to the importer's logical columns
      (`variable`, `date`, ...) and entity dimensions named by their property
      (e.g. `dcid:observationAbout`).
    file_path: The input file, for locations.
    csv_columns: The CSV column of each logical column, for locations.
      Columns filled from config defaults have none.
    entity_properties: The entity dimension columns, e.g.
      ["dcid:observationAbout"]. Their values are references.
    rows: The spreadsheet row of each row of `df` (the header is row 1); for
      a part of a split file, counted from the start of the part.
  """
  readers = []  # (logical column, property, read cell)
  for column in df.columns:
    if column in _OBSERVATION_PROPERTIES:
      prop, read, _ = _OBSERVATION_PROPERTIES[column]
    elif column in entity_properties:
      prop, read = strip_namespace(column), _reference
    else:
      continue
    readers.append((column, prop, read))

  nodes = []
  cells_by_column = [df[column].tolist() for column, _, _ in readers]
  for i, cells in enumerate(zip(*cells_by_column)):
    properties = {
        prop: [read(_cell_text(cell), csv_columns.get(column))]
        for (column, prop, read), cell in zip(readers, cells)
    }
    nodes.append(
        Node(dcid="",
             types=(STAT_VAR_OBSERVATION,),
             properties=properties,
             location=SourceLocation(file_path, rows[i])))
  return nodes


def triple_nodes(triples: list[Triple], file_path: str) -> list[Node]:
  """Groups triples by subject into nodes.

  `object_id`s are references and `object_value`s literals. Triples have no
  row, so locations are the file only. A subject whose triples are split
  across chunks becomes one node per chunk.
  """
  by_subject: dict[str, list[Triple]] = {}
  for t in triples:
    by_subject.setdefault(t.subject_id, []).append(t)

  nodes = []
  for subject, subject_triples in by_subject.items():
    types = []
    properties: dict[str, list[Value]] = {}
    for t in subject_triples:
      if t.predicate == _TYPE_OF:
        types.append(strip_namespace(t.object_id or t.object_value))
        continue
      value = (Value.reference(strip_namespace(t.object_id))
               if t.object_id else Value.literal(t.object_value))
      properties.setdefault(t.predicate, []).append(value)
    nodes.append(
        Node(dcid=strip_namespace(subject),
             types=tuple(types),
             properties=properties,
             location=SourceLocation(file_path)))
  return nodes


class NodeValidation:
  """One worker task's validation: evaluates each chunk, merges the results."""

  def __init__(self, engine: NodeEngine) -> None:
    self._engine = engine
    self.result = BatchResult()
    self._ref_cache: dict[str, str] = {}

  def observe(self, nodes: list[Node]) -> None:
    """Validates `nodes` together and folds the result into `self.result`."""
    if nodes:
      self.result.merge_in_place(self._engine.evaluate(nodes))

  def observe_observations(
      self,
      df: pd.DataFrame,
      file_path: str,
      csv_columns: dict[str, str],
      entity_properties: list[str],
      *,
      pre_stripped: bool = False,
  ) -> None:
    """Validates a chunk of observation rows via the columnar fast-path.

    Produces the exact same `BatchResult` as `observe(observation_nodes(...))`
    without allocating per-row `Node`/`Value`/`SourceLocation` objects.
    """
    n = len(df)
    if n == 0:
      return

    columns: dict[str, Any] = {}
    value_kinds: dict[str, ValueKind] = {}
    column_names: dict[str, str | None] = {}
    entity_prop_set = set(entity_properties)

    for col in df.columns:
      if col in _OBSERVATION_PROPERTIES:
        prop, _, kind = _OBSERVATION_PROPERTIES[col]
        if pre_stripped and col in _PRE_STRIPPED_COLUMNS:
          columns[prop] = df[col]
        elif kind == ValueKind.REFERENCE:
          columns[prop] = _strip_namespace_values(df[col], self._ref_cache)
        else:
          columns[prop] = _strip_text_values(df[col])
        value_kinds[prop] = kind
        column_names[prop] = csv_columns.get(col)
      elif col in entity_prop_set:
        prop = strip_namespace(col)
        columns[prop] = _strip_namespace_values(df[col], self._ref_cache)
        value_kinds[prop] = ValueKind.REFERENCE
        column_names[prop] = csv_columns.get(col)

    if isinstance(df.index, pd.RangeIndex) and df.index.step == 1:
      row_offset = df.index.start + 2
      rows = None
    else:
      row_offset = 2
      rows = df.index.to_numpy(copy=False) + 2

    batch = self._engine.evaluate_columns(
        STAT_VAR_OBSERVATION,
        columns,
        num_rows=n,
        value_kinds=value_kinds,
        file=file_path,
        row_offset=row_offset,
        rows=rows,
        column_names=column_names,
    )
    self.result.merge_in_place(batch)
