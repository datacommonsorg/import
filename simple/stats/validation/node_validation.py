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

from import_validation.nodes import BatchResult
from import_validation.nodes import Node
from import_validation.nodes import NodeEngine
from import_validation.nodes import SourceLocation
from import_validation.nodes import Value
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


# Observation columns: the property each holds and how its cells are read.
_OBSERVATION_PROPERTIES: dict[str,
                              tuple[str,
                                    Callable[[str, str | None], Value]]] = {
                                        constants.COLUMN_VARIABLE:
                                            ("variableMeasured", _reference),
                                        constants.COLUMN_DATE:
                                            ("observationDate", _text),
                                        constants.COLUMN_VALUE:
                                            ("value", _literal),
                                        constants.COLUMN_UNIT:
                                            ("unit", _reference),
                                        constants.COLUMN_SCALING_FACTOR:
                                            ("scalingFactor", _literal),
                                        constants.COLUMN_MEASUREMENT_METHOD:
                                            ("measurementMethod", _reference),
                                        constants.COLUMN_OBSERVATION_PERIOD:
                                            ("observationPeriod", _text),
                                    }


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
      prop, read = _OBSERVATION_PROPERTIES[column]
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

  def observe(self, nodes: list[Node]) -> None:
    """Validates `nodes` together and folds the result into `self.result`."""
    if nodes:
      self.result = self.result.merge(self._engine.evaluate(nodes))
