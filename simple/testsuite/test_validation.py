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
"""
Node-level validation (PROTOTYPE): the built-in rules, run on every import.

The rules are in stats/validation/builtin_rules.json. Each test checks the
`validation` block of the ingestion report (and validation_output.json): per
rule, its status, counts and samples with file, row and column. ERROR rules
that fail make the run fail once every file is read, with one
DATA_VALIDATION_FAILED handshake error per rule. See
stats/validation/VALIDATION.md.
"""

import json
import os

from testsuite.lib import builders as b
from testsuite.lib import run as runlib

_RULES_PATH = os.path.join(os.path.dirname(__file__), "..", "stats",
                           "validation", "builtin_rules.json")
_E2E_DIR = os.path.join(os.path.dirname(__file__), "e2e")


def _rule_ids() -> list[str]:
  with open(_RULES_PATH, encoding="utf-8") as f:
    return [r["id"] for r in json.load(f)["rules"]]


def _rules(result: b.Result) -> dict[str, dict]:
  """The validation results of the run, by rule ID."""
  validation = result.output["ingestion_report"]["validation"]
  return {r["ruleId"]: r for r in validation["rules"]}


def _samples(rule: dict) -> list[tuple]:
  return [
      (s["file"], s["row"], s["column"], s["message"]) for s in rule["samples"]
  ]


def test_clean_rows_pass():
  result = b.run_csv(b.csv_file(b.obs_row(), b.obs_row("country/CAN")))
  assert result.error is None
  rules = _rules(result)
  assert list(rules) == _rule_ids()
  assert {r["status"] for r in rules.values()} == {"PASSED"}
  assert rules["dc.obs.value"]["checked"] == 2
  # The shared provenance.mcf is validated too.
  assert rules["dc.provenance.source"]["checked"] == 2
  output = result.output["validation_output"]
  assert output["passed"] is True
  assert [r["rule_id"] for r in output["results"]] == _rule_ids()


def test_bad_rows_are_reported_with_their_location():
  result = b.run_csv(
      b.csv_file(b.obs_row(), b.obs_row(date=""), b.obs_row(date="2020/13"),
                 b.obs_row(value="lots")))
  b.assert_fails(result,
                 "PreprocessorError",
                 "Data validation failed: Rule dc.obs.observation_date FAILED",
                 handshake_error_types=("DATA_VALIDATION_FAILED",))
  rules = _rules(result)
  assert result.output["ingestion_report"]["validation"]["passed"] is False
  assert _samples(rules["dc.obs.observation_date"]) == [
      ("case.csv", 3, "date", "missing observationDate"),
      ("case.csv", 4, "date",
       "observationDate '2020/13' is not an ISO-8601 date"),
  ]
  assert _samples(rules["dc.obs.value"]) == [("case.csv", 5, "value",
                                              "value 'lots' is not a number")]
  errors = result.output["handshake"]["errors"]
  assert [(e["file"], e["problemColumns"]) for e in errors
         ] == [("case.csv", ["date"]), ("case.csv", ["value"])]


def test_violations_in_every_file_are_collected_before_failing():
  result = b.run(
      {
          "case_a.csv": b.csv_file(b.obs_row(date="Jan 2020")),
          "case_b.csv": b.csv_file(b.obs_row(), b.obs_row(date="2020-13")),
      }, b.obs_config(b.OBS_MAPPINGS))
  assert result.error["type"] == "PreprocessorError"
  rule = _rules(result)["dc.obs.observation_date"]
  assert (rule["checked"], rule["violations"]) == (3, 2)
  assert [(s["file"], s["row"]) for s in rule["samples"]] == [("case_a.csv", 2),
                                                              ("case_b.csv", 3)]


def test_samples_are_capped_but_every_violation_is_counted():
  rows = [b.obs_row(f"country/C{i}", value=f"a{i}") for i in range(25)]
  result = b.run_csv(b.csv_file(*rows))
  rule = _rules(result)["dc.obs.value"]
  assert (rule["checked"], rule["violations"]) == (25, 25)
  assert [s["row"] for s in rule["samples"]] == list(range(2, 22))


def test_missing_values_are_not_observations():
  """Empty and NA values are dropped as today, before validation."""
  result = b.run_csv(
      b.csv_file(b.obs_row(), b.obs_row(value=""), b.obs_row(value="n/a")))
  assert result.error is None
  assert _rules(result)["dc.obs.value"]["checked"] == 1


def test_mcf_observations_are_validated():
  result = b.run_mcf(
      b.mcf_node("dcid:obs1",
                 typeOf="dcs:StatVarObservation",
                 variableMeasured="dcid:Count_Person",
                 observationAbout="dcid:country/USA",
                 value="1"))
  rule = _rules(result)["dc.obs.observation_date"]
  assert rule["status"] == "FAILED"
  assert _samples(rule) == [("nodes.mcf", None, None, "missing observationDate")
                           ]


def test_statistical_variables_are_validated():
  result = b.run_mcf(
      b.mcf_node("dcid:Count_Person",
                 typeOf="dcs:StatisticalVariable",
                 populationType="dcs:Person",
                 statType="dcs:totalValue"))
  b.assert_fails(result,
                 "PreprocessorError",
                 "Rule dc.sv.measured_property FAILED",
                 handshake_error_types=("DATA_VALIDATION_FAILED",))
  rules = _rules(result)
  assert _samples(rules["dc.sv.measured_property"]) == [
      ("nodes.mcf", None, None, "missing measuredProperty")
  ]
  [stat_type] = rules["dc.sv.stat_type"]["samples"]
  assert stat_type["message"].startswith(
      "statType 'totalValue' is not one of ['cumulativeValue',")


def test_warnings_are_reported_but_do_not_fail_the_run():
  """dc.sv.constraint_properties only warns: Count_Person has none."""
  result = b.run_mcf(
      b.mcf_node("dcid:Count_Person",
                 typeOf="dcs:StatisticalVariable",
                 populationType="dcs:Person",
                 measuredProperty="dcs:count",
                 statType="dcs:measuredValue"))
  assert result.error is None
  rule = _rules(result)["dc.sv.constraint_properties"]
  assert (rule["severity"], rule["status"]) == ("WARNING", "FAILED")
  assert result.output["ingestion_report"]["validation"]["passed"] is True


def test_validate_only_validates_but_writes_no_jsonld():
  kitchen_sink = runlib.run_preprocessor(os.path.join(_E2E_DIR, "kitchen_sink",
                                                      "input"),
                                         runner_kwargs={
                                             "import_names": ["kitchen_sink"],
                                             "validate_only": True
                                         }).output
  assert kitchen_sink["error"] is None
  assert not kitchen_sink["records"]
  report = kitchen_sink["ingestion_report"]
  assert report["run"]["mode"] == "DRY_RUN"
  assert report["validation"]["passed"] is True

  failure = runlib.run_preprocessor(
      os.path.join(_E2E_DIR, "data_validation_failure", "input"),
      runner_kwargs={
          "import_names": ["data_validation_failure"],
          "validate_only": True
      }).output
  assert failure["error"]["type"] == "PreprocessorError"
  assert not failure["records"]
  assert failure["ingestion_report"]["validation"]["passed"] is False


def test_columnar_observation_validation_matches_node_evaluation():
  import pandas as pd
  from stats.validation.node_validation import load_engine
  from stats.validation.node_validation import NodeValidation
  from stats.validation.node_validation import observation_nodes

  df = pd.DataFrame(
      {
          "variable": [
              "dcid:Count_Person", "", "dcid:", "dcid:Count_Person",
              "dcid:Count_Person"
          ],
          "dcid:observationAbout": [
              "dcid:geoId/06", "dcid:geoId/06", "dcid:geoId/06", "",
              "dcid:geoId/07"
          ],
          "date": ["2020", "2020-01", "2020/13", "", " 2021 "],
          "value": ["10", "abc", "inf", "42.5", "-3.2e1"],
          "unit": ["dcid:USD", "", "", "", "dcid:Person"],
          "scaling_factor": ["", "100", "bad", "", ""],
          "measurement_method": ["", "", "", "", ""],
          "observation_period": ["", "P1Y", "bad", "", ""],
      },
      index=[0, 2, 3, 5, 8],  # Non-contiguous index (simulates dropped NA rows)
  )
  col_map = {
      "variable": "var_col",
      "dcid:observationAbout": "place_col",
      "date": "date_col",
      "value": "val_col",
      "unit": "unit_col",
      "scaling_factor": "scale_col",
      "observation_period": "period_col",
  }
  entity_props = ["dcid:observationAbout"]
  engine = load_engine()

  via_nodes = NodeValidation(engine)
  rows = [i + 2 for i in df.index]
  via_nodes.observe(
      observation_nodes(df, "case.csv", col_map, entity_props, rows))

  via_columns = NodeValidation(engine)
  via_columns.observe_observations(df, "case.csv", col_map, entity_props)

  assert engine.finalize(via_columns.result).to_dict() == engine.finalize(
      via_nodes.result).to_dict()
