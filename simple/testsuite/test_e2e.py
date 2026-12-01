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
End-to-end: these input files produce exactly this output, in every mode.

Each folder under e2e/ is one dataset:

  e2e/<name>/input/        the input directory: one subdirectory per import,
                           each with its config.json and data files
  e2e/<name>/run.json      description and "runner_kwargs", which name the
                           imports to run
  e2e/<name>/expected.json the canonical output (see lib/canonical.py):
                           every JSON-LD record per import folder, the
                           workflow handshake, the ingestion report and the
                           error, if any

Every dataset runs in every execution mode (lib/run.py), and each aspect of
the output is its own test, so a failure names the dataset, the mode and what
differs:

  test_e2e[kitchen_sink-gcs_input-records]

Modes must not change the output.

Every record is pinned to its import folder: "records.folders" in
expected.json is {folder: {kind: {@id: record}}}.

  pytest testsuite/test_e2e.py --update-expected -n 0   # rewrite expected.json
"""

import functools
import glob
import json
import os

import pytest
from testsuite.lib import canonical
from testsuite.lib import run

E2E_DIR = os.path.join(os.path.dirname(__file__), "e2e")
DATASETS = sorted(
    os.path.basename(os.path.dirname(p))
    for p in glob.glob(os.path.join(E2E_DIR, "*", "run.json")))
ASPECTS = ("records", "handshake", "ingestion_report", "error")

# Known bugs, as xfails. Strict ones fail with XPASS once fixed, so the entry
# must then be removed. Non-strict ones are for nondeterministic bugs.
# Keys: (dataset, mode, aspect); "*" matches any value.
KNOWN_ISSUES: dict[tuple[str, str, str], tuple[str, bool]] = {}

# Known bugs that every mode shares are written into expected.json instead, so
# the rest of the aspect is still checked (see "Known bugs" in README.md). The
# fix updates expected.json.
GOLDEN_BUGS: dict[str, str] = {}


def _known_issue(dataset: str, mode: str, aspect: str):
  for key in ((dataset, mode, aspect), (dataset, "*", aspect),
              (dataset, mode, "*"), ("*", mode, aspect)):
    if key in KNOWN_ISSUES:
      return KNOWN_ISSUES[key]
  return None


def _selected_modes(config) -> list[str]:
  value = config.getoption("--modes")
  return [m for m in value.split(",") if m] if value else list(run.ALL_MODES)


def pytest_generate_tests(metafunc):
  if {"dataset", "mode", "aspect"} <= set(metafunc.fixturenames):
    params = []
    for dataset in DATASETS:
      for mode in _selected_modes(metafunc.config):
        for aspect in ASPECTS:
          marks = []
          known = _known_issue(dataset, mode, aspect)
          if known:
            marks.append(pytest.mark.xfail(reason=known[0], strict=known[1]))
          params.append(
              pytest.param(dataset,
                           mode,
                           aspect,
                           marks=marks,
                           id=f"{dataset}-{mode}-{aspect}"))
    metafunc.parametrize("dataset,mode,aspect", params)


def _spec(dataset: str) -> dict:
  with open(os.path.join(E2E_DIR, dataset, "run.json"), encoding="utf-8") as f:
    return json.load(f)


@functools.lru_cache(maxsize=None)
def _output(dataset: str, mode: str, ingestion_mode: str | None = None) -> dict:
  """The dataset's output; `ingestion_mode`, if any, sets INGESTION_MODE."""
  spec = _spec(dataset)
  env = {"INGESTION_MODE": ingestion_mode} if ingestion_mode else None
  result = run.run_preprocessor(os.path.join(E2E_DIR, dataset, "input"),
                                mode,
                                runner_kwargs=spec.get("runner_kwargs"),
                                env=env)
  return result.output


def _expected_path(dataset: str) -> str:
  return os.path.join(E2E_DIR, dataset, "expected.json")


def _read_expected(dataset: str) -> dict:
  with open(_expected_path(dataset), encoding="utf-8") as f:
    return json.load(f)


def _write_expected(dataset: str) -> None:
  reference = _output(dataset, run.DEFAULT_MODE)
  expected = {
      "records": _records_view(reference["records"]),
      "handshake": reference["handshake"],
      "ingestion_report": reference["ingestion_report"],
      "error": reference["error"],
  }
  with open(_expected_path(dataset), "w", encoding="utf-8") as f:
    f.write(canonical.dumps(expected))


def _records_view(records: list) -> dict:
  """
  The expected.json view of records.

  {"folders": {folder: {kind: {@id: record}}}}; a record written more than
  once is a list of its copies.
  """
  folders = canonical.group_by_folder(records)
  for kinds in folders.values():
    for kind, by_id in kinds.items():
      kinds[kind] = {
          rid: copies[0] if len(copies) == 1 else sorted(copies, key=_dumps)
          for rid, copies in by_id.items()
      }
  return {"folders": folders}


def _dumps(record: dict) -> str:
  return json.dumps(record, sort_keys=True)


def _actual(output: dict, aspect: str):
  if aspect == "records":
    return _records_view(output["records"])
  return output[aspect]


def test_e2e(dataset: str, mode: str, aspect: str, update_expected: bool):
  if update_expected and mode == run.DEFAULT_MODE and aspect == ASPECTS[0]:
    _write_expected(dataset)
  if not os.path.exists(_expected_path(dataset)):
    pytest.fail(f"{_expected_path(dataset)} is missing; generate it with"
                " --update-expected -n 0 and review it")
  expected = _read_expected(dataset)[aspect]
  output = _output(dataset, mode)
  actual = _actual(output, aspect)
  if output["error"] and aspect != "error" and "_traceback" in output and (
      not expected_error(dataset)):
    pytest.fail(f"run failed:\n{output['_traceback']}", pytrace=False)
  if actual != expected:
    pytest.fail(f"{dataset} [{mode}] {aspect} differs from expected.json"
                f" (- expected, + actual):\n" +
                canonical.diff(expected, actual),
                pytrace=False)


def expected_error(dataset: str):
  path = _expected_path(dataset)
  if not os.path.exists(path):
    return None
  with open(path, encoding="utf-8") as f:
    return json.load(f).get("error")


@pytest.mark.parametrize("mode", run.ALL_MODES)
@pytest.mark.parametrize("dataset", DATASETS)
def test_dry_run_writes_no_jsonld(dataset: str, mode: str):
  """
  A dry run writes no JSON-LD, and otherwise the same output as expected.json.

  The handshake keeps its importList, which the workflow returns, and the
  report its counts; only the report's run mode differs.
  """
  expected = _read_expected(dataset)
  expected["ingestion_report"]["run"]["mode"] = "DRY_RUN"
  output = _output(dataset, mode, "DRY_RUN")
  assert output["records"] == []
  for aspect in ("handshake", "ingestion_report", "error"):
    assert output[aspect] == expected[aspect], aspect


@pytest.mark.parametrize("dataset", DATASETS)
def test_ingest_mode_matches_expected(dataset: str):
  """INGESTION_MODE=INGEST writes the same output as when it is unset."""
  expected = _read_expected(dataset)
  output = _output(dataset, run.DEFAULT_MODE, "INGEST")
  for aspect in ASPECTS:
    assert _actual(output, aspect) == expected[aspect], aspect
