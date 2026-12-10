# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Unit tests for the container entrypoint (simple/run.py)."""

from unittest import mock

from absl import flags
import pytest
import run
from stats import main as stats_main

FLAGS = flags.FLAGS


def test_missing_input_dir_exits(monkeypatch, capsys):
  monkeypatch.delenv("INPUT_DIR", raising=False)
  monkeypatch.setenv("OUTPUT_DIR", "/tmp/out")

  with pytest.raises(SystemExit) as exc:
    run.main([])

  assert exc.value.code == 1
  assert "INPUT_DIR not specified." in capsys.readouterr().out


def test_missing_output_dir_exits(monkeypatch, capsys):
  monkeypatch.setenv("INPUT_DIR", "/tmp/in")
  monkeypatch.delenv("OUTPUT_DIR", raising=False)

  with pytest.raises(SystemExit) as exc:
    run.main([])

  assert exc.value.code == 1
  assert "OUTPUT_DIR not specified." in capsys.readouterr().out


@pytest.mark.parametrize(
    "cli_args",
    [
        ["--imports=my_import", "--max_workers=2"],
        ["bash", "./run.sh", "--imports=my_import", "--max_workers=2"],
        ["/bin/bash", "./run.sh", "--imports=my_import", "--max_workers=2"],
        ["bash", "run.sh", "--imports=my_import", "--max_workers=2"],
    ],
)
def test_invokes_stats_main_and_strips_legacy_shell_args(
    monkeypatch, capsys, cli_args
):
  monkeypatch.setenv("INPUT_DIR", "gs://bucket/in")
  monkeypatch.setenv("OUTPUT_DIR", "gs://bucket/out")

  captured = {}

  def fake_stats_main(_):
    captured["input_dir"] = FLAGS.input_dir
    captured["output_dir"] = FLAGS.output_dir
    captured["imports"] = list(FLAGS.imports)
    captured["max_workers"] = FLAGS.max_workers

  with mock.patch.object(stats_main, "main", side_effect=fake_stats_main):
    with pytest.raises(SystemExit) as exc:
      run.main(cli_args)

  assert exc.value.code in (None, 0)
  assert captured == {
      "input_dir": "gs://bucket/in",
      "output_dir": "gs://bucket/out/datacommons",
      "imports": ["my_import"],
      "max_workers": 2,
  }
  out = capsys.readouterr().out
  assert "INPUT_DIR=gs://bucket/in" in out
  assert "OUTPUT_DIR=gs://bucket/out" in out
  assert "Data loading complete." in out


def test_stats_main_failure_does_not_print_complete(monkeypatch, capsys):
  monkeypatch.setenv("INPUT_DIR", "gs://bucket/in")
  monkeypatch.setenv("OUTPUT_DIR", "gs://bucket/out")

  with mock.patch.object(stats_main, "main", side_effect=RuntimeError("boom")):
    with pytest.raises(RuntimeError, match="boom"):
      run.main(["--imports=my_import"])

  assert "Data loading complete." not in capsys.readouterr().out
