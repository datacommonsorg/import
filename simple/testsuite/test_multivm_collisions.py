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
"""Unit and integration tests for multi-VM sharded preprocessing and hash-bucketed collisions."""

import concurrent.futures
import json
from pathlib import Path

import numpy as np
import pytest
from stats.runner import Runner
from stats.writer.obs_id_collisions import find_cross_file_collisions
from stats.writer.obs_id_collisions import merge_cross_file_collisions
from stats.writer.obs_id_collisions import NUM_HASH_BUCKETS
from stats.writer.obs_id_collisions import reduce_bucket_collisions
from stats.writer.obs_id_collisions import save_obs_ids
from stats.writer.obs_id_collisions import write_bucketed_obs_ids
from util.filesystem import open_dir


def _write_dataset(input_dir: Path, files: dict[str, str]) -> None:
  for rel_path, content in files.items():
    p = input_dir / rel_path
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(content, encoding="utf-8")


def _collect_jsonld_nodes(output_dir: Path) -> list[dict]:
  """Reads all JSON-LD nodes across every shard under `output_dir/jsonld/`."""
  nodes: list[dict] = []
  jsonld_root = output_dir / "jsonld"
  for p in sorted(jsonld_root.rglob("*.jsonld")):
    doc = json.loads(p.read_text(encoding="utf-8"))
    nodes.extend(doc.get("@graph", []))
  return sorted(nodes, key=lambda n: json.dumps(n, sort_keys=True))


def _read_normalized_report(output_dir: Path) -> dict:
  """Reads ingestion_report.json with volatile timestamp/path fields stripped."""
  report_path = output_dir / "preprocessor_reports" / "ingestion_report.json"
  report = json.loads(report_path.read_text(encoding="utf-8"))
  report["run"].pop("startTime", None)
  report["run"].pop("endTime", None)
  report["run"].pop("outputPath", None)
  return report


def _run_multivm(
    input_dir: Path,
    output_dir: Path,
    *,
    import_names: list[str],
    shard_count: int = 4,
    run_id: str = "test_run",
    max_workers: int = 2,
    split_file_bytes: int | None = None,
) -> Runner:
  """Runs `shard_count` map shards, then `shard_count` parallel reduce shards.

  Returns shard 0's reduce Runner (which holds the aggregated graph_writer).
  """
  for idx in range(shard_count):
    Runner(
        input_dir_path=str(input_dir),
        output_dir_path=str(output_dir),
        import_names=import_names,
        max_workers=max_workers,
        split_file_bytes=split_file_bytes,
        shard_index=idx,
        shard_count=shard_count,
        phase="map",
        run_id=run_id,
    ).run()

  # Map phase must not write the final ingestion report.
  assert not (output_dir / "preprocessor_reports" /
              "ingestion_report.json").exists()

  def _run_reduce(idx: int) -> Runner:
    runner = Runner(
        input_dir_path=str(input_dir),
        output_dir_path=str(output_dir),
        import_names=import_names,
        max_workers=max_workers,
        split_file_bytes=split_file_bytes,
        shard_index=idx,
        shard_count=shard_count,
        phase="reduce",
        run_id=run_id,
        reduce_wait_timeout_s=30.0,
    )
    runner.run()
    return runner

  with concurrent.futures.ThreadPoolExecutor(max_workers=shard_count) as pool:
    reduce_runners = list(pool.map(_run_reduce, range(shard_count)))

  return reduce_runners[0]


def test_hash_bucketed_collisions_parity_with_single_vm(tmp_path: Path):
  """4-shard hash-bucketed reduce matches find_cross_file_collisions exactly."""

  # Spread ids across multiple top-byte buckets (0x00, 0x01, 0x42, 0x80, 0xff).
  def _id(bucket: int, low: int) -> np.uint64:
    return np.uint64((bucket << 56) | low)

  # File 0 (split into 2 parts with a cross-part collision in bucket 0x01)
  f0_p0 = np.array(
      sorted([_id(0x00, 1),
              _id(0x01, 10),
              _id(0x42, 100),
              _id(0xff, 5)]),
      dtype=np.uint64,
  )
  f0_p1 = np.array(
      sorted([_id(0x01, 10), _id(0x80, 7)]),  # collides with f0_p0 on (0x01,10)
      dtype=np.uint64,
  )
  # File 1 collides with File 0 on (0x00, 1) and (0x42, 100)
  f1 = np.array(
      sorted([_id(0x00, 1), _id(0x42, 100),
              _id(0x80, 99)]),
      dtype=np.uint64,
  )
  # File 2 collides with File 0 & File 1 (3-way) on (0x42, 100), and with File 1 on (0x80, 99)
  f2 = np.array(
      sorted([_id(0x42, 100), _id(0x80, 99),
              _id(0xff, 5)]),
      dtype=np.uint64,
  )

  # Single-VM reference
  single_dir = tmp_path / "single"
  single_dir.mkdir()
  entries = [
      ("a.csv", f0_p0, 0, 0, 0),
      ("a.csv", f0_p1, 0, 1, 1),
      ("b.csv", f1, 1, 0, 2),
      ("c.csv", f2, 2, 0, 3),
  ]
  single_files: list[tuple[str, str]] = []
  for i, (name, arr, _, _, _) in enumerate(entries):
    p = str(single_dir / f"ids_{i}.npy")
    save_obs_ids(arr, p)
    single_files.append((name, p))
  expected = find_cross_file_collisions(single_files)

  # 4-shard hash-bucketed map -> reduce
  obs_ids_root = open_dir(str(tmp_path / "bucketed"), create=True)
  for _, arr, fid, pid, shard_idx in entries:
    write_bucketed_obs_ids(arr,
                           obs_ids_root,
                           shard_index=shard_idx,
                           file_id=fid,
                           part_index=pid)

  file_paths_by_id = {0: "a.csv", 1: "b.csv", 2: "c.csv"}
  shard_count = 4
  reduce_results = [
      reduce_bucket_collisions(
          obs_ids_root,
          [b for b in range(NUM_HASH_BUCKETS) if b % shard_count == s],
          file_paths_by_id,
      ) for s in range(shard_count)
  ]
  actual = merge_cross_file_collisions(reduce_results)

  assert actual.file_counts == expected.file_counts
  assert actual.file_counts == {"a.csv": 1, "b.csv": 2, "c.csv": 3}
  # Exact colliding filename attribution preserved for every file.
  assert any(
      "another part of the file" in s for s in actual.file_samples["a.csv"])
  assert all("'a.csv'" in s for s in actual.file_samples["b.csv"])
  assert any("'b.csv'" in s for s in actual.file_samples["c.csv"])
  assert any("'a.csv'" in s for s in actual.file_samples["c.csv"])


_PROVENANCE_MCF = """Node: dcid:TestSource
typeOf: dcs:Source
name: "Test Source"
url: "https://source.example.org"

Node: dcid:TestProvenance
typeOf: dcs:Provenance
name: "Test Provenance"
source: dcid:TestSource
"""


def _obs_config() -> dict:
  return {
      "inputFiles": [
          {
              "pattern": "*.mcf",
              "provenance": "dcid:TestProvenance",
          },
          {
              "pattern": "*.csv",
              "importType": "observations",
              "provenance": "dcid:TestProvenance",
              "columnMappings": {
                  "dcid:observationAbout": "about",
                  "dcid:variableMeasured": "variable",
                  "dcid:observationDate": "date",
                  "dcid:value": "value",
              },
          },
      ]
  }


def _multi_file_collision_dataset() -> dict[str, str]:
  """Dataset with MCF metadata, within-file, and cross-file (2-way & 3-way) collisions."""
  return {
      "imp1/config.json":
          json.dumps(_obs_config()),
      "imp1/provenance.mcf":
          _PROVENANCE_MCF,
      # Within-file duplicate: (country/USA, Count_Person, 2020) appears twice.
      # Cross-file seed: (country/CAN, Count_Person, 2020) also in b.csv and c.csv.
      "imp1/a.csv": ("about,variable,date,value\n"
                     "country/USA,Count_Person,2020,100\n"
                     "country/USA,Count_Person,2020,101\n"
                     "country/CAN,Count_Person,2020,200\n"
                     "country/GBR,Count_Person,2020,300\n"),
      # Collides with a.csv on CAN/2020 and GBR/2020; seeds FRA/2021 for d.csv.
      "imp1/b.csv": ("about,variable,date,value\n"
                     "country/CAN,Count_Person,2020,201\n"
                     "country/GBR,Count_Person,2020,301\n"
                     "country/FRA,Count_Person,2021,400\n"),
      # 3-way collision with a.csv & b.csv on CAN/2020; plus within-file dup on DEU/2022.
      "imp1/c.csv": ("about,variable,date,value\n"
                     "country/CAN,Count_Person,2020,202\n"
                     "country/DEU,Count_Person,2022,500\n"
                     "country/DEU,Count_Person,2022,501\n"),
      # Collides with b.csv on FRA/2021.
      "imp1/d.csv": ("about,variable,date,value\n"
                     "country/FRA,Count_Person,2021,401\n"
                     "country/JPN,Count_Person,2023,600\n"),
      # Clean file with no collisions at all.
      "imp1/e.csv": ("about,variable,date,value\n"
                     "country/AUS,Count_Person,2024,700\n"
                     "country/NZL,Count_Person,2024,800\n"),
  }


def test_multivm_4_shards_matches_single_vm_end_to_end(tmp_path: Path):
  """4-shard map/reduce matches single-VM on collisions, filenames, JSON-LD, and report."""
  input_dir = tmp_path / "input"
  single_out = tmp_path / "single_out"
  multi_out = tmp_path / "multi_out"
  _write_dataset(input_dir, _multi_file_collision_dataset())

  single_runner = Runner(
      input_dir_path=str(input_dir),
      output_dir_path=str(single_out),
      import_names=["imp1"],
      max_workers=2,
  )
  single_runner.run()

  multi_runner = _run_multivm(
      input_dir,
      multi_out,
      import_names=["imp1"],
      shard_count=4,
      run_id="e2e_parity",
      max_workers=2,
  )

  # 1. Exact same per-file collision counts (within-file + cross-file combined).
  expected_counts = dict(single_runner.graph_writer.file_collision_counts)
  actual_counts = dict(multi_runner.graph_writer.file_collision_counts)
  assert actual_counts == expected_counts
  assert actual_counts == {
      "a.csv": 1,  # 1 within-file dup
      "b.csv": 2,  # 2 cross-file collisions with a.csv
      "c.csv": 2,  # 1 within-file dup + 1 cross-file collision with b.csv
      "d.csv": 1,  # 1 cross-file collision with b.csv
  }
  assert "e.csv" not in actual_counts

  # 2. Exact colliding file attribution preserved in samples.
  for fname in expected_counts:
    assert fname in multi_runner.graph_writer.file_sample_collisions
    assert len(multi_runner.graph_writer.file_sample_collisions[fname]) == len(
        single_runner.graph_writer.file_sample_collisions[fname])
  assert all("'a.csv'" in s
             for s in multi_runner.graph_writer.file_sample_collisions["b.csv"])
  assert any("'b.csv'" in s
             for s in multi_runner.graph_writer.file_sample_collisions["c.csv"])
  assert all("'b.csv'" in s
             for s in multi_runner.graph_writer.file_sample_collisions["d.csv"])

  # 3. 100% identical JSON-LD observations and nodes.
  assert _collect_jsonld_nodes(multi_out) == _collect_jsonld_nodes(single_out)

  # 4. 100% identical ingestion report.
  assert _read_normalized_report(multi_out) == _read_normalized_report(
      single_out)


def test_multivm_4_shards_with_split_files_matches_single_vm(tmp_path: Path):
  """4-shard map/reduce with split_file_bytes=1 matches single-VM exactly."""
  input_dir = tmp_path / "input"
  single_out = tmp_path / "single_out"
  multi_out = tmp_path / "multi_out"

  files = _multi_file_collision_dataset()
  # Make a.csv large enough to split into multiple parts across shards, with
  # duplicate rows spanning different parts.
  extra_rows = "".join(
      f"country/X{i},Count_Person,2020,{i}\n" for i in range(40))
  files["imp1/a.csv"] = ("about,variable,date,value\n"
                         "country/USA,Count_Person,2020,100\n" + extra_rows +
                         "country/USA,Count_Person,2020,101\n"
                         "country/CAN,Count_Person,2020,200\n"
                         "country/GBR,Count_Person,2020,300\n")
  _write_dataset(input_dir, files)

  single_runner = Runner(
      input_dir_path=str(input_dir),
      output_dir_path=str(single_out),
      import_names=["imp1"],
      max_workers=2,
      split_file_bytes=1,
  )
  single_runner.run()

  multi_runner = _run_multivm(
      input_dir,
      multi_out,
      import_names=["imp1"],
      shard_count=4,
      run_id="split_parity",
      max_workers=2,
      split_file_bytes=1,
  )

  assert dict(multi_runner.graph_writer.file_collision_counts) == dict(
      single_runner.graph_writer.file_collision_counts)
  assert _collect_jsonld_nodes(multi_out) == _collect_jsonld_nodes(single_out)
  assert _read_normalized_report(multi_out) == _read_normalized_report(
      single_out)


def test_multivm_more_shards_than_files(tmp_path: Path):
  """Empty map shards (shard_count > num_files) complete cleanly and match single-VM."""
  input_dir = tmp_path / "input"
  single_out = tmp_path / "single_out"
  multi_out = tmp_path / "multi_out"
  _write_dataset(
      input_dir,
      {
          "imp1/config.json":
              json.dumps(_obs_config()),
          "imp1/provenance.mcf":
              _PROVENANCE_MCF,
          "imp1/only.csv": ("about,variable,date,value\n"
                            "country/USA,Count_Person,2020,1\n"
                            "country/USA,Count_Person,2020,2\n"),
      },
  )

  single_runner = Runner(
      input_dir_path=str(input_dir),
      output_dir_path=str(single_out),
      import_names=["imp1"],
      max_workers=1,
  )
  single_runner.run()

  multi_runner = _run_multivm(
      input_dir,
      multi_out,
      import_names=["imp1"],
      shard_count=4,
      run_id="sparse_shards",
      max_workers=1,
  )

  assert dict(multi_runner.graph_writer.file_collision_counts) == dict(
      single_runner.graph_writer.file_collision_counts)
  assert _collect_jsonld_nodes(multi_out) == _collect_jsonld_nodes(single_out)
  assert _read_normalized_report(multi_out) == _read_normalized_report(
      single_out)


def test_multivm_argument_validation(tmp_path: Path):
  with pytest.raises(ValueError, match="phase='map' or phase='reduce'"):
    Runner(str(tmp_path), str(tmp_path), shard_count=4, phase="all")
  with pytest.raises(ValueError, match="shard_index"):
    Runner(str(tmp_path),
           str(tmp_path),
           shard_index=4,
           shard_count=4,
           phase="map")
  with pytest.raises(ValueError, match="shard_count"):
    Runner(str(tmp_path), str(tmp_path), shard_count=0)
  with pytest.raises(ValueError, match="phase"):
    Runner(str(tmp_path), str(tmp_path), phase="invalid")


def test_sub_bucketed_reduce_matches_single_vm(tmp_path: Path, monkeypatch):
  """Sub-bucketing when a single hash bucket exceeds _BUCKET_SIZE preserves parity."""
  import stats.writer.obs_id_collisions as collisions_mod

  # Force sub-bucketing even on a small array (including top bucket 0xff).
  monkeypatch.setattr(collisions_mod, "_BUCKET_SIZE", 4)

  def _id(bucket: int, low: int) -> np.uint64:
    return np.uint64((bucket << 56) | low)

  f0 = np.array([_id(0xff, i) for i in (1, 2, 10, 20, 30, 40)], dtype=np.uint64)
  f1 = np.array([_id(0xff, i) for i in (2, 15, 20, 40, 50)], dtype=np.uint64)
  f2 = np.array([_id(0xff, i) for i in (20, 50, 60)], dtype=np.uint64)

  single_dir = tmp_path / "single"
  single_dir.mkdir()
  entries = [("a.csv", f0, 0, 0), ("b.csv", f1, 1, 1), ("c.csv", f2, 2, 2)]
  single_files: list[tuple[str, str]] = []
  for i, (name, arr, _, _) in enumerate(entries):
    p = str(single_dir / f"ids_{i}.npy")
    save_obs_ids(arr, p)
    single_files.append((name, p))
  expected = find_cross_file_collisions(single_files)

  obs_ids_root = open_dir(str(tmp_path / "bucketed"), create=True)
  for _, arr, fid, shard_idx in entries:
    write_bucketed_obs_ids(arr,
                           obs_ids_root,
                           shard_index=shard_idx,
                           file_id=fid)

  actual = reduce_bucket_collisions(obs_ids_root, [0xff], {
      0: "a.csv",
      1: "b.csv",
      2: "c.csv"
  })
  assert actual.file_counts == expected.file_counts
  assert actual.file_counts == {"b.csv": 3, "c.csv": 2}


def test_multivm_dry_run_writes_report_without_jsonld(tmp_path: Path,
                                                      monkeypatch):
  """Multi-VM DRY_RUN writes no JSON-LD shards but emits report & collisions."""
  monkeypatch.setenv("INGESTION_MODE", "DRY_RUN")
  input_dir = tmp_path / "input"
  multi_out = tmp_path / "multi_out"
  _write_dataset(input_dir, _multi_file_collision_dataset())

  multi_runner = _run_multivm(
      input_dir,
      multi_out,
      import_names=["imp1"],
      shard_count=2,
      run_id="dry_run_test",
      max_workers=1,
  )

  assert list((multi_out / "jsonld").rglob("*.jsonld")) == []
  assert dict(multi_runner.graph_writer.file_collision_counts) == {
      "a.csv": 1,
      "b.csv": 2,
      "c.csv": 2,
      "d.csv": 1,
  }
  report = _read_normalized_report(multi_out)
  assert report["run"]["mode"] == "DRY_RUN"
  assert report["run"]["status"] == "SUCCESS"


def test_batch_env_and_phase_forwarded_from_run_entrypoint(monkeypatch):
  """Container entrypoint forwards --phase and Cloud Batch env vars to Runner."""
  from unittest import mock

  import run as entrypoint

  monkeypatch.setenv("INPUT_DIR", "gs://bucket/in")
  monkeypatch.setenv("OUTPUT_DIR", "gs://bucket/out")
  monkeypatch.setenv("BATCH_TASK_INDEX", "3")
  monkeypatch.setenv("BATCH_TASK_COUNT", "16")
  monkeypatch.setenv("WORKFLOW_EXECUTION_ID", "wf-exec-123")

  captured = {}

  class _FakeRunner:

    def __init__(self, **kwargs):
      captured.update(kwargs)

    def run(self):
      captured["ran"] = True

  with mock.patch("stats.main.Runner", _FakeRunner):
    with pytest.raises(SystemExit) as exc:
      entrypoint.main(["--imports=imp1", "--phase=map"])

  assert exc.value.code in (None, 0)
  assert captured["ran"] is True
  assert captured["shard_index"] == 3
  assert captured["shard_count"] == 16
  assert captured["phase"] == "map"
