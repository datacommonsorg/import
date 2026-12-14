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
"""Multi-VM Cloud Batch map/reduce coordination helpers and manifests."""

from collections import Counter
from dataclasses import dataclass
from dataclasses import field
from enum import StrEnum
import json
import logging
import time

from stats.graph.data import ImportCounts
from stats.graph.data import Provenance
from stats.graph.data import Source
from stats.graph.data import Triple
from stats.report.model.summary import DateRange
from stats.writer.obs_id_collisions import CrossFileCollisions
from util.filesystem import Dir

MANIFESTS_DIR_NAME = "manifests"
REDUCE_DIR_NAME = "reduce"
OBS_IDS_DIR_NAME = "obs_ids"


class Phase(StrEnum):
  ALL = "all"
  MAP = "map"
  REDUCE = "reduce"


def shard_manifest_filename(shard_index: int) -> str:
  return f"shard_{shard_index:04d}.json"


def reduce_result_filename(shard_index: int) -> str:
  return f"reduce_shard_{shard_index:04d}.json"


def _serialize_triple(t: Triple) -> dict:
  return {
      "subject_id": t.subject_id,
      "predicate": t.predicate,
      "object_id": t.object_id,
      "object_value": t.object_value,
  }


def _deserialize_triple(d: dict) -> Triple:
  return Triple(
      subject_id=d["subject_id"],
      predicate=d["predicate"],
      object_id=d.get("object_id", ""),
      object_value=d.get("object_value", ""),
  )


def serialize_source(s: Source) -> dict:
  return {
      "id": s.id,
      "name": s.name,
      "url": s.url,
      "custom_triples": [_serialize_triple(t) for t in s.custom_triples],
      "import_folder": s.import_folder,
  }


def deserialize_source(d: dict) -> Source:
  return Source(
      id=d["id"],
      name=d["name"],
      url=d.get("url", ""),
      custom_triples=[
          _deserialize_triple(t) for t in d.get("custom_triples", [])
      ],
      import_folder=d.get("import_folder", ""),
  )


def serialize_provenance(p: Provenance) -> dict:
  return {
      "id": p.id,
      "source_id": p.source_id,
      "name": p.name,
      "url": p.url,
      "custom_triples": [_serialize_triple(t) for t in p.custom_triples],
  }


def deserialize_provenance(d: dict) -> Provenance:
  return Provenance(
      id=d["id"],
      source_id=d["source_id"],
      name=d["name"],
      url=d.get("url", ""),
      custom_triples=[
          _deserialize_triple(t) for t in d.get("custom_triples", [])
      ],
  )


def serialize_import_counts(counts: ImportCounts) -> dict:
  return {
      "observations": counts.observations,
      "date_range": (counts.date_range.model_dump()
                     if counts.date_range is not None else None),
      "nodes": counts.nodes,
      "nodes_by_type": dict(counts.nodes_by_type),
  }


def deserialize_import_counts(d: dict) -> ImportCounts:
  dr = d.get("date_range")
  return ImportCounts(
      observations=d.get("observations", 0),
      date_range=(DateRange.model_validate(dr) if dr is not None else None),
      nodes=d.get("nodes", 0),
      nodes_by_type=Counter(d.get("nodes_by_type", {})),
  )


@dataclass
class TaskSummaryRecord:
  """Per-file (or per-shard slice of a split file) counts from a map shard."""
  file_path: str
  folder: str
  provenance_id: str
  counts: ImportCounts

  def to_dict(self) -> dict:
    return {
        "file_path": self.file_path,
        "folder": self.folder,
        "provenance_id": self.provenance_id,
        "counts": serialize_import_counts(self.counts),
    }

  @classmethod
  def from_dict(cls, d: dict) -> "TaskSummaryRecord":
    return cls(
        file_path=d["file_path"],
        folder=d["folder"],
        provenance_id=d["provenance_id"],
        counts=deserialize_import_counts(d["counts"]),
    )


@dataclass
class ShardManifest:
  """Metadata written by one map shard for reduce & final aggregation."""
  shard_index: int
  shard_count: int
  jsonld_dir_name: str
  file_paths: dict[int, str] = field(default_factory=dict)
  processed_imports: list[str] = field(default_factory=list)
  file_collision_counts: dict[str, int] = field(default_factory=dict)
  file_sample_collisions: dict[str, list[str]] = field(default_factory=dict)
  sources: dict[str, Source] = field(default_factory=dict)
  provenances: dict[str, Provenance] = field(default_factory=dict)
  task_summaries: list[TaskSummaryRecord] = field(default_factory=list)

  def to_json(self) -> str:
    payload = {
        "shard_index": self.shard_index,
        "shard_count": self.shard_count,
        "jsonld_dir_name": self.jsonld_dir_name,
        "file_paths": {
            str(k): v for k, v in self.file_paths.items()
        },
        "processed_imports": sorted(self.processed_imports),
        "file_collision_counts": dict(self.file_collision_counts),
        "file_sample_collisions": dict(self.file_sample_collisions),
        "sources": {
            k: serialize_source(v) for k, v in self.sources.items()
        },
        "provenances": {
            k: serialize_provenance(v) for k, v in self.provenances.items()
        },
        "task_summaries": [s.to_dict() for s in self.task_summaries],
    }
    return json.dumps(payload, indent=2)

  @classmethod
  def from_json(cls, text: str) -> "ShardManifest":
    d = json.loads(text)
    return cls(
        shard_index=int(d["shard_index"]),
        shard_count=int(d["shard_count"]),
        jsonld_dir_name=d["jsonld_dir_name"],
        file_paths={
            int(k): v for k, v in d.get("file_paths", {}).items()
        },
        processed_imports=list(d.get("processed_imports", [])),
        file_collision_counts=dict(d.get("file_collision_counts", {})),
        file_sample_collisions=dict(d.get("file_sample_collisions", {})),
        sources={
            k: deserialize_source(v) for k, v in d.get("sources", {}).items()
        },
        provenances={
            k: deserialize_provenance(v)
            for k, v in d.get("provenances", {}).items()
        },
        task_summaries=[
            TaskSummaryRecord.from_dict(s) for s in d.get("task_summaries", [])
        ],
    )


def write_shard_manifest(staging_dir: Dir, manifest: ShardManifest) -> None:
  """Writes one map shard's manifest JSON under `staging_dir/manifests/`."""
  manifests_dir = staging_dir.open_dir(MANIFESTS_DIR_NAME, create=True)
  manifests_dir.open_file(shard_manifest_filename(manifest.shard_index)).write(
      manifest.to_json())


def read_all_shard_manifests(staging_dir: Dir,
                             shard_count: int) -> list[ShardManifest]:
  """Reads manifests for shards `0..shard_count-1`."""
  manifests_dir = staging_dir.open_dir(MANIFESTS_DIR_NAME, create=False)
  manifests: list[ShardManifest] = []
  for idx in range(shard_count):
    text = manifests_dir.open_file(shard_manifest_filename(idx)).read()
    manifests.append(ShardManifest.from_json(text))
  return manifests


def write_reduce_result(staging_dir: Dir, shard_index: int,
                        collisions: CrossFileCollisions) -> None:
  """Writes one reduce shard's collision JSON under `staging_dir/reduce/`."""
  reduce_dir = staging_dir.open_dir(REDUCE_DIR_NAME, create=True)
  payload = {
      "shard_index": shard_index,
      "file_counts": dict(collisions.file_counts),
      "file_samples": dict(collisions.file_samples),
  }
  reduce_dir.open_file(reduce_result_filename(shard_index)).write(
      json.dumps(payload, indent=2))


def _read_reduce_result(reduce_dir: Dir,
                        shard_index: int) -> CrossFileCollisions:
  d = json.loads(
      reduce_dir.open_file(reduce_result_filename(shard_index)).read())
  return CrossFileCollisions(
      file_counts=dict(d.get("file_counts", {})),
      file_samples=dict(d.get("file_samples", {})),
  )


def read_all_reduce_results(
    staging_dir: Dir,
    shard_count: int,
    wait_timeout_s: float = 0.0,
) -> list[CrossFileCollisions]:
  """Reads all `shard_count` reduce results, optionally waiting for peers."""
  reduce_dir = staging_dir.open_dir(REDUCE_DIR_NAME, create=False)
  deadline = time.monotonic() + max(0.0, wait_timeout_s)
  sleep_s = 0.05
  results: dict[int, CrossFileCollisions] = {}

  while True:
    missing: list[int] = []
    for idx in range(shard_count):
      if idx in results:
        continue
      try:
        results[idx] = _read_reduce_result(reduce_dir, idx)
      except (FileNotFoundError, json.JSONDecodeError):
        # On local disk, a peer shard's write may briefly appear empty/partial.
        missing.append(idx)
    if not missing:
      return [results[idx] for idx in range(shard_count)]
    remaining = deadline - time.monotonic()
    if remaining <= 0:
      raise TimeoutError(
          f"Timed out waiting for reduce shard results: missing shards {missing}"
      )
    logging.info("Waiting for reduce shards %s (%.1fs remaining)...", missing,
                 remaining)
    time.sleep(min(sleep_s, remaining))
    sleep_s = min(1.0, sleep_s * 2.0)
