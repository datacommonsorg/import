# Copyright 2023 Google Inc.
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

import logging
import os

from absl import app
from absl import flags

from stats import constants
from stats.logger import initialize_logger
from stats.multivm import Phase
from stats.runner import Runner

FLAGS = flags.FLAGS

flags.DEFINE_string("input_dir", constants.DEFAULT_INPUT_DIR,
                    "The input directory.")
flags.DEFINE_string("output_dir", constants.DEFAULT_OUTPUT_DIR,
                    "The output directory.")
flags.DEFINE_list(
    "imports", [],
    "Required. The imports to run: one or more comma-separated subdirectories"
    f" of input_dir, each with its own config.json, or {constants.ALL_IMPORTS}"
    " for every subdirectory that has one.")
flags.DEFINE_integer(
    "max_workers",
    None,
    "The maximum number of worker processes that import files concurrently. "
    "Defaults to the number of CPUs available to this process, or twice that "
    "(at most 32) when the input or output is on GCS; see "
    "worker_pool.default_max_workers. Lower it to reduce peak memory, since each "
    "worker holds the data of the file it is importing.",
    lower_bound=1,
)
flags.DEFINE_integer(
    "split_file_bytes",
    None,
    "Files larger than this many bytes are imported in parts, in parallel: up "
    "to one part per worker, each at least a quarter of this size. Defaults "
    "to 256 MiB; see file_split.num_parts.",
    lower_bound=1,
)
flags.DEFINE_integer(
    "shard_index",
    None,
    "0-based shard index for multi-VM Cloud Batch runs. Defaults to "
    "int(os.environ.get('BATCH_TASK_INDEX', 0)).",
    lower_bound=0,
)
flags.DEFINE_integer(
    "shard_count",
    None,
    "Total number of shards for multi-VM Cloud Batch runs (1 = single-VM). "
    "Defaults to int(os.environ.get('BATCH_TASK_COUNT', 1)).",
    lower_bound=1,
)
flags.DEFINE_enum(
    "phase",
    Phase.ALL.value,
    [p.value for p in Phase],
    "Execution phase: 'all' (single-VM), 'map', or 'reduce' (multi-VM).",
)
flags.DEFINE_string(
    "run_id",
    None,
    "Deterministic run ID shared across multi-VM map/reduce shards. Defaults "
    "to WORKFLOW_EXECUTION_ID or 'default'.",
)


def main(_):
  initialize_logger()
  logging.info("Starting stats data importer job.")

  shard_index = (FLAGS.shard_index if FLAGS.shard_index is not None else int(
      os.environ.get("BATCH_TASK_INDEX", 0)))
  shard_count = (FLAGS.shard_count if FLAGS.shard_count is not None else int(
      os.environ.get("BATCH_TASK_COUNT", 1)))

  Runner(
      input_dir_path=FLAGS.input_dir,
      output_dir_path=FLAGS.output_dir,
      import_names=FLAGS.imports,
      max_workers=FLAGS.max_workers,
      split_file_bytes=FLAGS.split_file_bytes,
      shard_index=shard_index,
      shard_count=shard_count,
      phase=FLAGS.phase,
      run_id=FLAGS.run_id,
  ).run()
  logging.info("Runner finished successfully.")


if __name__ == "__main__":
  app.run(main)
