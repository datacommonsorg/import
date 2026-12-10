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
"""Container entrypoint for the simple stats importer (preprocessor)."""

import os
import sys


def main() -> None:
  input_dir = os.environ.get("INPUT_DIR", "")
  if not input_dir:
    print("INPUT_DIR not specified.", flush=True)
    sys.exit(1)

  output_dir = os.environ.get("OUTPUT_DIR", "")
  if not output_dir:
    print("OUTPUT_DIR not specified.", flush=True)
    sys.exit(1)

  print(f"INPUT_DIR={input_dir}", flush=True)
  print(f"OUTPUT_DIR={output_dir}", flush=True)

  workspace_dir = os.getcwd()
  dc_output_dir = f"{output_dir}/datacommons"

  simple_dir = os.path.join(workspace_dir, "import", "simple")
  os.chdir(simple_dir)
  if simple_dir not in sys.path:
    sys.path.insert(0, simple_dir)

  from absl import app
  from stats import main as stats_main

  def _run_stats(argv):
    stats_main.main(argv)
    print("Data loading complete.", flush=True)

  argv = [
      "stats.main",
      f"--input_dir={input_dir}",
      f"--output_dir={dc_output_dir}",
      *sys.argv[1:],
  ]
  app.run(_run_stats, argv=argv)


if __name__ == "__main__":
  main()
