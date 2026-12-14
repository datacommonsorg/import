# Node-level validation in the preprocessor (prototype)

> [!NOTE]
> Prototype, not for merge. The node engine lives in the Import Validation
> framework: [datacommonsorg/data#2549](https://github.com/datacommonsorg/data/pull/2549)
> (`tools/import_validation/nodes`; see its README). This document covers how the preprocessor plugs it in. Design:
> [DCP ingestion validation](https://docs.google.com/document/d/19Gqf6DJ1DMAaCqLOGi-laAfBYLFgV4L8p9rMM90lUuU/edit).

## How it plugs in

The preprocessor installs the engine from a pinned commit of the data repo
(`requirements.txt`), and validates every import against the built-in rules in
[`builtin_rules.json`](builtin_rules.json):

| Rule | Check |
|---|---|
| `dc.obs.required_props` | Every observation has `variableMeasured`, `observationAbout`, `observationDate` and `value` |
| `dc.obs.date_format` | `observationDate` is ISO-8601 (`YYYY`, `YYYY-MM`, `YYYY-MM-DD`) |
| `dc.obs.value_numeric` | `value` is a number |

```mermaid
sequenceDiagram
  participant R as Runner (main process)
  participant W as Worker (per file or part)
  participant E as NodeEngine
  R->>E: load_engine(): compile builtin_rules.json once
  R->>W: WorkerArgs(validation_engine)
  loop each chunk of rows / triples
    W->>W: convert to list[Node]
    W->>E: evaluate(nodes) -> BatchResult
    W->>W: merge into the task's result
    W->>W: write JSON-LD (skipped in a dry run)
  end
  W-->>R: ImportProcResult(validation, rows_read)
  R->>R: merge every task's result
  R->>E: finalize(merged) -> ValidationReport
  R->>R: ingestion report + validation_output.json
  R->>R: fail the run if an ERROR rule did not pass
```

1. **Compile once.** The `Runner` compiles the catalog when it starts and
   sends the engine to the workers in `WorkerArgs`.
2. **Convert and evaluate per chunk, in the workers.** Each importer converts
   the chunk it is about to write into `list[Node]` and calls
   `NodeValidation.observe` ([`node_validation.py`](node_validation.py)):
   - **Observation CSV rows** become `StatVarObservation` nodes, after column
     mappings and config defaults: `variable` → `variableMeasured`, entity
     columns (e.g. `observationAbout`) → references, `date` →
     `observationDate`, `value`, `unit`, `scalingFactor`,
     `measurementMethod`, `observationPeriod`. Each node has its file and
     spreadsheet row, and each value its CSV column. Rows whose value is
     empty or an NA token (`n/a`, `-`, ...) are missing values, dropped as
     before; everything else is validated, including rows that used to be
     written silently (e.g. without a date).
   - **Triples** (MCF files, entities CSVs) are grouped by subject into nodes:
     `typeOf` → types, `object_id` → REFERENCE, `object_value` → TEXT or
     NUMBER. They have the file as location, without a row.
3. **Merge.** Each worker returns its `BatchResult` in `ImportProcResult`;
   the `Runner` merges them as files finish. A split file's parts number
   their rows from the start of the part, so each part's result is shifted
   by the rows of the parts before it (`BatchResult.shift_rows`).
4. **Finalize and report.** After every file is read, the `Runner` finalizes
   the report. It's summarized in the ingestion report's `validation` block,
   and written in full as `validation_output.json` next to it.
5. **Collect, then fail.** If an `ERROR` rule didn't pass, the run fails
   after the reports are written, with one `DATA_VALIDATION_FAILED` error
   per rule in the handshake. Rules never stop a file early, so the report
   lists every violation in every file. (The writer's fail-fast check for
   non-numeric values is replaced by `dc.obs.value_numeric`.)

## Validation phase: a dry run

`--validate_only` runs the same import without writing JSON-LD, like
`INGESTION_MODE=DRY_RUN`: every file is read, converted and validated, the
reports are written, and the run passes or fails as it would on ingestion.

```shell
python3 -m stats.main --input_dir=<input> --output_dir=<output> \
  --imports=<import> --validate_only
```

## Sample report

From the seeded `testsuite/e2e/data_validation_failure` case (a missing date,
the date `2022/13` and the value `lots`), the ingestion report's `validation`
block:

```json
{
  "passed": false,
  "rules": [
    {
      "ruleId": "dc.obs.required_props", "validator": "PROPERTY_CHECK",
      "severity": "ERROR", "status": "FAILED", "checked": 20, "violations": 1,
      "message": "",
      "samples": [{"file": "data.csv", "row": 3, "column": "year",
                   "message": "missing observationDate"}]
    },
    {
      "ruleId": "dc.obs.date_format", "validator": "PROPERTY_CHECK",
      "severity": "ERROR", "status": "FAILED", "checked": 4, "violations": 1,
      "message": "",
      "samples": [{"file": "data.csv", "row": 4, "column": "year",
                   "message": "observationDate '2022/13' is not an ISO-8601 date"}]
    },
    {
      "ruleId": "dc.obs.value_numeric", "validator": "PROPERTY_CHECK",
      "severity": "ERROR", "status": "FAILED", "checked": 5, "violations": 1,
      "message": "",
      "samples": [{"file": "data.csv", "row": 5, "column": "count",
                   "message": "value 'lots' is not a number"}]
    }
  ]
}
```

and the handshake errors:

```json
{"file": "data.csv", "errorType": "DATA_VALIDATION_FAILED", "problemColumns": ["year"],
 "errorMessage": "Rule dc.obs.required_props FAILED: 1 of 20 checked, e.g. missing observationDate (data.csv, row 3)"}
```

## How Base DC would use it

Base DC's ET pipeline on Airflow runs the preprocessor with `--validate_only`
on Cloud Batch as the **last step of the DAG**, once the import's CSVs and
`config.json` (or MCF) are ready. A failed step means the data needs fixing:
the report says which rules failed, how often and where. A pass means the
same checks will pass when the data is loaded into DCP, because the same
preprocessor and rules run again then.

## What's next

- Import-specific rules next to the built-in ones (today's
  `validation_config.json` format), loaded with the import's `config.json`.
- `REFERENCE_EXISTS` with a Mixer resolver at finalize, and schema
  conformance as a warning.
- The summary and differ checks (StatVar summary, deletion checks) as
  rules of the same report.
- Evaluating rules column-wise on each chunk, for the largest imports.
