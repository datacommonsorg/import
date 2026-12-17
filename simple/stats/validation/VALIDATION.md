# Node-level validation in the preprocessor (prototype)

> [!NOTE]
> Prototype, not for merge. The node engine lives in the Import Validation
> framework: [datacommonsorg/data#2549](https://github.com/datacommonsorg/data/pull/2549)
> (`tools/import_validation/nodes`; see its README). This document covers how the preprocessor plugs it in. Design:
> [DCP ingestion validation](https://docs.google.com/document/d/19Gqf6DJ1DMAaCqLOGi-laAfBYLFgV4L8p9rMM90lUuU/edit).

## How it plugs in

The preprocessor installs the engine from a pinned commit of the data repo
(`requirements.txt`) and validates every import against the rules in
[`builtin_rules.json`](builtin_rules.json), written in the engine's JSON rule
language. A rule says: **when** a node matches, these properties are
**required** and each must pass its checks, ANDed in order:

```json
{
  "id": "dc.obs.value",
  "description": "Every observation has one numeric value.",
  "severity": "ERROR",
  "when": {"typeOf": "StatVarObservation"},
  "require": {"value": ["present", "single_value", "number"]}
}
```

Checks: `present`, `single_value`, `number`, `iso_date`, `reference`, `url`,
`ref_exists`, `{"one_of": [...]}` and `{"regex": "..."}`; see the engine's
README for the grammar. The built-in rules:

| Rule | When | Requires | Severity |
|---|---|---|---|
| `dc.node.type` | every node | `typeOf`: present | WARNING |
| `dc.obs.variable_measured` | `StatVarObservation` | `variableMeasured`: present, single_value, reference | ERROR |
| `dc.obs.observation_about` | `StatVarObservation` | `observationAbout`: present, single_value, reference | ERROR |
| `dc.obs.observation_date` | `StatVarObservation` | `observationDate`: present, single_value, iso_date | ERROR |
| `dc.obs.value` | `StatVarObservation` | `value`: present, single_value, number | ERROR |
| `dc.obs.optional_properties` | `StatVarObservation` | if given: `unit`, `measurementMethod` single references; `scalingFactor` a single number; `observationPeriod` a single `P<n>Y/M/W/D` | ERROR |
| `dc.sv.population_type` | `StatisticalVariable` | `populationType`: present, single_value, reference | ERROR |
| `dc.sv.measured_property` | `StatisticalVariable` | `measuredProperty`: present, single_value, reference | ERROR |
| `dc.sv.stat_type` | `StatisticalVariable` | `statType`: present, single_value, one_of the known stat types | ERROR |
| `dc.sv.constraint_properties` | `StatisticalVariable` | `constraintProperties`: present (advisory) | WARNING |
| `dc.provenance.source` | `Provenance` | `source`: single_value, reference; `url`: single_value, url | ERROR |

`dc.node.type` only warns because an MCF block may add properties to a node
that another block or file types. Nodes are validated as each chunk holds
them, so such nodes are checked block by block.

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
   - **Observation CSV rows** are validated as `StatVarObservation` via the
     engine's columnar fast-path (`NodeValidation.observe_observations` →
     `NodeEngine.evaluate_columns`), after column mappings, config defaults,
     and namespace stripping: `variable` → `variableMeasured`, entity columns
     (e.g. `observationAbout`) → references, `date` → `observationDate`,
     `value`, `unit`, `scalingFactor`, `measurementMethod`,
     `observationPeriod`. This avoids per-row `Node`/`Value`/`SourceLocation`
     allocations on the happy path while producing the exact same counts,
     samples, and locations (file, spreadsheet row, CSV column). Rows whose
     value is empty or an NA token (`n/a`, `-`, ...) are missing values,
     dropped as before; everything else is validated, including rows that used
     to be written silently (e.g. without a date).
   - **Triples** (MCF files, entities CSVs) are grouped by subject into nodes:
     `typeOf` → types, `object_id` → REFERENCE, `object_value` → TEXT or
     NUMBER. They have the file as location, without a row. Provenance and
     Source nodes from MCF are validated too.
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
   non-numeric values is replaced by `dc.obs.value`.)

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
the date `2022/13` and the value `lots`), the failed rules in the ingestion
report's `validation` block (the other 9 rules passed):

```json
{
  "passed": false,
  "rules": [
    {
      "ruleId": "dc.obs.observation_date",
      "description": "Every observation has one ISO-8601 date: YYYY, YYYY-MM or YYYY-MM-DD.",
      "severity": "ERROR", "status": "FAILED", "checked": 5, "violations": 2,
      "message": "",
      "samples": [
        {"file": "data.csv", "row": 3, "column": "year",
         "message": "missing observationDate"},
        {"file": "data.csv", "row": 4, "column": "year",
         "message": "observationDate '2022/13' is not an ISO-8601 date"}
      ]
    },
    {
      "ruleId": "dc.obs.value",
      "description": "Every observation has one numeric value.",
      "severity": "ERROR", "status": "FAILED", "checked": 5, "violations": 1,
      "message": "",
      "samples": [{"file": "data.csv", "row": 5, "column": "count",
                   "message": "value 'lots' is not a number"}]
    }
  ]
}
```

and the first handshake error:

```json
{"file": "data.csv", "errorType": "DATA_VALIDATION_FAILED", "problemColumns": ["year"],
 "errorMessage": "Rule dc.obs.observation_date FAILED: 2 of 5 checked, e.g. missing observationDate (data.csv, row 3)"}
```

## How Base DC would use it

Base DC's ET pipeline on Airflow runs the preprocessor with `--validate_only`
on Cloud Batch as the **last step of the DAG**, once the import's CSVs and
`config.json` (or MCF) are ready. A failed step means the data needs fixing:
the report says which rules failed, how often and where. A pass means the
same checks will pass when the data is loaded into DCP, because the same
preprocessor and rules run again then.

## What's next

- Import-specific rules in the same JSON language next to the built-in ones,
  loaded with the import's `config.json`.
- `REFERENCE_EXISTS` with a Mixer resolver at finalize, and schema
  conformance as a warning.
- The summary and differ checks (StatVar summary, deletion checks) as
  rules of the same report.
