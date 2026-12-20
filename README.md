# typedb-graph-validator (TGV)

[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue.svg)](https://www.python.org/downloads/)
[![TypeDB 3.x / TypeQL 3](https://img.shields.io/badge/TypeDB-3.x%20%7C%20TypeQL%203-blueviolet.svg)](https://typedb.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

Real-time **continuous-import validator, 5-way issue triage, and actionable resolution reporter** for **TypeDB 3.x (TypeQL 3)** — designed as the slim runtime companion to [`typedb-schema-validator` (TSV)](https://github.com/drpaur/TSV---TypeDB-Schema-Validator).

## Two-Pipeline Architecture (TSV → TGV → TSV)

1. **TSV (Design / CI — TBox):** Validates your `.tql` schema (TypeQL 3 grammar, OWL 2 DL/HermiT, Clingo ASP/MUS, Z3 SMT, DFA `@regex`, live Docker) and exports a `schema_hash`-pinned **`policy_bundle.json`**.
2. **TGV (Ingestion Runtime — ABox + RBox):** Consumes `policy_bundle.json` with a **slim runtime footprint** (`clingo`, `clingexplaid`, `PyYAML`, `typedb-driver` — **no Z3, no Owlready2, no Java, no Docker**), validates continuous micro-batch imports, triages every record into 5 dispositions, and emits **Markdown & JSON reports explaining what failed and how to fix it**.
3. **Feedback Loop:** Systematic schema gaps detected by TGV are aggregated into `proposed_schema_patch.tql`, which you validate back through TSV (`--diff-base-path --require-additive --require-new-min-zero`) before applying.

## Five-Way Issue Triage

| Disposition | Meaning | Automatic Handling / Fix Guidance |
| :--- | :--- | :--- |
| **`ACCEPT`** | Valid under TBox, DAG, and RBox rules | Commits to TypeDB, updates DAG index & known keys, triggers auto-replay of waiting records |
| **`DEFER`** | Missing referenced entity/relation keys (out-of-order import) | Parked in WAL-mode `SQLiteTriageStore` indexed by `dep_key`; auto-replayed when keys arrive; report lists top blocking keys |
| **`QUARANTINE`** | Structurally valid, epistemic conflict with existing data | Isolated with conflicting record IDs and decoded `clingexplaid` MUS trace for curation/context qualification |
| **`SCHEMA_CHANGE_CANDIDATE`** | Systematic TBox gap (unknown `@values`, missing `owns`/`plays`, `@card` upper bound hit) | Deduplicated into ranked `SchemaGapProposal`s + parseable `proposed_schema_patch.tql` + TSV back-check command |
| **`REJECT`** | Genuinely invalid data (`@regex`, `@range`, value type, mandatory attr/role, irreflexivity, asymmetry, DAG cycle, unresolved at flush) | Dropped with exact `reason_code`, cycle path / MUS trace, and ETL fix action |

## Quick Start

### 1. Install

Install directly from GitHub:

```bash
pip install git+https://github.com/drpaur/TGV---TypeDB-Graph-Validator.git
```

Or clone and install in editable development mode:

```bash
git clone https://github.com/drpaur/TGV---TypeDB-Graph-Validator.git
cd TGV---TypeDB-Graph-Validator
pip install -e ".[dev]"
```

### 2. Generate a Policy Bundle with TSV

```bash
typeql-validator path/to/schema \
  --rbox-rules path/to/rbox_rules.yaml \
  --emit-policy-bundle policy_bundle.json
```

### 3. Validate Continuous Imports with TGV

```bash
tgv-validator \
  --policy-bundle policy_bundle.json \
  --ingest-jsonl examples/simple_social/sample_ingest.jsonl \
  --batch-size 2000 \
  --triage-db triage.sqlite \
  --export-dir triage_out \
  --flush-deferred \
  --schema-hint path/to/schema \
  --format both -o tgv_report.md --json-output tgv_report.json
```

### 4. Validate Proposed Schema Changes Back Through TSV

```bash
typeql-validator path/to/schema triage_out/proposed_schema_patch.tql \
  --diff-base-path path/to/schema \
  --require-additive --require-new-min-zero
```

### 5. In-Process Python SDK

```python
from typedb_graph_validator import (
    DeltaBatch,
    DeltaGate,
    DeltaRecord,
    SQLiteTriageStore,
    load_policy_bundle,
)

bundle = load_policy_bundle("policy_bundle.json")
gate = DeltaGate(bundle, store=SQLiteTriageStore("triage.sqlite"))
verdict = gate.validate_batch(DeltaBatch("b1", [DeltaRecord.from_dict({...})]))
```

## Exit Codes

| Exit Code | Meaning |
| :--- | :--- |
| `0` | Clean run (`0` rejects; and `0` quarantines / schema candidates under `--strict`) |
| `1` | Issues found (`>= 1` `REJECT`, missing live bundle types, or warnings under `--strict`) |
| `2` | Invalid CLI arguments, unreadable bundle/JSONL, or forbidden port (`1728–1732`) |

## Testing

```bash
pytest -v
pytest -v -m "not live"
```
