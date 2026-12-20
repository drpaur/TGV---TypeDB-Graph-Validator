# typedb-graph-validator (TGV)

[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue.svg)](https://www.python.org/downloads/)
[![TypeDB 3.x / TypeQL 3](https://img.shields.io/badge/TypeDB-3.x%20%7C%20TypeQL%203-blueviolet.svg)](https://typedb.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![Status: Active Development (Alpha)](https://img.shields.io/badge/Status-Active%20Development%20(Alpha)-orange.svg)](#two-pipeline-architecture-tsv--tgv--tsv)

Real-time **continuous-import validator, 5-way issue triage, and actionable resolution reporter** for **TypeDB 3.x (TypeQL 3)** — designed as the slim runtime companion to [`typedb-schema-validator` (TSV)](https://github.com/drpaur/TSV---TypeDB-Schema-Validator).

![TypeDB Graph Validator (TGV) Pipeline](docs/tgv_pipeline.png)

> **Scope Note — TypeDB 3.x Native Checks & `typedb loader` vs. TGV:**
> TypeDB 3.x itself natively enforces types, `@abstract` instantiation, `owns`/`plays`/`relates`, value types, `@values`, `@regex`, `@range`, `@key`, `@unique`, and `@card` at write/commit time. TypeDB's official **`typedb loader`** also provides `--batch-rows` (default `1000`), `--parallel-batches`, resumable `checkpoint.json`, and `rejects.csv` / `rejects.log`.
>
> TGV complements rather than replaces them in **three key ways**:
> 1. **Preventing silent empty-`match` drops:** As documented in TypeDB's own loader guide, when a relation row's `match` references an entity/relation that has not been loaded yet, TypeDB treats the empty `match` as a successful zero-result query — it is **not** written to `rejects.csv` and quietly produces no relation. TGV checks every player key beforehand, parks missing references in **`DEFER`** (SQLite) with `top_blocking_dependencies`, and auto-replays them once dependencies arrive.
> 2. **Batch preservation & 5-way triage:** Tier 0 pre-flight filters bad records in memory before write transactions, separates systematic **`SCHEMA_CHANGE_CANDIDATE`** gaps (synthesizing a deduplicated `proposed_schema_patch.tql` for TSV back-checking) from hard **`REJECT`**s, and bisects any engine-level batch failure down to the single offending record.
> 3. **Invariants TypeDB cannot enforce natively:** cross-attribute & conditional rules (`conditional_owns`, `numeric_comparisons`), **instance-level RBox reasoning via Multi-Shot Clingo + `clingexplaid` MUS** (context-scoped mutual exclusion → `QUARANTINE`, irreflexivity, asymmetry), and **persistent global arbitrary-length DAG acyclicity** across restarts.

## Two-Pipeline Architecture (TSV → TGV → TSV)

1. **TSV (Design / CI — TBox):** Validates your `.tql` schema (TypeQL 3 grammar, OWL 2 DL/HermiT, Clingo ASP/MUS, Z3 SMT, DFA `@regex`, live Docker) and exports a `schema_hash`-pinned **`policy_bundle.json`**.
2. **TGV (Ingestion Runtime — ABox + RBox):** Consumes `policy_bundle.json` with a **slim runtime footprint** (`clingo`, `clingexplaid`, `PyYAML`, `typedb-driver` — **no Z3, no Owlready2, no Java, no Docker**), validates continuous micro-batch imports, triages every record into 5 dispositions, and emits **Markdown & JSON reports explaining what failed and how to fix it**.
3. **Feedback Loop:** Systematic schema gaps detected by TGV are aggregated into `proposed_schema_patch.tql`, which you validate back through TSV (`--diff-base-path --require-additive --require-new-min-zero`) before applying.

## Five-Way Issue Triage

| Disposition | Meaning | Automatic Handling / Fix Guidance |
| :--- | :--- | :--- |
| **`ACCEPT`** | Valid under TBox, DAG, and RBox rules | Commits to TypeDB via batched idempotent `put` (with bisect fallback), persists DAG edges / `@unique` values / `plays` counts, triggers auto-replay of waiting records |
| **`DEFER`** | Missing referenced entity/relation keys (out-of-order import) | Parked in WAL-mode `SQLiteTriageStore` indexed by `dep_key`; auto-replayed when keys arrive; report lists top blocking keys |
| **`QUARANTINE`** | Structurally valid, epistemic conflict with existing data | Isolated with conflicting record IDs and decoded `clingexplaid` MUS trace for curation/context qualification |
| **`SCHEMA_CHANGE_CANDIDATE`** | Systematic TBox gap (unknown `@values`, missing `owns`/`plays`, `@card` or `plays @card(..hi)` upper bound hit) | Deduplicated into ranked `SchemaGapProposal`s + parseable `proposed_schema_patch.tql` + TSV back-check command |
| **`REJECT`** | Genuinely invalid data (`@regex`, `@range`, value type, `@unique` collision, mandatory attr/role, conditional `owns`, numeric comparison, irreflexivity, asymmetry, DAG cycle, unresolved at flush) | Dropped with exact `reason_code`, cycle path / MUS trace, and ETL fix action |

## High-Throughput & Persistent Runtime Features (P0 + P1)

- **Batched disjunctive pair `READ` (`TypeDBNeighborhoodFetcher`):** Queries candidate RBox conflicts across live TypeDB using chunked disjunctive `{ $k1 == ...; $k2 == ...; } or ...;` reads (`pair_chunk_size=50`) instead of N+1 per-record queries, tracking `read_tx_count`.
- **Batched idempotent commits (`commit_accepted_to_typedb`):** Writes accepted records using TypeQL 3 idempotent `put` (or `insert` with `--no-idempotent`) in chunks of `--write-batch-size` (default `200`) with TypeDB 3's official **pipelined-promise batching** inside `TransactionType.WRITE` transactions, automatically bisecting any failing chunk down to the single offending record.
- **Persistent SQLite state across restarts (`SQLiteTriageStore`):** Persists `dag_edges`, `unique_values`, and `plays_counts` alongside deferred records, enforcing global DAG acyclicity, `@unique` collision checks, and finite `plays @card(..hi)` limits across process restarts.
- **Multi-core parallel validation (`PartitionedDeltaGate` / `--workers N`):** Deterministic `crc32` anchor-key partitioning across real `ProcessPoolExecutor` OS workers (Stage 1 parallel entities → Stage 2 anchor-partitioned relations with merged `known_keys` and coordinator global persistent DAG check).
- **Audit-only mode (`--read-only` / `read_only=True`):** Universal non-mutating check mode for external write loaders and CI dry-runs — forbids `--commit-live`, disables automatic replay, and emits only verdicts, per-reason counts, and candidate patch templates.

## OWL / OBO 6 Import-Trap Guards (Opt-In via `owl_import_guards`)

When importing OWL/OBO/SNOMED/UMLS concepts as ABox entities inside a TypeDB 3.x n-ary hypergraph, TSV (`extract_owl_import_guards` in `layer2_owl.py` + `policy_bundle.py`) extracts DL metadata directly from RDF/XML `.owl` files (zero JVM overhead) — including a zero-inclusive 15-key **`owl_axiom_census`** (`gci_axioms`, `nested_anonymous_fillers`, `cardinality_restrictions`, `has_value_restrictions`, `complement_of_axioms`, `union_of_axioms`, `one_of_axioms`, `annotated_axioms`, etc.) — and pins it into `policy_bundle.json`, while TGV enforces all 6 guards in real time (Tier 0 + Multi-Shot Clingo + `clingexplaid` MUS; example in [`examples/owl_import_traps/`](examples/owl_import_traps/)).

**Safety & class-only configuration knobs:**
- **Fail-fast attribute checks:** Any explicitly configured guard attribute missing from `bundle.types` raises `ValueError` at initialization instead of silently turning a guard into a no-op.
- **`default_epistemic_level` / `default_quantifier`:** Supports class-only ontologies (`default_epistemic_level: "tbox_class"`) without requiring a redundant attribute on every relation.
- **`allow_reflexive_relations`:** Skips reflexive self-loops (e.g., reflexive `part_of`) in the DAG cycle index while still rejecting multi-hop cycles.
- **`strict_unknown_owl_forms` + `allowed_owl_forms`:** Fail-closed mode that rejects unsupported OWL axiom forms from `owl_axiom_census` at startup and rejects unallowlisted `axiom_form` records with `unsupported_owl_axiom_form` (never `DEFER` or `QUARANTINE`).

1. **Inversion Trap:** Rejects `owl_inverse_materialized` / `ui_nav` on `tbox_class` edges (`tbox_existential_inversion`) and quarantines unconfirmed existential mirror pairs with MUS (`suspected_existential_inversion`).
2. **Punning Trap:** Rejects `owl:Class` + `owl:NamedIndividual` punned IRIs imported as `individual_instance` or entering instance-only symmetric/inverse relations (`owl_punning_violation`).
3. **Quantifier Conflation (`some` vs. `only`):** Requires explicit `quantifier` on `tbox_class` edges (`missing_quantifier`) and enforces `allValuesFrom` (`universal_restriction_violation` + MUS) while respecting **trivial satisfaction** when zero edges exist.
4. **Transitivity & Property-Chain Trap:** Excludes `only`, `ui_nav`, and `owl_inverse_materialized` edges from transitive/DAG relations (`transitive_non_existential_pollution`) and guards `owl:propertyChainAxiom` endpoints against `owl:disjointWith` (`property_chain_disjoint_violation` + MUS).
5. **Negation & Disjointness Trap:** Rejects polarity mismatches (`negative_axiom_polarity_trap`), disjoint class assertions (`disjoint_class_violation` + MUS), and direct/propagated `never_in_taxon` violations across `is_a` / `part_of` (`never_in_taxon_violation` + MUS).
6. **Equivalence & Definition Trap:** Rejects flattened `necessary_only` `sub_class_of` imports for `owl:equivalentClass` classes (`flattened_equivalence_loss`), preserves definitions as n-ary `logical_definition` relations, and quarantines instances meeting sufficient conditions without classification (`missing_equivalent_classification` + MUS).

## Rendered Sample Report (Biomedical Clinical Example)

See the full, unmodified output generated against real SQLite, Clingo + `clingexplaid`, and back-checked live on **TypeDB `3.14.1`** in **[`docs/SAMPLE_REPORT_BIOMEDICAL.md`](docs/SAMPLE_REPORT_BIOMEDICAL.md)** (source data in [`examples/biomedical_clinical/`](examples/biomedical_clinical/)).

| Metric | Result |
| :--- | ---: |
| `ACCEPT` (incl. reified `evidence_link` & auto-replay) | **`18`** |
| `DEFER` (blocked by missing publication `99999999`) | **`3`** |
| `QUARANTINE` (`treats` vs. `contraindicated_in` with MUS) | **`2`** |
| `SCHEMA_CHANGE_CANDIDATE` (3 deduplicated TypeQL 3 proposals) | **`6`** |
| `REJECT` (`conditional_owns`, 3-hop DAG cycle, `min > max`, `@regex`, `@unique`) | **`5`** |
| *(Auto-Replayed from SQLite)* | **`1`** |
| TSV back-check (`--require-additive --require-new-min-zero --live` TypeDB `3.14.1`) | **`0` errors (`PASS`)** |

Reproduce it directly:

```bash
tgv-validator \
  --policy-bundle examples/biomedical_clinical/policy_bundle.json \
  --ingest-jsonl examples/biomedical_clinical/ingest_stream.jsonl \
  --triage-db triage_demo.sqlite \
  --batch-size 12 \
  --schema-hint examples/biomedical_clinical/01_schema.tql \
  --format markdown -o docs/SAMPLE_REPORT_BIOMEDICAL.md \
  --export-dir examples/biomedical_clinical/out
```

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

## Contributors

- **Robert Paur** — Author, Architecture & Domain Design
- **Gemini (Google DeepMind / Antigravity)** — AI Engineering, Implementation & Verification
- **Claude (Anthropic)** — AI Architecture Review & Formal Design Feedback
