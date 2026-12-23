# typedb-graph-validator (TGV)

[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](https://www.python.org/downloads/)
[![TypeDB 3.x / TypeQL 3](https://img.shields.io/badge/TypeDB-3.x%20%7C%20TypeQL%203-blueviolet.svg)](https://typedb.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![Status: Beta](https://img.shields.io/badge/Status-Beta-0ea5e9.svg)](#two-pipeline-architecture-tsv--tgv--tsv)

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

### Completion & Repair Loop (How to Use Triage Outputs)

![TGV Import Completion & Repair Loop](docs/tgv_remediation_loop.png)

Every row written to `--export-dir` (`deferred.jsonl`, `quarantined.jsonl`, `rejected.jsonl`) keeps **both** its diagnosis (`reason_code`, `detail`, `missing_deps`, `conflicting_ids`, `mus`) **and** the full original `"record"` payload, so nothing is lost:

- **`DEFER` (missing parts & auto-replay):** Check `top_blocking_dependencies` in the report to see which missing keys block the most edges. Backfill **only those missing entities/relations** against the same `--triage-db` — TGV automatically replays unlocked records without re-sending `deferred.jsonl`. Close out a finished import series with `--flush-deferred`.
- **`QUARANTINE` (human curation):** Review grouped `reason_code` / `mus` traces and `conflicting_ids`, then either relax/scope the rule, normalize `row["record"]` into a re-ingest JSONL, or archive the file as deliberately excluded data.
- **`SCHEMA_CHANGE_CANDIDATE` (safe schema evolution):** Validate `proposed_schema_patch.tql` back through TSV (`--diff-base-path --require-additive --require-new-min-zero`), regenerate `policy_bundle.json`, and re-ingest the affected records.
- **`REJECT` (root-cause repair):** Fix the upstream ETL bug shown by `reason_code` / cycle path / `mus` (or patch `row["record"]` directly) and feed the repaired JSONL back through TGV.

See the step-by-step operator playbook in **[`docs/REMEDIATION_WORKFLOW.md`](docs/REMEDIATION_WORKFLOW.md)**.

## High-Throughput & Persistent Runtime Features (P0 + P1)

- **Batched disjunctive pair `READ` (`TypeDBNeighborhoodFetcher`):** Queries candidate RBox conflicts across live TypeDB using chunked disjunctive `{ $k1 == ...; $k2 == ...; } or ...;` reads (`pair_chunk_size=50`) instead of N+1 per-record queries, tracking `read_tx_count`.
- **Batched idempotent commits (`commit_accepted_to_typedb`):** Writes accepted records using TypeQL 3 idempotent `put` (or `insert` with `--no-idempotent`) in chunks of `--write-batch-size` (default `200`) with TypeDB 3's official **pipelined-promise batching** inside `TransactionType.WRITE` transactions, automatically bisecting any failing chunk down to the single offending record.
- **Persistent SQLite state across restarts (`SQLiteTriageStore`):** Persists `dag_edges`, `unique_values`, `plays_counts`, `key_payload_hashes`, `shard_meta`, and indexed `owl_guard_edges` (1-hop/2-hop neighborhood fetch instead of O(N²) full-history re-grounding) alongside deferred records, enforcing global DAG acyclicity, `@key` payload conflict checks (`key_payload_conflict` vs. idempotent exact duplicate `ACCEPT`), `@unique` collisions, finite `plays @card(..hi)` upper bounds (`plays_card_upper_exceeded`), and mandatory `plays @card(lo..)` lower bounds (`plays_card_lower_not_met`) across both single-worker and multi-worker coordinator paths (including non-anchor roles spread across shards). `counts.deferred` reports the post-run (post-replay / post-flush) count of **distinct `record_id`s** remaining in deferred state across seed and input combined (removing any seed record subsequently accepted, rejected, quarantined, or flagged as a schema candidate), while `counts.deferred_from_input` reports distinct `record_id`s from the current input stream that entered `DEFER` during the run (including records subsequently replayed or flushed via `--flush-deferred`). Single-file seed `deferred_records` are migrated into `.shards/` on the first multi-worker run; once `coordinator.sqlite` exists, shards are authoritative and are consolidated/re-partitioned when switching worker counts (including `w=1 ↔ 4 ↔ 8`) so resolved seed records never resurrect.
- **O(1) non-key triage streaming (plus in-memory key retention):** Streaming counters (`accepted_count`, `deferred_count`, `replayed_count`, `rejected_count`, `quarantined_count`, `schema_candidates_count`) and `StreamingIssueStats` keep issue-summary memory flat across dirty streams. Note that accepted-key tracking (`known_keys` + raw 16-byte payload hashes) still grows linearly with distinct accepted keys in memory (~`0.35 KB/record` on `ACCEPT` in `--read-only` mode, i.e., ~`0.35 GB` per `1M` accepted records).
- **Multi-core parallel validation (`PartitionedDeltaGate` / `--workers N`):** Persistent 1-to-1 `ProcessPoolExecutor` OS workers with raw-JSONL parallel parsing, compact non-accept summaries, incremental delta `known_keys`, coordinator-level global persistent DAG checks (sorted deterministically by input order before `check_batch`), exact cross-shard `top_blocking_dependencies` summing (queried without a per-shard `200`-key cap), multi-batch proposal accumulation, `--export-dir` / `--flush-deferred`, and single-copy read-only auto-hydration from an existing single-file `--triage-db`. **Throughput & memory trade-off:** In CPU-bound `--read-only` workloads, `--workers 1` is typically fastest (avoiding IPC/spawn overhead); multi-worker mode primarily benefits write-heavy SQLite `DEFER` workloads where per-shard WAL commits run concurrently.
- **True WAL-safe & orphan-WAL-safe read-only mode (`--read-only` / `read_only=True`):** Rejects `--commit-live` and `--flush-deferred` with exit code `2`, disables auto-replay, wraps writable stores in an in-memory overlay, skips `PRAGMA wal_checkpoint` on `close()`, and reads cleanly without touching the source directory:
  - **Without a non-empty `-wal`:** Opens directly with SQLite URI `?mode=ro&immutable=1`.
  - **With a non-empty `-wal` (open or orphaned):** Copies `.sqlite` and `.sqlite-wal` into a private `tempfile.TemporaryDirectory(prefix="tgv_ro_wal_")` under the OS temp directory (`%TEMP%` on Windows / `TMPDIR` on POSIX), opens the copy with `?mode=ro`, hydrates the in-memory overlay, and removes the temp directory automatically on exit or error via Python's `with` context manager. For a single-file `--triage-db`, hydration runs **once** in the coordinator before spawning workers (so temporary disk cost is strictly **`1 × (size(.sqlite) + size(.sqlite-wal))`** regardless of `--workers 1`, `4`, or `8`; pre-existing `.shards/` files with their own `-wal` are hydrated individually). Measured on a `1.006 GiB` `.sqlite` + `16.13 MiB` `-wal` store with 100,000 keys: **`1.022 GiB`** temp disk, **`6.37 s`** copy + hydrate on local NVMe. Any `OSError` (e.g., `ENOSPC` / disk full) cleans up the temporary copy, prints a path-scoped error to `stderr` without a traceback, writes no partial report, and exits with code `2`. This guarantees all three source files (`.sqlite`, `.sqlite-wal`, and `.sqlite-shm`) remain **byte-identical** (verified by SHA-256 before and after in `tests/test_p0_p1_hardening_real.py::test_audit_point1_readonly_open_wal_leaves_shm_byte_identical`).
- **Declarative guards & fail-closed MUS diagnostics:** Supports native `forbidden_values` rules (`forbidden_value_violation`), rejects string literals inside integer-interned `asp_rules` predicates (`ValueError`, exit `2`), ensures `player_types` hints never bypass missing-key `DEFER`, preserves `acyclic_relations[].id`, and propagates `clingexplaid` MUS exceptions (`stats["mus_errors"]`) across `1`, `4`, and `8` workers so **any MUS error forces `overall_status = FAIL` and exit code `1` even with `0` rejections** (hard fail over silent degradation; verified in `tests/test_p0_p1_hardening_real.py::test_audit_point9_mus_error_zero_rejects_exits_1`).
- **Inherited `@card` intersection & sibling `as` sum bounds (TypeDB 3.14 semantics):** TypeDB 3.14.1 disables commit-time capability narrowing checks (`concept/type_/type_manager/validation/commit_time_validation.rs:127-136, 210-219, 222-231` in `typedb/typedb` tag `3.14.1`), so a subtype may declare a wider `@card` at schema commit time, while data commit time enforces **all** inherited and subtype constraints simultaneously (`type_reader.rs:755-814`, `cardinality_validation.rs:96-114`, constraint scope `AllInstancesOfSiblingTypeOrSubtypes` at `concept/type_/constraint.rs:156`). Note that TypeDB 3.14.1 rejects same-name `relates` redeclaration in subtypes (`[SVL7]`); role specialization must use `relates <new_role> as <parent_role>`. `PolicyBundle.__post_init__` therefore intersects `owns`, `relates`, and `plays` bounds across ancestors (`min = max(lo_i)`, `max = min(hi_i)`), and `DeltaGate` enforces ancestor sum bounds (`min <= sum(siblings) <= max`) across sibling `as` role splits via `role_ancestor_groups` so a parent constraint is never weakened for subtype instances.

## OWL / OBO 6 Import-Trap Guards (Opt-In via `owl_import_guards`)

When importing OWL/OBO/SNOMED/UMLS concepts as ABox entities inside a TypeDB 3.x n-ary hypergraph, TSV (`extract_owl_import_guards` in `layer2_owl.py` + `policy_bundle.py`) extracts DL metadata directly from RDF/XML `.owl` files (zero JVM overhead) — including a zero-inclusive **23-form (30-key) fail-closed `owl_axiom_census`** (`gci_axioms`, `nested_anonymous_fillers`, `cardinality_restrictions`, `has_value_restrictions`, `has_self_restrictions`, `complement_of_axioms`, `union_of_axioms`, `one_of_axioms`, `annotated_axioms`, `subclass_restrictions`, all 7 property characteristics, `property_disjoint_with`, `negative_property_assertions`, `has_key`, `object_inverse_of`, and Form 23 `unrecognized_owl_elements`) — and pins it into `policy_bundle.json`, while TGV enforces all 6 guards in real time (Tier 0 + Multi-Shot Clingo + `clingexplaid` MUS; example in [`examples/owl_import_traps/`](examples/owl_import_traps/)).

**Safety & class-only configuration knobs:**
- **Fail-fast trap, projection & role checks:** Active traps 1–6 require their guard attributes to exist in `bundle.types`, appear in `attribute_projection`, and be owned by at least one guarded type (even for default attribute names). Default roles are checked against `effective_roles`, and putting the same relation in both `irreflexive_relations` and `allow_reflexive_relations` raises `ValueError` at initialization.
- **`default_epistemic_level` / `default_quantifier`:** Supports class-only ontologies (`default_epistemic_level: "tbox_class"`) without requiring a redundant attribute on every relation.
- **`allow_reflexive_relations`:** Skips reflexive self-loops (e.g., reflexive `part_of`) in the DAG cycle index while still rejecting multi-hop cycles.
- **`strict_unknown_owl_forms` + `allowed_owl_forms`:** Fail-closed mode that raises `ValueError` at startup if `owl_axiom_census` is missing/`null`, if any unsupported form (including `annotated_axioms`) has count `> 0` without allowlisting, or if `unrecognized_owl_elements > 0` (**never allowlistable**); rejects unallowlisted `axiom_form` records with `owl_strict_unknown_form` (never `DEFER` or `QUARANTINE`).

1. **Inversion Trap:** Rejects `owl_inverse_materialized` / `ui_nav` on `tbox_class` edges (`tbox_existential_inversion`) and quarantines unconfirmed existential mirror pairs with MUS (`suspected_existential_inversion`).
2. **Punning Trap:** Rejects `owl:Class` + `owl:NamedIndividual` punned IRIs imported as `individual_instance` or entering instance-only symmetric/inverse relations (`owl_punning_violation`).
3. **Quantifier Conflation (`some` vs. `only`):** Requires explicit `quantifier` on `tbox_class` edges (`missing_quantifier`) and enforces `allValuesFrom` (`universal_restriction_violation` + MUS) while respecting **trivial satisfaction** when zero edges exist.
4. **Transitivity & Property-Chain Trap:** Excludes `only`, `ui_nav`, and `owl_inverse_materialized` edges from transitive/DAG relations (`transitive_non_existential_pollution`) and guards `owl:propertyChainAxiom` endpoints against `owl:disjointWith` (`property_chain_disjoint_violation` + MUS).
5. **Negation & Disjointness Trap:** Rejects polarity mismatches (`negative_axiom_polarity_trap`), disjoint class assertions (`disjoint_class_violation` + MUS), and direct/propagated `never_in_taxon` violations across `is_a` / `part_of` (`never_in_taxon_violation` + MUS).
6. **Equivalence & Definition Trap:** Rejects flattened `necessary_only` `sub_class_of` imports for `owl:equivalentClass` classes (`flattened_equivalence_loss`), preserves definitions as n-ary `logical_definition` relations, and quarantines instances meeting sufficient conditions without classification (`missing_equivalent_classification` + MUS).

## Verification Assurance: Accountability, Confidence, Completeness & Gaps

### Accountability
- **Record-level triage & evidence:** Every input record receives an explicit 5-way disposition (`ACCEPT`, `DEFER`, `QUARANTINE`, `SCHEMA_CHANGE_CANDIDATE`, `REJECT`), a `reason_code`, decoded **`clingexplaid` MUS** or DAG cycle path where applicable, and an actionable entry in the Markdown/JSON resolution playbook.
- **Exact distinct deferred accounting:** `counts.deferred` measures distinct `record_id`s still deferred across seed and current input together (identical across writable, `--read-only`, `--export-dir`, and `w=1, 4, 8`); `counts.deferred_from_input` separately counts distinct `record_id`s deferred from the current input stream.
- **Fail-closed startup & errors (exit `2` / exit `1`):** Rejects with exit code `2` and no partial report on `schema_hash` drift, missing/unprojected/unowned active OWL trap attributes (even defaults), invalid guard roles, `irreflexive_relations` ∩ `allow_reflexive_relations` conflicts, invalid `forbidden_values` rules, string literals in integer-interned `asp_rules`, missing/`null`/incomplete or unrecognized strict OWL censuses, invalid `--read-only` combinations (`--commit-live`, `--flush-deferred`), and read-only WAL copy `OSError`s (with path-scoped error text and automatic temp cleanup). Any `clingexplaid` MUS error sets `stats["mus_errors"]`, `overall_status = FAIL`, and exit code `1` even with `0` rejections.
- **Immutable read-only storage:** In `--read-only` mode, `.sqlite`, `.sqlite-wal`, and `.sqlite-shm` remain byte-identical (verified by SHA-256) using a single temporary WAL copy (`1 × (size(.sqlite) + size(.sqlite-wal))`) for single-file `--triage-db` across `w=1, 4, 8`, and no `.shards/` directory is created.

### Confidence
- **Automated suite:** **`100` pytest cases** (`95` offline `-m "not live"` + `5` `@pytest.mark.live` TypeDB `3.14.1` tests) with real WAL-mode SQLite stores, real Multi-Shot Clingo + `clingexplaid`, and real `ProcessPoolExecutor` (`spawn`) worker pools — zero mocks on core engine, storage, or parallel paths.
- **Worker-count & lifecycle parity:** Tests parametrised over `1`, `4`, and `8` workers verify identical results across proposal occurrence summing, exact cross-shard `top_blocking_dependencies` (no per-shard `200`-key cap), deterministic input-order DAG cycle rejection, cross-shard non-anchor `plays` bounds, sibling `as` role sums, single read-only WAL copy, 6-mode + 50/50 overlapping + deferred-then-accepted/rejected counts, and multi-run `w=1 ↔ 4 ↔ 8` shard consolidation with zero zombie resurrection.
- **Engine alignment:** Verified live on TypeDB `3.14.1` (disjunctive pair `READ`, batched idempotent `put` with bisect fallback, biomedical end-to-end patch round-trip, and n-ary OWL import-trap commits) and backed by TypeDB `3.14.1` source citations for inherited `@card` intersection, `[SVL7]`, and `AllInstancesOfSiblingTypeOrSubtypes`.

### Completeness
- **Tier 0 TBox & schema fidelity:** Type checks, `@values`/`@regex`/`@range`, `@key` payload conflicts (`key_payload_conflict` vs. idempotent duplicate `ACCEPT`), `@unique`, inherited `@card` intersection (`owns`, `relates`, `plays` min & max), `owns` defaults (`0..1` unordered, `0..` ordered `owns[]`), and sibling `as` ancestor sum bounds (`role_ancestor_groups`).
- **Stateful ordering & persistence:** Out-of-order `DEFER` with dependency indexing, intra-run and cross-shard auto-replay (using separate `_worker_replay_cursor` so Stage 2 never hides Stage 1 keys), single-file-to-shard migration, worker-count consolidation, and `--flush-deferred`.
- **Cross-edge RBox, DAG & OWL guards:** Persistent global arbitrary-length DAG acyclicity (with `allow_reflexive_relations`), declarative `conditional_owns`, `forbidden_values`, `irreflexive_relations`, `asymmetric_relations`, `mutually_exclusive_relations`, `numeric_comparisons`, Multi-Shot Clingo + MUS, all 6 opt-in OWL/OBO import-trap guards, and strict 23-form (30-key) `owl_axiom_census` enforcement.

### Known Gaps & Explicit Boundaries
- **In-memory accepted-key growth:** While issue summaries stream in O(1) memory, distinct accepted keys (`known_keys` + 16-byte payload hashes) grow linearly in RAM (~`0.35 KB/record` on `ACCEPT` in `--read-only` mode, i.e., ~`0.35 GB` per `1M` accepted keys).
- **Multi-worker performance trade-off:** In CPU-bound `--read-only` workloads, `--workers 1` is typically fastest due to IPC and process-spawn overhead; `--workers > 1` primarily helps write-heavy SQLite `DEFER` workloads.
- **Neighborhood & reasoning scope:** Offline cross-edge checks inspect the current stream and `--triage-db` only; live database neighborhood queries require `--commit-live` and remain hop-bounded (1-hop / 2-hop for OWL guards). TGV is not a full OWL 2 DL ABox reasoner and does not implement abductive hypothesis generation (`asprin`), CQA (`--enum-mode`), or hybrid numeric/temporal ASP (`clingo[DL]` / `clingcon`).
- **Live tests require Docker:** The `5` `@pytest.mark.live` tests (`tests/test_live_typedb.py::test_live_typedb_schema_verify_fetch_and_conflict`, `tests/test_live_typedb.py::test_live_batched_idempotent_put_and_bisect_fallback`, `tests/test_live_typedb.py::test_live_batched_disjunctive_neighborhood_fetcher`, `tests/test_live_typedb.py::test_live_biomedical_end_to_end_and_patch_commit`, `tests/test_owl_import_traps_real.py::test_live_owl_import_traps_nary_commit_typedb_3141`) are deselected in offline `-m "not live"` runs.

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
| `1` | Issues found (`>= 1` `REJECT`, `>= 1` `mus_errors`, missing live bundle types, or `>= 1` `QUARANTINE` / `SCHEMA_CHANGE_CANDIDATE` under `--strict`; use `--flush-deferred` to fail on remaining `DEFER`) |
| `2` | Invalid CLI arguments, incompatible flag combinations (`--read-only` with `--commit-live`/`--flush-deferred`, `--workers > 1` with `--commit-live`), unreadable bundle/JSONL, read-only WAL `OSError`, or forbidden port (`1728–1732`) |

## Testing

`100` total tests: `95` offline tests (`-m "not live"`) and `5` `@pytest.mark.live` TypeDB `3.14.1` tests.

```bash
pytest -v
pytest -v -m "not live"
```

### Running Live Tests Without Local Docker

Docker is **not required** locally. Live tests support two low-RAM alternatives:

1. **GitHub Actions (0 MB local RAM):** CI automatically runs both `offline-tests` (Python 3.11 & 3.12) and `live-tests` against `typedb/typedb:3.14.1` on `ubuntu-latest`.
2. **Local native TypeDB 3.x binary (disposable low-RAM server on `127.0.0.1:1799`):**
   - Set `TYPEDB_SERVER_BIN=path/to/typedb-all-windows-3.14.1` (or `TYPEDB_LIVE_EXTERNAL=1` to reuse an already-running instance on `127.0.0.1:1799`; ports `1728–1732` are forbidden) and run `pytest -v -m live`.

See the full step-by-step guide in **[`docs/LIVE_TESTS.md`](docs/LIVE_TESTS.md)**.

## Contributors

- **Robert Paur** — Author, Architecture & Domain Design
- **Gemini (Google DeepMind / Antigravity)** — AI Engineering, Implementation & Verification
- **Claude (Anthropic)** — AI Architecture Review & Formal Design Feedback
