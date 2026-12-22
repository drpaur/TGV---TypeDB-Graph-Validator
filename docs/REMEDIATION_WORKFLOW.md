# TGV Import Completion & Repair Loop

![TGV Import Completion & Repair Loop](tgv_remediation_loop.png)

When importing real-world data into **TypeDB 3.x**, records fail for very different reasons: some simply arrived before their dependencies, some need human curation, some expose an incomplete schema, and others are genuinely broken.

Instead of failing halfway through an import or silently dropping rows, **TGV (`tgv-validator`)** turns every non-accepted record into a structured, recoverable work item. When you run with `--triage-db triage.sqlite` and `--export-dir triage_out/`, TGV writes:

- `deferred.jsonl` — structurally valid records waiting on missing referenced keys
- `quarantined.jsonl` — records held for curation / epistemic conflict review
- `rejected.jsonl` — hard rule, constraint, cycle, or trap violations
- `schema_gap_proposals.json` — deduplicated gap summaries with occurrence counts and sample IDs
- `proposed_schema_patch.tql` — candidate additive/relaxing TypeQL 3 changes for TSV back-checking

## Anatomy of Every Exported Triage Row

Every line in `deferred.jsonl`, `quarantined.jsonl`, and `rejected.jsonl` carries **both** the exact diagnosis **and** the complete original input payload inside `"record"`:

```json
{
  "record_id": "rel:edge-42",
  "type_name": "references",
  "kind": "relation",
  "key_value": null,
  "disposition": "DEFER",
  "reason_code": "missing_dependency",
  "detail": "Missing referenced player key(s): pub:99999999",
  "rule_id": null,
  "missing_deps": ["pub:99999999"],
  "mus": [],
  "conflicting_ids": [],
  "schema_gap_signature": null,
  "replayed_count": 0,
  "record": { "...": "full original DeltaRecord payload for repair or re-ingest" }
}
```

Because `"record"` is preserved verbatim, you never have to re-query or reconstruct lost rows from raw source dumps before fixing and re-ingesting them.

## Recommended Two-Stage Operating Pattern

1. **Risk-free pre-flight (`--read-only`):** Validate a new batch first without mutating `--triage-db` or TypeDB:
   ```bash
   tgv-validator \
     --policy-bundle policy_bundle.json \
     --ingest-jsonl incoming_batch.jsonl \
     --triage-db triage.sqlite \
     --read-only \
     --export-dir preflight_out \
     --format both -o preflight.md --json-output preflight.json
   ```
   `--read-only` disables `--commit-live`, `--flush-deferred`, and auto-replay, and leaves `.sqlite`, `.sqlite-wal`, and `.sqlite-shm` byte-identical.

2. **Stateful import / triage (`--triage-db`):** Once the pre-flight report looks healthy, run without `--read-only` so accepted keys, DAG edges, unique values, `plays` counts, and deferred dependencies persist in `triage.sqlite`.

## The Four Recovery Loops

### 1. `DEFER` — Expose Missing Parts & Auto-Replay

Records land in `DEFER` when they are valid on their own but reference an entity or relation key that has not arrived yet (classic out-of-order import).

1. **Find the biggest blockers:** Inspect `top_blocking_dependencies` in the Markdown/JSON report (or aggregate `missing_deps` in `deferred.jsonl`). A single missing node key often unblocks hundreds or thousands of waiting edges.
2. **Backfill only the missing keys:** You do **not** need to re-feed `deferred.jsonl`. Simply pass the backfill JSONL containing the missing entities/relations against the **same `--triage-db`**:
   ```bash
   # Run 1: relations arrive before their target nodes -> parked in DEFER
   tgv-validator --policy-bundle policy_bundle.json \
     --ingest-jsonl edges.jsonl \
     --triage-db triage.sqlite --export-dir run1_out

   # Run 2: missing nodes arrive -> TGV automatically replays waiting DEFER edges
   tgv-validator --policy-bundle policy_bundle.json \
     --ingest-jsonl missing_nodes.jsonl \
     --triage-db triage.sqlite --export-dir run2_out
   ```
   TGV indexes deferred rows by `dep_key`, automatically replays unlocked records (`replayed_count`), and reports post-run distinct deferred counts in `counts.deferred` (and input-stream deferred entries in `counts.deferred_from_input`).
3. **Close out an import series (`--flush-deferred`):** Once all upstream sources have been delivered, run a final pass with `--flush-deferred`. Any still-unresolved records are converted into explicit `REJECT` entries so no stale queue remains silently behind.

### 2. `QUARANTINE` — Curate or Normalize Ambiguous Records

Records land in `QUARANTINE` when they are structurally valid but trigger an epistemic or soft conflict rule (for example, mutually exclusive relations or a suspected existential inversion).

1. **Review grouped causes:** Group `quarantined.jsonl` by `reason_code` and `rule_id`, and inspect `conflicting_ids` and decoded `clingexplaid` `mus` traces.
2. **Choose one of three resolutions:**
   - **Rule or context is too strict:** Adjust the declarative rule (or context scoping) and re-run the extracted `"record"` objects.
   - **Data needs normalization:** Run a small transformation script over `row["record"]` from `quarantined.jsonl`, write `fixed_quarantine.jsonl`, and re-ingest through TGV.
   - **Intentionally excluded:** Archive `quarantined.jsonl` as an auditable record of deliberately skipped rows.

### 3. `SCHEMA_CHANGE_CANDIDATE` — Safely Close Schema Gaps (TSV Gate)

When many records hit the same schema gap (such as a new `@values` literal, missing `owns`/`plays`, or an exceeded upper cardinality bound), TGV deduplicates them into `schema_gap_proposals.json` and emits `proposed_schema_patch.tql`.

1. **Back-check through TSV before changing the schema:**
   ```bash
   typeql-validator path/to/schema triage_out/proposed_schema_patch.tql \
     --diff-base-path path/to/schema \
     --require-additive --require-new-min-zero
   ```
2. **Regenerate the pinned bundle:** After the schema change passes TSV, emit a fresh `policy_bundle.json` (new `schema_hash`) so TGV always enforces the exact approved schema.
3. **Re-ingest the affected records:** Feed the repaired/previously blocked `"record"` entries through TGV with the new bundle.

### 4. `REJECT` — Diagnose Root Causes & Repair Upstream ETL

Records land in `REJECT` on hard violations: invalid value types, `@regex`/`@range` failures, `@key` payload conflicts (`key_payload_conflict`), `@unique` collisions, mandatory attributes/roles, `forbidden_values`, conditional rules, DAG cycles, or OWL import traps.

1. **Read the minimal explanation:** Each row in `rejected.jsonl` provides `reason_code`, `detail`, `conflicting_ids`, and (for logic/RBox failures) a decoded `mus` or cycle path.
2. **Fix the root cause first:** A cluster of hundreds of rejects with the same `reason_code` usually traces back to one upstream ETL bug (wrong column mapping, swapped roles, missing normalization).
3. **Extract and re-ingest repaired payloads:** For targeted fixes, transform `row["record"]` from `rejected.jsonl` into a `repaired.jsonl` file and pass it back into TGV so it goes through the exact same validation gate.

## Quick Operator Checklist

- [ ] Always run `--read-only` pre-flight before introducing a new source or rule change.
- [ ] Keep `--triage-db` persistent across related import batches so `DEFER` auto-replay, global DAG acyclicity, `@unique`, `key_payload_conflict`, and `plays` counts remain continuous.
- [ ] Never apply `proposed_schema_patch.tql` blindly — always validate it back through TSV (`--require-additive --require-new-min-zero`).
- [ ] Use `--flush-deferred` only at the end of a complete import series to detect permanently missing upstream keys.
- [ ] Track `counts.deferred` (remaining distinct deferred IDs across seed + input) separately from `counts.deferred_from_input` (newly deferred IDs from the current stream).
