# TypeDB Graph Validation & Issue Resolution Report (`FAIL`)

- **Generated:** 2026-12-20 11:22:21 UTC
- **Source:** `examples/biomedical_clinical/ingest_stream.jsonl`
- **Policy Bundle `schema_hash`:** `113015fc92b3b505b5870f4b7e26f65d8d46f6c8f2f9ec5c1bdaddd342b84361`
- **Throughput:** 2099.3 records/s (16.2 ms across 3 batch(es))

## Five-Way Triage Summary

| Disposition | Count | Meaning |
| :--- | ---: | :--- |
| **`ACCEPT`** | 18 | Valid under TBox, DAG, and RBox rules (ready to commit / committed) |
| **`DEFER`** | 3 | Waiting on missing referenced entity/relation keys (auto-replayed on arrival) |
| **`QUARANTINE`** | 2 | Structurally valid, conflicting epistemic assertion requiring review |
| **`SCHEMA_CHANGE_CANDIDATE`** | 6 | Systematic gap against current TBox (3 deduplicated proposal(s)) |
| **`REJECT`** | 5 | Genuinely invalid data, hard RBox/DAG violation, or unresolved at flush |
| *(Auto-Replayed)* | 1 | Deferred records automatically re-evaluated after dependencies arrived |

---
## 1 · Genuine Data Errors (`REJECT`) — How to Fix

| Reason Code | Count | Sample IDs | Evidence | Recommended Fix |
| :--- | ---: | :--- | :--- | :--- |
| `conditional_owns_violation` | 1 | `clm_missing_curator` | Curated clinical claims must include curator_id provenance. (missing: curator_id) | Supply the required provenance/context attributes triggered by this RBox rule (or downgrade the record's status). |
| `dag_cycle_violation` | 1 | `pw_ca_cycle` | Adding 'pw_ca_cycle' introduces cycle on 'pathway_part_of': PW_03 -> PW_01 -> PW_02 -> PW_03. | Break the cycle in the source data (inspect the reported node path) before re-ingesting the edge. |
| `numeric_comparison_violation` | 1 | `clm_bad_dose` | min_dose_mg must be less than or equal to max_dose_mg. | Verify and swap/correct inverted lower/upper bounds in the source payload. |
| `regex_violation` | 1 | `d_bad_atc` | Value 'bad-atc' for 'atc_code' failed @regex. | Normalize or clean malformed strings in your ETL pipeline so they satisfy the TypeDB `@regex` constraint verbatim. |
| `unique_value_collision` | 1 | `d_dup_cas` | @unique attribute 'cas_number' value '54910-89-3' on 'drug' already owned by 'DRUG_01'. | Deduplicate or merge the conflicting entity/relation records sharing the `@unique` attribute value. |

---
## 2 · Waiting / Out-of-Order Imports (`DEFER`) — Top Blocking Dependencies

Ingesting the following missing keys unblocks the most waiting records via automatic replay:

| Missing Dependency Key | Blocked Records |
| :--- | ---: |
| `99999999` | 3 |

> **Resolution:** Ingest batches containing the keys above (auto-replay runs automatically from the SQLite triage store), or pass `--flush-deferred` at end-of-ingestion to reject dangling references.

---
## 3 · Epistemic / Empirical Conflicts (`QUARANTINE`) — Curation Queue

| Rule ID | Count | Sample IDs | Conflict & MUS Evidence | Recommended Resolution |
| :--- | ---: | :--- | :--- | :--- |
| `treats_vs_contraindicated` | 2 | `clm_treats_1`, `clm_contra_conflict` | Drug simultaneously treats and is contraindicated for the same condition and population. (conflicts with: clm_contra_conflict) / Conflicts with: clm_contra_conflict / MUS: inst(clm_contra_conflict, contraindicated_in, db); inst(clm_treats_1, treats, new); plays(clm_contra_conflict, agent, key:DRUG_01); plays(clm_contra_conflict, target, key:COND_01); plays(clm_treats_1, agent, key:DRUG_01); plays(clm_treats_1, target, key:COND_01) | Do NOT drop blindly: adjudicate in curation by qualifying context attributes, linking explicit contradiction/refutation relations, or updating the superseded assertion. |

---
## 4 · Schema-Change Candidates (`SCHEMA_CHANGE_CANDIDATE`) — TSV Back-Check

| Gap Kind | Target | Occurrences | Sample Values | Relaxing / Additive |
| :--- | :--- | ---: | :--- | :---: |
| `missing_enum_value` | `population` | 3 | `neonatal` | Yes |
| `missing_plays` | `gene plays primary_mechanism:target` | 2 | `gene` | Yes |
| `plays_card_upper_exceeded` | `drug plays primary_mechanism:agent` | 1 | `DRUG_01 (2>1)` | Yes |

### Proposed TypeQL 3 Patch (`proposed_schema_patch.tql`)

```typeql
# [missing_enum_value] target=population occurrences=3
redefine
  attribute population value string @values("adult", "general", "geriatric", "neonatal", "pediatric");

# [missing_plays] target=gene plays primary_mechanism:target occurrences=2
define
  entity gene plays primary_mechanism:target;

# [plays_card_upper_exceeded] target=drug plays primary_mechanism:agent occurrences=1
redefine
  entity drug plays primary_mechanism:agent @card(0..);

```

### Validate Proposed Patch Through TSV Before Applying

```bash
typeql-validator examples/biomedical_clinical/01_schema.tql examples/biomedical_clinical/out/proposed_schema_patch.tql \
  --diff-base-path examples/biomedical_clinical/01_schema.tql \
  --require-additive --require-new-min-zero
```

---
## Exported Artifacts

- `deferred.jsonl`: `examples\biomedical_clinical\out\deferred.jsonl`
- `proposed_schema_patch.tql`: `examples\biomedical_clinical\out\proposed_schema_patch.tql`
- `quarantined.jsonl`: `examples\biomedical_clinical\out\quarantined.jsonl`
- `rejected.jsonl`: `examples\biomedical_clinical\out\rejected.jsonl`
- `schema_gap_proposals.json`: `examples\biomedical_clinical\out\schema_gap_proposals.json`
