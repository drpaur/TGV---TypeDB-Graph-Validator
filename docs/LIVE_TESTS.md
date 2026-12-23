# Live TypeDB 3.x Verification Guide (TGV)

`typedb-graph-validator` (TGV) runs **95 offline tests** with `-m "not live"` and **5 live integration tests** marked `@pytest.mark.live` against a real **TypeDB 3.14.1** server.

All live test schemas live self-contained inside `examples/` (no external repo paths required), and Docker Desktop is **not required** locally.

## What the 5 Live Tests Verify

| Test ID | What It Checks |
| :--- | :--- |
| `tests/test_live_typedb.py::test_live_typedb_schema_verify_fetch_and_conflict` | Verifies the live catalog against `policy_bundle.json`, commits accepted records, and detects cross-record conflicts against live TypeDB via `TypeDBNeighborhoodFetcher` |
| `tests/test_live_typedb.py::test_live_batched_idempotent_put_and_bisect_fallback` | Verifies pipelined batched idempotent `put` commits (zero duplicates on replay) and automatic bisect fallback down to the single offending record on `insert` conflicts |
| `tests/test_live_typedb.py::test_live_batched_disjunctive_neighborhood_fetcher` | Verifies chunked disjunctive pair `READ` queries (`read_tx_count <= 6` instead of N+1 per-record reads) with MUS traces across 60 pairs |
| `tests/test_live_typedb.py::test_live_biomedical_end_to_end_and_patch_commit` | Runs the full `biomedical_clinical` stream end-to-end, commits the synthesized `proposed_schema_patch.tql` directly into TypeDB 3.14.1, and commits the 3 previously schema-gapped records |
| `tests/test_owl_import_traps_real.py::test_live_owl_import_traps_nary_commit_typedb_3141` | Verifies valid n-ary `logical_definition`, `only`-quantified `has_part`, and `negative`-polarity `never_in_taxon` records commit cleanly to TypeDB 3.14.1 |

All live tests create and delete disposable temporary databases (`tgv_live_tmp` / `tgv_owl_traps_tmp`).

## Port Safety Guard

- Default port: **`1799`** (bind address `127.0.0.1`)
- Forbidden reserved ports: **`1728–1732`** (always rejected with `ValueError` so running production or development instances on standard TypeDB ports are never touched)
- Override port via env var `TYPEDB_LIVE_PORT=<N>` (must be in `1024..65535` and outside `1728–1732`).

## Mode 1 — GitHub Actions CI (0 MB Local RAM, Recommended)

Every push/PR to `main` (and manual `workflow_dispatch`) runs both:

- `offline-tests` on Python `3.11` and `3.12` (`pytest -v -m "not live"`)
- `live-tests` on `ubuntu-latest` against `typedb/typedb:3.14.1` (`pytest -v -m live`)

You do not need Docker running locally to get full live verification.

## Mode 2 — Local Native TypeDB 3.x Binary (Low RAM, No Docker)

Download and extract the official TypeDB 3.14.1 archive for your OS (e.g., `typedb-all-windows-3.14.1.zip` or the Linux/macOS archive), then set `TYPEDB_SERVER_BIN` to:

- the extracted distribution directory (preferred — resolves directly to `server/typedb_server_bin[.exe]` so shutdown leaves no orphan processes on Windows),
- the wrapper script (`typedb.bat` / `typedb`), or
- the direct `typedb_server_bin[.exe]` executable.

```powershell
# PowerShell
$env:TYPEDB_SERVER_BIN = "C:\path\to\typedb-all-windows-3.14.1"
pytest -v -m live
```

```bash
# Bash
TYPEDB_SERVER_BIN=/path/to/typedb-all-linux-3.14.1 pytest -v -m live
```

### Low-RAM & Isolation Flags Applied Automatically

The shared test harness (`tests/_live_typedb.py`) spawns the disposable server in a temporary `data/` + `logs/` directory (deleted automatically on exit) with:

```text
--server.listen-address=127.0.0.1:1799
--server.http.enabled=false
--server.admin.enabled=false
--diagnostics.monitoring.enabled=false
--diagnostics.reporting.metrics=false
--diagnostics.reporting.errors=false
--storage.data-directory=<temp>/data
--logging.directory=<temp>/logs
--storage.rocksdb.cache-size=64mb
--storage.rocksdb.write-buffers-limit=32mb
```

## Mode 3 — External Already-Running TypeDB Instance

To reuse a single manually started lightweight TypeDB server across runs:

```powershell
# Terminal 1 (PowerShell): start a tiny disposable instance on 127.0.0.1:1799
.\server\typedb_server_bin.exe `
  --server.listen-address=127.0.0.1:1799 `
  --server.http.enabled=false `
  --server.admin.enabled=false `
  --diagnostics.monitoring.enabled=false `
  --storage.data-directory=$env:TEMP\typedb_test_data `
  --logging.directory=$env:TEMP\typedb_test_logs `
  --storage.rocksdb.cache-size=64mb `
  --storage.rocksdb.write-buffers-limit=32mb

# Terminal 2 (PowerShell): run live tests against it
$env:TYPEDB_LIVE_EXTERNAL = "1"
pytest -v -m live
```

```bash
# Bash
TYPEDB_LIVE_EXTERNAL=1 pytest -v -m live
```

## Mode 4 — Local Docker (Default Fallback)

When neither `TYPEDB_SERVER_BIN` nor `TYPEDB_LIVE_EXTERNAL=1` is set and Docker is running locally:

```bash
pytest -v -m live
```

`tests/_live_typedb.py` starts a disposable `typedb/typedb:3.14.1` container mapped to `127.0.0.1:1799:1729` and removes it automatically with `docker rm -f` when finished.

## Troubleshooting

- **`Native TypeDB server exited prematurely`:** Check the stderr included in the error message — most commonly port `1799` is already in use, or the path points to an incompatible TypeDB version.
- **`Refusing TypeDB port 1729`:** Ports `1728–1732` are intentionally blocked. Pick `1799` (default) or another free port in `1024..65535`.
- **Single test debugging:** Run e.g. `pytest -v -m live -k test_live_biomedical_end_to_end_and_patch_commit`.
