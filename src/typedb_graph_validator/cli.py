"""Command-line interface for typedb-graph-validator (TGV)."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Sequence

from typedb_graph_validator import __version__
from typedb_graph_validator.bundle import load_policy_bundle, verify_live_typedb_schema
from typedb_graph_validator.engine import run_graph_validation
from typedb_graph_validator.fetcher import TypeDBNeighborhoodFetcher, commit_accepted_to_typedb
from typedb_graph_validator.reporting import render_json, render_markdown
from typedb_graph_validator.store import SQLiteTriageStore

FORBIDDEN_PORTS = frozenset({1728, 1729, 1730, 1731, 1732})


def validate_port(port: int) -> None:
    if port in FORBIDDEN_PORTS or not (1024 <= port <= 65535):
        raise ValueError(
            f"Refusing TypeDB port {port}: ports 1728-1732 are reserved and forbidden, "
            f"and port must be in range 1024..65535."
        )


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="tgv-validator",
        description=(
            "Real-time continuous-import validator, 5-way issue triage, and actionable "
            "resolution reporter for TypeDB 3.x (companion to typedb-schema-validator)."
        ),
    )
    parser.add_argument(
        "--policy-bundle",
        required=True,
        help="Path to the schema_hash-pinned Policy Bundle JSON emitted by TSV (--emit-policy-bundle).",
    )
    parser.add_argument(
        "--ingest-jsonl",
        required=True,
        help="Path to the JSONL file of incoming entity/relation records.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=2000,
        help="Micro-batch size for streaming JSONL ingestion (default: 2000).",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=1,
        help="Number of anchor-key partitioned OS worker processes via ProcessPoolExecutor (default: 1; cannot be combined with --commit-live).",
    )
    parser.add_argument(
        "--write-batch-size",
        type=int,
        default=200,
        help="Number of records per batched TypeDB WRITE transaction for --commit-live (default: 200).",
    )
    parser.add_argument(
        "--no-idempotent",
        action="store_true",
        help="Use TypeQL 3 'insert' instead of idempotent 'put' when committing via --commit-live.",
    )
    parser.add_argument(
        "--triage-db",
        default=None,
        help="Optional SQLite path for persistent WAL-mode triage store (auto-replay across runs).",
    )
    parser.add_argument(
        "--export-dir",
        default=None,
        help="Optional directory to export deferred/quarantined/rejected JSONL and proposed_schema_patch.tql.",
    )
    parser.add_argument(
        "--flush-deferred",
        action="store_true",
        help="Convert remaining deferred records into REJECT at end of ingestion.",
    )
    parser.add_argument(
        "--min-gap-occurrences",
        type=int,
        default=1,
        help="Minimum occurrence count required to surface a schema-gap proposal (default: 1).",
    )
    parser.add_argument(
        "--schema-hint",
        default="<schema_dir>",
        help="Schema path shown in generated TSV back-check commands inside the report.",
    )
    parser.add_argument(
        "--commit-live",
        action="store_true",
        help="Fetch rule-scoped neighbors from and commit accepted records to a live TypeDB 3.x database.",
    )
    parser.add_argument(
        "--read-only",
        action="store_true",
        help="Audit-only mode: forbid --commit-live, disable auto-replay, and emit verdicts/counts/patch templates only.",
    )
    parser.add_argument(
        "--verify-live-schema",
        action="store_true",
        help="Check the live TypeDB 3.x catalog to confirm every bundle type exists before importing.",
    )
    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="Host address for live TypeDB connection (default: 127.0.0.1).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=1799,
        help="Port for live TypeDB connection (default: 1799; ports 1728-1732 forbidden).",
    )
    parser.add_argument(
        "--db",
        default="typeql_tgv",
        help="Target TypeDB database name for --commit-live / --verify-live-schema (default: typeql_tgv).",
    )
    parser.add_argument(
        "--format",
        choices=("markdown", "json", "both"),
        default="markdown",
        help="Report output format (default: markdown).",
    )
    parser.add_argument(
        "-o",
        "--output",
        default=None,
        help="Write Markdown report to this file (stdout if omitted when format is markdown).",
    )
    parser.add_argument(
        "--json-output",
        default=None,
        help="Write JSON report to this file (stdout if omitted when format is json).",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Exit with code 1 if any QUARANTINE or SCHEMA_CHANGE_CANDIDATE is produced in addition to REJECT.",
    )
    parser.add_argument(
        "--quiet",
        action="store_true",
        help="Suppress progress messages on stderr.",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    log = (lambda _msg: None) if args.quiet else (lambda msg: print(msg, file=sys.stderr))

    store = None
    driver = None
    try:
        if args.read_only and args.commit_live:
            raise ValueError("--read-only cannot be combined with --commit-live.")
        if args.read_only and args.flush_deferred:
            raise ValueError("--read-only cannot be combined with --flush-deferred.")
        if args.workers > 1 and args.commit_live:
            raise ValueError("--workers > 1 cannot be combined with --commit-live.")
        bundle = load_policy_bundle(args.policy_bundle)
        if args.commit_live or args.verify_live_schema:
            validate_port(args.port)
            from typedb.driver import Credentials, DriverOptions, DriverTlsConfig, TypeDB  # type: ignore[import-untyped]

            driver = TypeDB.driver(
                f"{args.host}:{args.port}",
                Credentials("admin", "password"),
                DriverOptions(DriverTlsConfig.disabled()),
            )

        missing_types: list[str] = []
        if args.verify_live_schema and driver is not None:
            log(f"[SCHEMA] Verifying live TypeDB catalog '{args.db}' against bundle {bundle.schema_hash[:12]}...")
            missing_types = verify_live_typedb_schema(driver, args.db, bundle)
            if missing_types:
                log(f"[ERROR] Live DB missing types from bundle: {', '.join(missing_types)}")

        fetcher = None
        commit_cb = None
        commit_stats: dict[str, int] = {}
        if args.commit_live and driver is not None and not missing_types:
            fetcher = TypeDBNeighborhoodFetcher(driver, args.db, bundle)
            commit_cb = lambda accepted: commit_accepted_to_typedb(
                driver,
                args.db,
                bundle,
                accepted,
                write_batch_size=args.write_batch_size,
                idempotent=not args.no_idempotent,
                stats_out=commit_stats,
            )

        retain_records = not (bool(args.read_only) and args.export_dir is None)
        store: Any = None
        log(f"[TGV] Validating '{args.ingest_jsonl}' in micro-batches of {args.batch_size} (workers={args.workers}, read_only={bool(args.read_only)})...")
        if args.workers > 1 and not args.commit_live:
            import time as _time
            from typedb_graph_validator.models import GateVerdict
            from typedb_graph_validator.parallel import PartitionedDeltaGate, iter_raw_jsonl_batches
            from typedb_graph_validator.reporting import GraphValidationReport, StreamingIssueStats, build_resolution_playbook

            t_dir = Path(args.triage_db).with_suffix(".shards") if args.triage_db else None
            seed_db = Path(args.triage_db) if args.triage_db and Path(args.triage_db).exists() else None
            pgate = PartitionedDeltaGate(
                bundle,
                workers=args.workers,
                triage_dir=t_dir,
                read_only=bool(args.read_only),
                track_exports=(args.export_dir is not None),
                seed_db_path=seed_db,
            )
            try:
                t_start = _time.perf_counter()
                issue_stats = StreamingIssueStats()
                agg = GateVerdict(
                    batch_id="all",
                    schema_hash=bundle.schema_hash,
                    accepted_count=0,
                    deferred_count=0,
                    replayed_count=0,
                    quarantined_count=0,
                    rejected_count=0,
                    schema_candidates_count=0,
                )
                batches_processed = 0
                total_in = 0
                all_mus_errors: list[str] = []
                for raw_batch in iter_raw_jsonl_batches(args.ingest_jsonl, batch_size=args.batch_size):
                    batches_processed += 1
                    total_in += len(raw_batch)
                    v = pgate.validate_raw_lines(raw_batch, f"batch_{batches_processed}", return_accepted=False)
                    if v.stats.get("mus_errors"):
                        all_mus_errors.extend(v.stats["mus_errors"])
                    agg.accepted_count = (agg.accepted_count or 0) + v.total_accepted
                    agg.deferred_count = (agg.deferred_count or 0) + v.total_deferred
                    agg.replayed_count = (agg.replayed_count or 0) + v.total_replayed
                    agg.quarantined_count = (agg.quarantined_count or 0) + v.total_quarantined
                    agg.schema_candidates_count = (agg.schema_candidates_count or 0) + v.total_schema_candidates
                    agg.rejected_count = (agg.rejected_count or 0) + v.total_rejected
                    if v.stats.get("rejected_summaries"):
                        for rc, rid, det, mus in v.stats["rejected_summaries"]:
                            issue_stats.add_rejected_summary(rc, rid, det, mus)
                    else:
                        for tr in v.rejected:
                            issue_stats.add_rejected(tr)
                    if v.stats.get("quarantined_summaries"):
                        for roc, rid, det, conf, mus in v.stats["quarantined_summaries"]:
                            issue_stats.add_quarantined_summary(roc, rid, det, conf, mus)
                    else:
                        for tr in v.quarantined:
                            issue_stats.add_quarantined(tr)
                if args.flush_deferred:
                    flushed = pgate.flush_deferred()
                    agg.rejected_count = (agg.rejected_count or 0) + len(flushed)
                    for tr in flushed:
                        issue_stats.add_rejected(tr)
                    agg.deferred.clear()
                    agg.deferred_count = 0
                else:
                    agg.deferred_count = pgate.remaining_deferred_count()
                agg.deferred_from_input_count = pgate.deferred_from_input_count()
                min_plays_rej = pgate.check_plays_lower_bounds()
                if min_plays_rej:
                    agg.accepted_count = max(0, (agg.accepted_count or 0) - len(min_plays_rej))
                    agg.rejected_count = (agg.rejected_count or 0) + len(min_plays_rej)
                    for tr in min_plays_rej:
                        issue_stats.add_rejected(tr)
                elapsed_ms = (_time.perf_counter() - t_start) * 1000.0
                props = pgate.list_schema_gap_proposals(min_occurrences=args.min_gap_occurrences)
                top_deps = pgate.top_blocking_dependencies(limit=20)
                exported: dict[str, str] = {}
                if args.export_dir is not None:
                    exported = {
                        k: str(v)
                        for k, v in pgate.export_triage(
                            args.export_dir,
                            min_gap_occurrences=args.min_gap_occurrences,
                        ).items()
                    }
                exp_hint = str(args.export_dir) if args.export_dir else "<export_dir>"
                agg.stats = {
                    "batches_processed": batches_processed,
                    "input_records": total_in,
                    "workers": args.workers,
                    "read_only": bool(args.read_only),
                    "elapsed_ms": round(elapsed_ms, 2),
                    "edges_per_sec": round((total_in / max(elapsed_ms / 1000.0, 1e-6)), 1),
                }
                if all_mus_errors:
                    agg.stats["mus_errors"] = all_mus_errors
                playbook = build_resolution_playbook(
                    agg,
                    props,
                    top_deps,
                    schema_hint=args.schema_hint,
                    export_dir=exp_hint,
                    issue_stats=issue_stats,
                )
                report = GraphValidationReport(
                    schema_hash=bundle.schema_hash,
                    source=str(args.ingest_jsonl),
                    verdict=agg,
                    proposals=props,
                    top_blocking_deps=top_deps,
                    resolution_items=playbook,
                    missing_live_types=missing_types,
                    exported_files=exported,
                    schema_hint=args.schema_hint,
                    export_dir_hint=exp_hint,
                )
            finally:
                pgate.close()
        else:
            if args.triage_db:
                shards_dir = Path(args.triage_db).with_suffix(".shards")
                if (shards_dir / "coordinator.sqlite").exists():
                    import shutil
                    from typedb_graph_validator.store import InMemoryTriageStore, load_consolidated_shards_state

                    merged = load_consolidated_shards_state(shards_dir)
                    if bool(args.read_only):
                        store = InMemoryTriageStore(retain_records=retain_records)
                        store.merge_state_from(merged)
                        for tr in merged._deferred.values():
                            store.park_deferred(tr)
                    else:
                        store = SQLiteTriageStore(args.triage_db, read_only=False, retain_records=retain_records)
                        store.replace_state_from(merged)
                        shutil.rmtree(shards_dir)
                else:
                    store = SQLiteTriageStore(args.triage_db, read_only=bool(args.read_only), retain_records=retain_records)
            elif bool(args.read_only) and args.export_dir is None:
                from typedb_graph_validator.store import InMemoryTriageStore

                store = InMemoryTriageStore(retain_records=False)
            report = run_graph_validation(
                bundle,
                args.ingest_jsonl,
                batch_size=args.batch_size,
                store=store,
                fetcher=fetcher,
                flush_deferred=bool(args.flush_deferred),
                export_dir=args.export_dir,
                min_gap_occurrences=args.min_gap_occurrences,
                missing_live_types=missing_types,
                commit_live_callback=commit_cb,
                schema_hint=args.schema_hint,
                read_only=bool(args.read_only),
                retain_accepted=False,
            )
            if commit_stats:
                report.verdict.stats.update(commit_stats)
            if fetcher is not None:
                report.verdict.stats["read_tx_count"] = fetcher.read_tx_count
    except (ValueError, RuntimeError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    finally:
        if store is not None:
            store.close()
        if driver is not None:
            driver.close()

    if args.format in ("markdown", "both"):
        md_text = render_markdown(report)
        if args.output:
            out_p = Path(args.output)
            out_p.parent.mkdir(parents=True, exist_ok=True)
            out_p.write_text(md_text, encoding="utf-8")
        else:
            sys.stdout.write(md_text)

    if args.format in ("json", "both"):
        json_text = render_json(report)
        if args.json_output:
            j_p = Path(args.json_output)
            j_p.parent.mkdir(parents=True, exist_ok=True)
            j_p.write_text(json_text, encoding="utf-8")
        elif args.format == "json" or args.output:
            sys.stdout.write(json_text)
        else:
            sys.stdout.write("\n" + json_text)

    return report.exit_code(strict=args.strict)


if __name__ == "__main__":
    raise SystemExit(main())
