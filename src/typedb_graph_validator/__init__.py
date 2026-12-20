"""typedb-graph-validator (TGV): Real-time continuous-import validator & 5-way issue triage for TypeDB 3.x."""

from typedb_graph_validator.bundle import (
    PolicyBundle,
    load_policy_bundle,
    save_policy_bundle,
    verify_live_typedb_schema,
)
from typedb_graph_validator.dag_index import IncrementalDAGIndex, StringInterner
from typedb_graph_validator.engine import DeltaGate, iter_jsonl_batches, run_graph_validation
from typedb_graph_validator.fetcher import (
    InMemoryNeighborhoodFetcher,
    NeighborhoodFetcher,
    TypeDBNeighborhoodFetcher,
    commit_accepted_to_typedb,
    format_tql_literal,
)
from typedb_graph_validator.models import (
    DeltaBatch,
    DeltaRecord,
    GateVerdict,
    ResolutionItem,
    SchemaGapProposal,
    TriageDisposition,
    TriagedRecord,
)
from typedb_graph_validator.parallel import PartitionedDeltaGate
from typedb_graph_validator.reporting import (
    GraphValidationReport,
    build_resolution_playbook,
    render_json,
    render_markdown,
)
from typedb_graph_validator.store import InMemoryTriageStore, SQLiteTriageStore, TriageStore

__version__ = "0.1.0"

__all__ = [
    "__version__",
    "DeltaBatch",
    "DeltaGate",
    "DeltaRecord",
    "GateVerdict",
    "GraphValidationReport",
    "InMemoryNeighborhoodFetcher",
    "InMemoryTriageStore",
    "IncrementalDAGIndex",
    "NeighborhoodFetcher",
    "PartitionedDeltaGate",
    "PolicyBundle",
    "ResolutionItem",
    "SQLiteTriageStore",
    "SchemaGapProposal",
    "StringInterner",
    "TriageDisposition",
    "TriageStore",
    "TriagedRecord",
    "TypeDBNeighborhoodFetcher",
    "build_resolution_playbook",
    "commit_accepted_to_typedb",
    "format_tql_literal",
    "iter_jsonl_batches",
    "load_policy_bundle",
    "render_json",
    "render_markdown",
    "run_graph_validation",
    "save_policy_bundle",
    "verify_live_typedb_schema",
]
