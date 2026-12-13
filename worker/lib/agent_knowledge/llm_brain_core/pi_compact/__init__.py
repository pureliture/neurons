"""Pi RPC compact-session semantic extraction candidate.

Local candidate only: no CLI invocation happens at import time and no
Neo4j schema or hashing contract is changed here.
"""

from __future__ import annotations

from .extractor import (
    PI_GRAPH_SCHEMA,
    PiPromptClient,
    PiRpcClient,
    PiRpcError,
    extract_window,
)
from .models import (
    EvidenceRef,
    ExtractionResult,
    ExtractionWindow,
    ExtractedEntity,
    ExtractedFact,
    GraphFactCandidate,
    ModelEvidenceQuote,
    PositionKind,
    SourceCursor,
    SourcePosition,
    SourceRecord,
    SourceRecordKind,
    SourceRole,
    SourceSpan,
    SourceStreamAttestation,
    TimestampQuality,
    WindowLease,
    stable_fact_id,
    stable_operation_id,
    stable_window_id,
)

__all__ = [
    "PI_GRAPH_SCHEMA",
    "PiPromptClient",
    "PiRpcClient",
    "PiRpcError",
    "extract_window",
    "EvidenceRef",
    "ExtractionResult",
    "ExtractionWindow",
    "ExtractedEntity",
    "ExtractedFact",
    "GraphFactCandidate",
    "ModelEvidenceQuote",
    "PositionKind",
    "SourceCursor",
    "SourcePosition",
    "SourceRecord",
    "SourceRecordKind",
    "SourceRole",
    "SourceSpan",
    "SourceStreamAttestation",
    "TimestampQuality",
    "WindowLease",
    "stable_fact_id",
    "stable_operation_id",
    "stable_window_id",
]
