"""CouchDB transcript-source document families, deterministic ids, and boundaries.

This module is the M1 ownership contract. It defines the six source/evidence
document families, their deterministic ``_id`` and content/coverage hashing, and
the redaction + ownership boundaries that every write must pass. It performs no
I/O; persistence lives in :mod:`.source_store`.

Determinism note: ids and hashes are pure functions of content so a re-import or
re-pack of the same source yields the same ``_id`` and the same content hash,
which is what makes the CouchDB upsert idempotent (design "CouchDB revision
conflict: retry idempotent upsert using deterministic document id and content
hash").
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Iterable, Mapping
from ..rag_ingress.rag_ready_document import (
    SecretLikeMetadataError,
    assert_no_secret_like_metadata,
)
from ..rag_ingress.server_runtime import MAX_REQUEST_BYTES, public_ingress_leak_violations
from ..redaction import redact_public_ingress_text
from ..session_memory.transcript_model import (
    MAX_TRANSCRIPT_CHUNK_TEXT_CHARS,
    REDACTION_VERSION,
    ToolEvidenceSummaryRecord,
    TranscriptChunk,
    TranscriptSession,
    canonicalize_project,
    canonicalize_provider,
)

_SHA256_CHUNK_CHARS = 65_536

COUCHDB_SOURCE_SCHEMA_VERSION = "couchdb_transcript_source.v1"
COUCHDB_SOURCE_OWNER = "couchdb-transcript-source"

# RetiredIndexBridge keeps only the derived recall surface after cutover. ``transcript-memory``
# is retired: never a CouchDB-source doc type, never a post-cutover projection
# target. These two constants encode the migration's final-state invariant.
INDEX_RECALL_PROFILE = "session-memory"
RETIRED_TRANSCRIPT_MEMORY_PROFILE = "transcript-memory"


class SourceDocType:
    """CouchDB-owned source/evidence and source-revision control documents."""

    REPO_USAGE_PATTERN = "repo_usage_pattern"
    TRANSCRIPT_SESSION = "transcript_session"
    CONVERSATION_CHUNK = "conversation_chunk"
    TOOL_EVIDENCE_BUNDLE = "tool_evidence_bundle"
    COVERAGE_MANIFEST = "coverage_manifest"
    PROJECTION_STATE = "projection_state"
    RETENTION_MANIFEST = "retention_manifest"
    SOURCE_REVISION_MEMBER = "source_revision_member"
    SOURCE_REVISION_MANIFEST = "source_revision_manifest"
    ACTIVE_SOURCE_REVISION = "active_source_revision"

    _KNOWN = frozenset(
        {
            REPO_USAGE_PATTERN,
            TRANSCRIPT_SESSION,
            CONVERSATION_CHUNK,
            TOOL_EVIDENCE_BUNDLE,
            COVERAGE_MANIFEST,
            PROJECTION_STATE,
            RETENTION_MANIFEST,
            SOURCE_REVISION_MEMBER,
            SOURCE_REVISION_MANIFEST,
            ACTIVE_SOURCE_REVISION,
        }
    )

    @classmethod
    def known(cls) -> frozenset[str]:
        return cls._KNOWN


COUCHDB_OWNED_DOC_TYPES = SourceDocType.known()


class ProjectionStatus:
    PENDING = "pending"
    PROJECTED = "projected"
    FAILED = "failed"

    _KNOWN = frozenset({PENDING, PROJECTED, FAILED})

    @classmethod
    def known(cls) -> frozenset[str]:
        return cls._KNOWN


class RetentionTier:
    """Hierarchical retention tiers (design "modified tiered retention")."""

    HOT_FULL = "hot_full"
    HOT_MANIFEST_ONLY = "hot_manifest_only"
    COLD_ARCHIVE_REF = "cold_archive_ref"

    # Ordered hot -> cold; a transition may only move forward (never re-inflate a
    # compacted/archived tier from inside the retention manager).
    _ORDER = (HOT_FULL, HOT_MANIFEST_ONLY, COLD_ARCHIVE_REF)

    @classmethod
    def known(cls) -> frozenset[str]:
        return frozenset(cls._ORDER)

    @classmethod
    def rank(cls, tier: str) -> int:
        return cls._ORDER.index(tier)


class OwnershipViolation(ValueError):
    """Raised when a plane-ownership rule is broken."""


class SourceRedactionLeak(ValueError):
    """Raised when a candidate source body still carries a leak after redaction.

    The message never embeds the raw leaking text -- only the leak category
    names, so the exception itself stays public-safe.
    """


# --- hashing primitives (parity-locked to transcript_model._sha256) -----------


def sha256_hash(value: str) -> str:
    """``"sha256:" + hexdigest`` -- identical scheme to the existing transcript
    pipeline so a CouchDB ``session_id_hash``/``content_hash`` is byte-identical
    to the one the parsers and packer already emit. Parity is asserted by tests.
    """

    digest = hashlib.sha256()
    for offset in range(0, len(value), _SHA256_CHUNK_CHARS):
        digest.update(value[offset : offset + _SHA256_CHUNK_CHARS].encode("utf-8"))
    return "sha256:" + digest.hexdigest()


def build_session_id_hash(provider: str, raw_session_id: str) -> str:
    """Canonical session identity hash: ``sha256(f"{provider}:{raw_session_id}")``.

    The raw session id is consumed here and never stored; only the hash leaves
    this function. Provider is normalized so casing drift ("Hermes" vs "hermes")
    cannot fork session identity between the live and historical ingest paths.
    """

    return sha256_hash(f"{canonicalize_provider(provider)}:{raw_session_id}")


def build_source_locator_hash(raw_locator: str) -> str:
    """Hash a private source path/locator. The raw locator never leaves here."""

    return sha256_hash(raw_locator)


def build_coverage_hash(content_hashes: Iterable[str]) -> str:
    """Order-independent hash over a set of member content hashes.

    Used as the ``coverage_hash`` for bundles and manifests so coverage can be
    compared without re-reading bodies (design multi-layer coverage gate).
    """

    joined = "\n".join(sorted(str(h) for h in content_hashes))
    return sha256_hash(joined)


# --- Pi scan cursor-key digests (single implementation; the Pi feed imports ---

PI_CURSOR_KEY_DOMAIN = "pi-couchdb-feed-cursor-key.v1"
_PI_SCAN_HASH_RE = re.compile(r"sha256:[0-9a-f]{64}\Z")


def cursor_key_digest(component: str, value: str) -> str:
    """Domain-separated digest of one normalized Pi scan-key component.

    Single implementation shared by the Pi feed cursor ordering and the
    persisted ``pi_scan_*`` document fields, so the stored index keys and the
    in-memory scan keys can never drift apart.
    """

    material = json.dumps(
        [PI_CURSOR_KEY_DOMAIN, component, value],
        ensure_ascii=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return "sha256:" + hashlib.sha256(material).hexdigest()


def pi_scan_position_keys(project: str, session_id_hash: str) -> tuple[str, str]:
    """Normalized ``(project_key, session_key)`` pair for one session document."""

    value = str(session_id_hash or "")
    session_key = (
        value
        if _PI_SCAN_HASH_RE.fullmatch(value)
        else cursor_key_digest("session", value)
    )
    return cursor_key_digest("project", str(project or "")), session_key


def build_source_hash(
    conversation_content_hashes: Iterable[str],
    tool_evidence_coverage_hashes: Iterable[str],
    *,
    observed_at_start: str = "",
    observed_at_end: str = "",
    conversation_revision_tokens: Iterable[str] = (),
    tool_evidence_revision_tokens: Iterable[str] = (),
) -> str:
    """Deterministic revision of all material source for one session."""

    payload = {
        "conversation_content_hashes": sorted(str(value) for value in conversation_content_hashes),
        "tool_evidence_coverage_hashes": sorted(
            str(value) for value in tool_evidence_coverage_hashes
        ),
        "observed_at_start": str(observed_at_start or ""),
        "observed_at_end": str(observed_at_end or ""),
        "conversation_revision_tokens": sorted(
            str(value) for value in conversation_revision_tokens
        ),
        "tool_evidence_revision_tokens": sorted(
            str(value) for value in tool_evidence_revision_tokens
        ),
    }
    return sha256_hash(json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(",", ":")))


def build_source_revision_token(
    document: Mapping[str, object],
    *,
    material_hash_field: str,
) -> str:
    """Hash one source document's material identity including its event window."""

    payload = {
        "document_ref_hash": sha256_hash(str(document.get("_id") or "")),
        "material_hash": str(document.get(material_hash_field) or ""),
        "observed_at_start": str(document.get("observed_at_start") or ""),
        "observed_at_end": str(document.get("observed_at_end") or ""),
        "position": {
            field: document.get(field)
            for field in (
                "turn_start_index",
                "turn_end_index",
                "part_index",
                "part_count",
                "char_start",
                "char_end",
                "evidence_index_start",
                "evidence_index_end",
            )
            if field in document
        },
    }
    return sha256_hash(
        json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
    )


def observed_time_bounds(
    *,
    sessions: Iterable[Mapping[str, object]],
    chunks: Iterable[Mapping[str, object]],
) -> tuple[str, str]:
    documents = [*sessions, *chunks]
    starts = [
        str(value)
        for document in documents
        if (value := document.get("observed_at_start") or document.get("started_at"))
    ]
    ends = [
        str(value)
        for document in documents
        if (
            value := document.get("observed_at_end")
            or document.get("ended_at")
            or document.get("observed_at_start")
        )
    ]
    start = _chronological_bound(starts, latest=False)
    end = _chronological_bound(ends, latest=True) or start
    return start, end


def normalize_observed_interval(start: object, end: object) -> tuple[str, str] | None:
    """Return one UTC-normalized interval, or None for missing/invalid bounds."""

    raw_start = str(start or "").strip()
    raw_end = str(end or raw_start).strip()
    if not raw_start or not raw_end:
        return None
    parsed: list[datetime] = []
    for value in (raw_start, raw_end):
        try:
            item = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
        if item.tzinfo is None:
            item = item.replace(tzinfo=timezone.utc)
        parsed.append(item.astimezone(timezone.utc))
    if parsed[0] > parsed[1]:
        return None
    return (
        parsed[0].isoformat().replace("+00:00", "Z"),
        parsed[1].isoformat().replace("+00:00", "Z"),
    )


def _chronological_bound(values: Iterable[str], *, latest: bool) -> str:
    parsed_values: list[tuple[datetime, str]] = []
    fallback_values: list[str] = []
    for value in values:
        text = str(value or "").strip()
        if not text:
            continue
        fallback_values.append(text)
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            continue
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        parsed_values.append((parsed.astimezone(timezone.utc), text))
    if parsed_values:
        selected = max(parsed_values) if latest else min(parsed_values)
        return selected[1]
    if not fallback_values:
        return ""
    return max(fallback_values) if latest else min(fallback_values)


def _hash_hex(value: str) -> str:
    return value.split(":", 1)[1] if value.startswith("sha256:") else value


# --- deterministic document ids ----------------------------------------------


def session_doc_id(session_id_hash: str) -> str:
    return f"{SourceDocType.TRANSCRIPT_SESSION}:{_hash_hex(session_id_hash)}"


def conversation_chunk_doc_id(session_id_hash: str, chunk_id: str) -> str:
    # Keyed on the content-addressed chunk_id (not part_index): a session
    # produces many chunks that all share part_index=1, so part_index alone would
    # collide. chunk_id is unique and deterministic, which keeps the upsert
    # idempotent for identical source and distinct for distinct content.
    return f"{SourceDocType.CONVERSATION_CHUNK}:{_hash_hex(session_id_hash)}:{chunk_id}"


def tool_evidence_bundle_doc_id(session_id_hash: str, part_index: int) -> str:
    return f"{SourceDocType.TOOL_EVIDENCE_BUNDLE}:{_hash_hex(session_id_hash)}:p{int(part_index):03d}"


def coverage_manifest_doc_id(session_id_hash: str) -> str:
    return f"{SourceDocType.COVERAGE_MANIFEST}:{_hash_hex(session_id_hash)}"


def projection_state_doc_id(session_id_hash: str) -> str:
    return f"{SourceDocType.PROJECTION_STATE}:{_hash_hex(session_id_hash)}"


def retention_manifest_doc_id(session_id_hash: str) -> str:
    return f"{SourceDocType.RETENTION_MANIFEST}:{_hash_hex(session_id_hash)}"


def source_revision_member_doc_id(
    session_id_hash: str,
    source_revision: str,
    source_document_id: str,
) -> str:
    """Immutable member id scoped to one session source revision.

    Existing source-document ids remain unchanged.  The extra immutable member
    record captures which exact version of that legacy document a revision
    selected without embedding its public-safe body in the control plane.
    """

    return (
        f"{SourceDocType.SOURCE_REVISION_MEMBER}:{_hash_hex(session_id_hash)}:"
        f"{_hash_hex(source_revision)}:{_hash_hex(sha256_hash(source_document_id))}"
    )


def source_revision_manifest_doc_id(session_id_hash: str, source_revision: str) -> str:
    return (
        f"{SourceDocType.SOURCE_REVISION_MANIFEST}:{_hash_hex(session_id_hash)}:"
        f"{_hash_hex(source_revision)}"
    )


def active_source_revision_pointer_doc_id(session_id_hash: str) -> str:
    return f"{SourceDocType.ACTIVE_SOURCE_REVISION}:{_hash_hex(session_id_hash)}"


# --- boundary assertions ------------------------------------------------------


def assert_couchdb_owned(doc_type: str) -> None:
    if doc_type not in COUCHDB_OWNED_DOC_TYPES:
        raise OwnershipViolation(
            f"doc_type not owned by the CouchDB source plane: {doc_type}"
        )


def assert_index_target_allowed(target_profile: str) -> None:
    """The only RetiredIndexBridge projection target after cutover is ``session-memory``.

    ``transcript-memory`` is explicitly rejected so a projection_state document
    can never record the retired profile as its destination.
    """

    if target_profile == RETIRED_TRANSCRIPT_MEMORY_PROFILE:
        raise OwnershipViolation(
            "transcript-memory is retired and is not a valid RetiredIndexBridge projection target"
        )
    if target_profile != INDEX_RECALL_PROFILE:
        raise OwnershipViolation(
            f"RetiredIndexBridge projection target must be {INDEX_RECALL_PROFILE!r}, got {target_profile!r}"
        )


def assert_source_text_clean(text: str) -> None:
    """Fail-closed redaction boundary: reject any body that still leaks.

    Mirrors the ingress ``public_ingress_leak_violations`` gate so a CouchDB
    write enforces the same contract as a RetiredIndexBridge delivery.
    """

    violations = public_ingress_leak_violations(text)
    if violations:
        raise SourceRedactionLeak(
            "source body failed leak check; categories=" + ",".join(sorted(set(violations)))
        )


def assert_hash_like(field: str, value: str) -> None:
    if not value:
        raise ValueError(f"{field} is required")
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", value):
        raise ValueError(f"{field} must be a 'sha256:<hex>' hash, never a raw value")

# --- Pi source-stream receive contract -------------------------------------
# Producer wire: dendrite ``pi_source_stream.v1`` on part 1. Incoming wire is
# validated, never mutated; no attestation field is copied into stored docs.

PI_SOURCE_WIRE_SCHEMA_VERSION = "pi_source_stream.v1"
# Canonical chain seed; the literal producer label is never accepted on receive.
PI_SOURCE_PREFIX_SEED = sha256_hash("dendrite-pi-source-prefix.v1")
PI_SOURCE_REDACTION_VERSION = REDACTION_VERSION

_PI_WIRE_KEYS = frozenset(
    {
        "schema_version",
        "provider",
        "session_id_hash",
        "source_locator_hash",
        "source_revision",
        "records",
        "spans",
        "attestation",
        "extraction_eligible",
    }
)
_PI_RECORD_KEYS = frozenset(
    {
        "source_ordinal",
        "position",
        "kind",
        "role",
        "observed_at",
        "timestamp_quality",
        "redacted_text",
        "summary_context",
        "raw_record_sha256",
        "redacted_record_sha256",
        "prefix_digest_after",
        "event_id_hash",
        "parent_id_hash",
    }
)
_PI_POSITION_KEYS = frozenset(
    {"position_kind", "raw_byte_start", "raw_byte_end", "sqlite_row_key"}
)
_PI_SPAN_KEYS = frozenset(
    {"source_ordinal", "redacted_utf8_start", "redacted_utf8_end"}
)
_PI_ATTESTATION_KEYS = frozenset(
    {
        "provider",
        "session_id_hash",
        "source_locator_hash",
        "source_revision",
        "scanned_ordinal_start",
        "scanned_ordinal_end",
        "total_raw_records",
        "emitted_turn_records",
        "emitted_compaction_records",
        "intentionally_filtered_records",
        "corrupt_or_unknown_records",
        "stream_complete",
        "compaction_events_preserved",
        "redaction_untruncated",
        "prefix_digest",
        "redaction_version",
    }
)
_PI_SAFE_TOKEN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:+-]{0,127}\Z")


class PiSourceStreamRejected(ValueError):
    """Fail-closed receive failure; ``reason`` is a fixed public-safe code."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class PiSourceRecordView:
    source_ordinal: int
    kind: str
    observed_at: str
    redacted_text: str = field(repr=False)


@dataclass(frozen=True)
class PiSourceStreamView:
    """Attestation-free result: only what document builders are allowed to see."""

    provider: str
    session_id_hash: str
    source_locator_hash: str
    source_revision_digest: str
    redaction_version: str
    records: tuple[PiSourceRecordView, ...]


def _pi_reject(reason: str) -> PiSourceStreamRejected:
    return PiSourceStreamRejected(reason)


def _pi_mapping(value: object, allowed: frozenset[str], reason: str) -> dict:
    if not isinstance(value, Mapping) or set(value) != allowed:
        raise _pi_reject(reason)
    return dict(value)


def _pi_int(value: object, reason: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise _pi_reject(reason)
    return value


def _pi_bool(value: object, reason: str) -> bool:
    if not isinstance(value, bool):
        raise _pi_reject(reason)
    return value


def _pi_token(value: object, reason: str) -> str:
    if (
        not isinstance(value, str)
        or not value
        or len(value) > 128
        or not _PI_SAFE_TOKEN.fullmatch(value)
    ):
        raise _pi_reject(reason)
    return value


def _pi_hash(value: object, reason: str) -> str:
    if not isinstance(value, str):
        raise _pi_reject(reason)
    try:
        assert_hash_like("pi_source_hash", value)
    except ValueError:
        raise _pi_reject(reason) from None
    return value


def _pi_clean(text: str, reason: str) -> None:
    try:
        assert_source_text_clean(text)
    except SourceRedactionLeak:
        raise _pi_reject(reason) from None


def validate_pi_source_stream(wire: object) -> PiSourceStreamView:
    """Validate the producer wire end to end; failures carry only a reason code."""
    stream = _pi_mapping(wire, _PI_WIRE_KEYS, "pi_source_wire_invalid")
    if stream["schema_version"] != PI_SOURCE_WIRE_SCHEMA_VERSION:
        raise _pi_reject("pi_source_schema_unsupported")
    if not _pi_bool(stream["extraction_eligible"], "pi_source_not_extraction_eligible"):
        raise _pi_reject("pi_source_not_extraction_eligible")

    provider = _pi_token(stream["provider"], "pi_source_provider_invalid")
    session_id_hash = _pi_hash(stream["session_id_hash"], "pi_source_session_id_invalid")
    source_locator_hash = _pi_hash(stream["source_locator_hash"], "pi_source_locator_invalid")
    source_revision = _pi_token(stream["source_revision"], "pi_source_revision_invalid")
    attestation = _pi_mapping(
        stream["attestation"], _PI_ATTESTATION_KEYS, "pi_source_attestation_invalid"
    )
    if (
        attestation["provider"] != provider
        or attestation["session_id_hash"] != session_id_hash
        or attestation["source_locator_hash"] != source_locator_hash
        or attestation["source_revision"] != source_revision
        or attestation["redaction_version"] != PI_SOURCE_REDACTION_VERSION
    ):
        raise _pi_reject("pi_source_attestation_identity_mismatch")
    for key in ("stream_complete", "compaction_events_preserved", "redaction_untruncated"):
        if not _pi_bool(attestation[key], "pi_source_attestation_incomplete"):
            raise _pi_reject("pi_source_attestation_incomplete")

    count_keys = (
        "total_raw_records",
        "emitted_turn_records",
        "emitted_compaction_records",
        "intentionally_filtered_records",
        "corrupt_or_unknown_records",
    )
    counts = {key: _pi_int(attestation[key], "pi_source_attestation_invalid") for key in count_keys}
    scan_start = _pi_int(attestation["scanned_ordinal_start"], "pi_source_attestation_invalid")
    scan_end = _pi_int(attestation["scanned_ordinal_end"], "pi_source_attestation_invalid")
    if scan_start > scan_end or scan_end > counts["total_raw_records"]:
        raise _pi_reject("pi_source_scan_bounds_invalid")
    accounted = sum(counts[key] for key in count_keys[1:])
    if accounted != counts["total_raw_records"]:
        raise _pi_reject("pi_source_record_accounting_invalid")
    attested_prefix = _pi_hash(attestation["prefix_digest"], "pi_source_prefix_invalid")

    raw_records = stream["records"]
    raw_spans = stream["spans"]
    if (
        not isinstance(raw_records, list)
        or not raw_records
        or not isinstance(raw_spans, list)
        or len(raw_spans) != len(raw_records)
    ):
        raise _pi_reject("pi_source_records_invalid")

    records: list[PiSourceRecordView] = []
    prefix = PI_SOURCE_PREFIX_SEED
    byte_offset = 0
    previous_ordinal = -1
    turns = 0
    compactions = 0
    for raw_record, raw_span in zip(raw_records, raw_spans):
        record = _pi_mapping(raw_record, _PI_RECORD_KEYS, "pi_source_record_invalid")
        ordinal = _pi_int(record["source_ordinal"], "pi_source_record_invalid")
        if ordinal <= previous_ordinal:
            raise _pi_reject("pi_source_ordinal_order_invalid")
        previous_ordinal = ordinal

        position = _pi_mapping(record["position"], _PI_POSITION_KEYS, "pi_source_position_invalid")
        position_kind = position["position_kind"]
        if position_kind == "jsonl_bytes":
            if position["sqlite_row_key"] is not None:
                raise _pi_reject("pi_source_position_invalid")
            byte_start = _pi_int(position["raw_byte_start"], "pi_source_position_invalid")
            byte_end = _pi_int(position["raw_byte_end"], "pi_source_position_invalid")
            if byte_start > byte_end:
                raise _pi_reject("pi_source_position_invalid")
        elif position_kind == "sqlite_row":
            if position["raw_byte_start"] is not None or position["raw_byte_end"] is not None:
                raise _pi_reject("pi_source_position_invalid")
            _pi_int(position["sqlite_row_key"], "pi_source_position_invalid")
        else:
            raise _pi_reject("pi_source_position_invalid")

        kind = record["kind"]
        role = record["role"]
        if kind == "turn":
            if role not in ("user", "assistant") or record["summary_context"] is not None:
                raise _pi_reject("pi_source_record_invalid")
            turns += 1
        elif kind == "compaction_complete":
            if role is not None:
                raise _pi_reject("pi_source_record_invalid")
            compactions += 1
        else:
            raise _pi_reject("pi_source_record_invalid")

        quality = record["timestamp_quality"]
        observed = record["observed_at"]
        if quality == "missing":
            if observed is not None:
                raise _pi_reject("pi_source_timestamp_invalid")
            observed_at = ""
        elif quality == "exact_turn_ts":
            observed_at = _pi_token(observed, "pi_source_timestamp_invalid")
        else:
            raise _pi_reject("pi_source_timestamp_invalid")

        text = record["redacted_text"]
        summary = record["summary_context"]
        if not isinstance(text, str) or len(text) > MAX_TRANSCRIPT_CHUNK_TEXT_CHARS:
            raise _pi_reject("pi_source_record_over_size_limit")
        if summary is not None and (
            not isinstance(summary, str) or len(summary) > MAX_TRANSCRIPT_CHUNK_TEXT_CHARS
        ):
            raise _pi_reject("pi_source_record_over_size_limit")
        _pi_clean(text, "pi_source_leak_blocked")
        if summary is not None:
            _pi_clean(summary, "pi_source_leak_blocked")
        if redact_public_ingress_text(text) != text or (
            summary is not None and redact_public_ingress_text(summary) != summary
        ):
            raise _pi_reject("pi_source_redaction_not_fixed_point")

        raw_hash = _pi_hash(record["raw_record_sha256"], "pi_source_record_hash_invalid")
        if _pi_hash(record["redacted_record_sha256"], "pi_source_record_hash_invalid") != sha256_hash(
            text
        ):
            raise _pi_reject("pi_source_record_hash_invalid")
        for optional_key in ("event_id_hash", "parent_id_hash"):
            if record[optional_key] is not None:
                _pi_hash(record[optional_key], "pi_source_record_hash_invalid")
        prefix = sha256_hash(f"{prefix}\n{ordinal}\n{kind}\n{raw_hash}")
        if record["prefix_digest_after"] != prefix:
            raise _pi_reject("pi_source_prefix_invalid")

        span = _pi_mapping(raw_span, _PI_SPAN_KEYS, "pi_source_span_invalid")
        byte_end = byte_offset + len(text.encode("utf-8"))
        if (
            _pi_int(span["source_ordinal"], "pi_source_span_invalid") != ordinal
            or _pi_int(span["redacted_utf8_start"], "pi_source_span_invalid") != byte_offset
            or _pi_int(span["redacted_utf8_end"], "pi_source_span_invalid") != byte_end
        ):
            raise _pi_reject("pi_source_span_invalid")
        byte_offset = byte_end + 1
        records.append(PiSourceRecordView(ordinal, kind, observed_at, text))

    if turns != counts["emitted_turn_records"] or compactions != counts["emitted_compaction_records"]:
        raise _pi_reject("pi_source_record_accounting_invalid")
    if prefix != attested_prefix:
        raise _pi_reject("pi_source_prefix_invalid")

    body = "\n".join(record.redacted_text for record in records)
    if len(body.encode("utf-8")) > MAX_REQUEST_BYTES:
        raise _pi_reject("pi_source_body_over_size_limit")
    _pi_clean(body, "pi_source_leak_blocked")
    return PiSourceStreamView(
        provider=provider,
        session_id_hash=session_id_hash,
        source_locator_hash=source_locator_hash,
        source_revision_digest=sha256_hash(source_revision),
        redaction_version=PI_SOURCE_REDACTION_VERSION,
        records=tuple(records),
    )


def build_pi_source_stream_session_document(
    *, stream: PiSourceStreamView, project: str
) -> dict:
    """Build the source-identity document; only hashes leave the receive gate."""
    if not isinstance(stream, PiSourceStreamView) or not stream.records:
        raise _pi_reject("pi_source_records_invalid")
    first = stream.records[0].observed_at
    last = stream.records[-1].observed_at
    session = TranscriptSession(
        session_id_hash=stream.session_id_hash,
        provider=stream.provider,
        project=project,
        started_at=first,
        ended_at=last,
        observed_at_start=first,
        observed_at_end=last,
        source_hash=sha256_hash("\n".join(r.redacted_text for r in stream.records)),
        materialized_at="",
        source_status="source_locator_private_spool_only",
        source_locator_hash=stream.source_locator_hash,
    )
    return build_transcript_session_document(session=session)


def build_pi_source_stream_documents(
    *, stream: PiSourceStreamView, project: str
) -> tuple[dict, ...]:
    """Build untruncated chunk docs, splitting only at validated record spans."""
    if not isinstance(stream, PiSourceStreamView) or not stream.records:
        raise _pi_reject("pi_source_records_invalid")
    groups: list[tuple[int, int]] = []
    group_start = 0
    chars = 0
    for index, record in enumerate(stream.records):
        text_chars = len(record.redacted_text)
        if text_chars > MAX_TRANSCRIPT_CHUNK_TEXT_CHARS:
            raise _pi_reject("pi_source_record_over_size_limit")
        separator = 1 if index > group_start else 0
        if chars + separator + text_chars > MAX_TRANSCRIPT_CHUNK_TEXT_CHARS:
            if index == group_start:
                raise _pi_reject("pi_source_record_over_size_limit")
            groups.append((group_start, index))
            group_start = index
            chars = 0
            separator = 0
        chars += separator + text_chars
    groups.append((group_start, len(stream.records)))

    char_offsets: list[int] = []
    offset = 0
    for record in stream.records:
        char_offsets.append(offset)
        offset += len(record.redacted_text) + 1

    documents: list[dict] = []
    for part_index, (start, end) in enumerate(groups, 1):
        group = stream.records[start:end]
        body = "\n".join(record.redacted_text for record in group)
        char_start = char_offsets[start]
        char_end = char_offsets[end - 1] + len(group[-1].redacted_text)
        chunk_id = sha256_hash(
            f"{stream.source_revision_digest}:{stream.session_id_hash}:{char_start}:{char_end}"
        )
        doc = _base_document(
            doc_type=SourceDocType.CONVERSATION_CHUNK,
            doc_id=conversation_chunk_doc_id(stream.session_id_hash, chunk_id),
            provider=stream.provider,
            project=project,
            session_id_hash=stream.session_id_hash,
            source_locator_hash=stream.source_locator_hash,
            redaction_version=stream.redaction_version,
        )
        doc.update(
            {
                "chunk_id": chunk_id,
                "turn_start_index": group[0].source_ordinal,
                "turn_end_index": group[-1].source_ordinal,
                "char_start": char_start,
                "char_end": char_end,
                "part_index": part_index,
                "part_count": len(groups),
                "observed_at_start": group[0].observed_at,
                "observed_at_end": group[-1].observed_at,
                "content_hash": sha256_hash(body),
                "source_status": "source_locator_private_spool_only",
                "body": body,
            }
        )
        documents.append(_finalize(doc))
    return tuple(documents)


# --- document builders --------------------------------------------------------


def _base_document(
    *,
    doc_type: str,
    doc_id: str,
    provider: str,
    project: str,
    session_id_hash: str,
    source_locator_hash: str,
    redaction_version: str,
) -> dict:
    assert_couchdb_owned(doc_type)
    assert_hash_like("session_id_hash", session_id_hash)
    if source_locator_hash:
        assert_hash_like("source_locator_hash", source_locator_hash)
    return {
        "_id": doc_id,
        "doc_type": doc_type,
        "schema_version": COUCHDB_SOURCE_SCHEMA_VERSION,
        "owner": COUCHDB_SOURCE_OWNER,
        "provider": provider,
        "project": canonicalize_project(project),
        "session_id_hash": session_id_hash,
        "source_locator_hash": source_locator_hash,
        "redaction_version": redaction_version,
    }


def _assert_no_secret_like_keys_deep(value: object) -> None:
    """Recursive secret-like-key screen.

    ``assert_no_secret_like_metadata`` only inspects top-level keys; a CouchDB
    source document nests blocks (e.g. ``ledger_comparison``), so a credential
    smuggled into a nested key must be rejected too.
    """

    if isinstance(value, Mapping):
        assert_no_secret_like_metadata(dict(value))
        for item in value.values():
            _assert_no_secret_like_keys_deep(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _assert_no_secret_like_keys_deep(item)


def _finalize(document: dict) -> dict:
    """Last-line public-safety checks applied to every built document."""

    _assert_no_secret_like_keys_deep(document)
    leaks = public_ingress_leak_violations(json.dumps(document, ensure_ascii=False))
    if leaks:
        raise SourceRedactionLeak(
            "document failed leak check; categories=" + ",".join(sorted(set(leaks)))
        )
    return document


def repo_usage_pattern_doc_id(idempotency_key: str) -> str:
    if not idempotency_key:
        raise ValueError("original ingress natural key is required")
    return f"{SourceDocType.REPO_USAGE_PATTERN}:{_hash_hex(sha256_hash(idempotency_key))}"


def build_repo_usage_pattern_document(*, payload: Mapping, job_id: str) -> dict:
    """Preserve a procedural original without publishing any recall authority."""
    if payload.get("kind") != SourceDocType.REPO_USAGE_PATTERN or payload.get("targetProfile") != "index-procedural-memory":
        raise ValueError("unsupported procedural source destination")
    package = payload["payload"]
    original = package["document"]
    metadata = original["metadata"]
    source = payload["source"]
    body = str(original["body"])
    assert_source_text_clean(body)
    if sha256_hash(body) != payload.get("contentHash"):
        raise ValueError("procedural source content hash mismatch")
    provider = str(metadata.get("provider") or source.get("provider") or "")
    project = str(metadata.get("project") or source.get("project") or "")
    if not provider or not project or not job_id:
        raise ValueError("procedural source provenance is required")
    doc = _base_document(
        doc_type=SourceDocType.REPO_USAGE_PATTERN,
        doc_id=repo_usage_pattern_doc_id(str(payload.get("idempotencyKey") or "")),
        provider=provider, project=project,
        session_id_hash=str(metadata.get("session_id_hash") or ""),
        source_locator_hash="", redaction_version=str(package["redactionVersion"]),
    )
    doc.update({
        "body": body, "content_hash": str(payload["contentHash"]),
        "original_document": dict(original), "source": dict(source),
        "document_kind": SourceDocType.REPO_USAGE_PATTERN,
        "target_profile": "index-procedural-memory",
        "processing_stage": "raw_source_stored", "authority": "non_authoritative_original",
        "recall_eligible": False, "projection_enabled": False,
        "provenance": {"job_id": job_id,
                       "original_idempotency_key": str(payload["idempotencyKey"]),
                       "wire_identity_hash": sha256_hash(json.dumps(dict(payload), sort_keys=True, separators=(",", ":"), ensure_ascii=False))},
    })
    if source.get("provider") and source["provider"] != provider:
        raise ValueError("procedural source provider mismatch")
    if source.get("project") and source["project"] != project:
        raise ValueError("procedural source project mismatch")
    return _finalize(doc)


def build_transcript_session_document(*, session: TranscriptSession) -> dict:
    doc = _base_document(
        doc_type=SourceDocType.TRANSCRIPT_SESSION,
        doc_id=session_doc_id(session.session_id_hash),
        provider=session.provider,
        project=session.project,
        session_id_hash=session.session_id_hash,
        source_locator_hash=session.source_locator_hash,
        redaction_version=REDACTION_VERSION,
    )
    pi_scan_project_key, pi_scan_session_key = pi_scan_position_keys(
        canonicalize_project(session.project), session.session_id_hash
    )
    doc.update(
        {
            "started_at": session.started_at,
            "ended_at": session.ended_at,
            "observed_at_start": session.observed_at_start,
            "observed_at_end": session.observed_at_end,
            "source_hash": session.source_hash,
            "materialized_at": session.materialized_at,
            "source_status": session.source_status,
            "pi_scan_project_key": pi_scan_project_key,
            "pi_scan_session_key": pi_scan_session_key,
        }
    )
    if session.project_provenance:
        doc["project_provenance"] = session.project_provenance
    if session.project_scope_kind:
        doc["project_scope_kind"] = session.project_scope_kind
    return _finalize(doc)


def build_conversation_chunk_document(*, chunk: TranscriptChunk, source_locator_hash: str = "") -> dict:
    # TranscriptChunk text is only redaction.v2-redacted, which intentionally
    # keeps local runtime paths for conversation text. The CouchDB source store
    # holds the *public-safe* body (the same stricter pass the ingress worker
    # applies before any delivery), so apply it here and recompute the hash over
    # the stored bytes. The content-addressed chunk_id (over the v2 text) is kept
    # as the stable doc key.
    body = redact_public_ingress_text(chunk.redacted_text)
    assert_source_text_clean(body)
    content_hash = sha256_hash(body)
    doc = _base_document(
        doc_type=SourceDocType.CONVERSATION_CHUNK,
        doc_id=conversation_chunk_doc_id(chunk.session_id_hash, chunk.chunk_id),
        provider=chunk.provider,
        project=chunk.project,
        session_id_hash=chunk.session_id_hash,
        source_locator_hash=source_locator_hash,
        redaction_version=chunk.redaction_version,
    )
    doc.update(
        {
            "chunk_id": chunk.chunk_id,
            "turn_start_index": chunk.turn_start_index,
            "turn_end_index": chunk.turn_end_index,
            "part_index": chunk.part_index,
            "part_count": chunk.part_count,
            "char_start": chunk.char_start,
            "char_end": chunk.char_end,
            "observed_at_start": chunk.observed_at_start,
            "observed_at_end": chunk.observed_at_end,
            "content_hash": content_hash,
            "source_status": chunk.source_status,
            "body": body,
        }
    )
    if chunk.project_provenance:
        doc["project_provenance"] = chunk.project_provenance
    if chunk.project_scope_kind:
        doc["project_scope_kind"] = chunk.project_scope_kind
    return _finalize(doc)


def build_tool_evidence_bundle_document(
    *,
    session_id_hash: str,
    provider: str,
    project: str,
    part_index: int,
    part_count: int,
    evidence_index_start: int,
    evidence_index_end: int,
    record_content_hashes: Iterable[str],
    body: str,
    observed_at_start: str = "",
    observed_at_end: str = "",
    source_locator_hash: str = "",
    redaction_version: str = REDACTION_VERSION,
) -> dict:
    """A bounded tool-evidence bundle: smaller than a session, larger than an item.

    The bundle records its session linkage, evidence index range, the member
    record content hashes, and a ``coverage_hash`` over them so partial coverage
    can be verified and a single bundle re-processed without re-reading bodies.
    """

    member_hashes = [str(h) for h in record_content_hashes]
    if evidence_index_start > evidence_index_end:
        raise ValueError("evidence_index_start must be <= evidence_index_end")
    assert_source_text_clean(body)
    doc = _base_document(
        doc_type=SourceDocType.TOOL_EVIDENCE_BUNDLE,
        doc_id=tool_evidence_bundle_doc_id(session_id_hash, part_index),
        provider=provider,
        project=project,
        session_id_hash=session_id_hash,
        source_locator_hash=source_locator_hash,
        redaction_version=redaction_version,
    )
    doc.update(
        {
            "part_index": part_index,
            "part_count": part_count,
            "evidence_index_start": evidence_index_start,
            "evidence_index_end": evidence_index_end,
            "evidence_count": len(member_hashes),
            "record_content_hashes": member_hashes,
            "coverage_hash": build_coverage_hash(member_hashes),
            "content_hash": sha256_hash(body),
            "observed_at_start": observed_at_start,
            "observed_at_end": observed_at_end or observed_at_start,
            "body": body,
        }
    )
    return _finalize(doc)


def build_coverage_manifest_document(
    *,
    session_id_hash: str,
    provider: str,
    project: str,
    conversation_chunk_count: int,
    tool_evidence_bundle_count: int,
    conversation_content_hashes: Iterable[str],
    tool_evidence_coverage_hashes: Iterable[str],
    source_locator_hash: str = "",
    ledger_comparison: Mapping[str, object] | None = None,
    project_authority: Mapping[str, object] | None = None,
    observed_at_start: str = "",
    observed_at_end: str = "",
    conversation_revision_tokens: Iterable[str] = (),
    tool_evidence_revision_tokens: Iterable[str] = (),
) -> dict:
    """Per-session coverage state consumed by the M5 retirement gate.

    Holds the counts and coverage hashes for conversation chunks and tool
    evidence bundles, an optional comparison block against ledger/ingress and the
    RetiredIndexBridge candidate set (comparison only -- RetiredIndexBridge project metadata is never
    trusted as authority), and the project-authority resolution (source tier,
    ambiguity, RetiredIndexBridge project mismatch) so the retirement gate can exclude
    ambiguous sessions from irreversible retirement proof.
    """

    conv_hashes = [str(h) for h in conversation_content_hashes]
    bundle_hashes = [str(h) for h in tool_evidence_coverage_hashes]
    conversation_coverage_hash = build_coverage_hash(conv_hashes)
    tool_evidence_coverage_hash = build_coverage_hash(bundle_hashes)
    doc = _base_document(
        doc_type=SourceDocType.COVERAGE_MANIFEST,
        doc_id=coverage_manifest_doc_id(session_id_hash),
        provider=provider,
        project=project,
        session_id_hash=session_id_hash,
        source_locator_hash=source_locator_hash,
        redaction_version=REDACTION_VERSION,
    )
    doc.update(
        {
            "conversation_chunk_count": conversation_chunk_count,
            "tool_evidence_bundle_count": tool_evidence_bundle_count,
            "conversation_coverage_hash": conversation_coverage_hash,
            "tool_evidence_coverage_hash": tool_evidence_coverage_hash,
            "source_hash": build_source_hash(
                conv_hashes,
                bundle_hashes,
                observed_at_start=observed_at_start,
                observed_at_end=observed_at_end,
                conversation_revision_tokens=conversation_revision_tokens,
                tool_evidence_revision_tokens=tool_evidence_revision_tokens,
            ),
            "observed_at_start": observed_at_start,
            "observed_at_end": observed_at_end,
            "ledger_comparison": dict(ledger_comparison or {}),
            "project_authority": dict(project_authority or {}),
        }
    )
    return _finalize(doc)


def build_projection_state_document(
    *,
    session_id_hash: str,
    provider: str,
    project: str,
    projection_status: str,
    target_profile: str = INDEX_RECALL_PROFILE,
    session_memory_knowledge_id: str = "",
    active_content_hash: str = "",
    failure_reason: str = "",
    source_locator_hash: str = "",
    source_hash: str = "",
    projected_source_hash: str = "",
    materialized_at: str = "",
) -> dict:
    """Tracks projection of the derived session-memory to RetiredIndexBridge.

    ``target_profile`` is checked against the ownership rule so the retired
    ``transcript-memory`` profile can never be recorded as a projection target.

    ``active_content_hash`` (additive) records the ``content_hash`` of the
    currently-projected session-memory body. It is the join key the PostgreSQL
    projection authority resolver matches against. Populated on the SUCCESS
    (PROJECTED) path; left "" on failure paths.
    """

    assert_index_target_allowed(target_profile)
    if projection_status not in ProjectionStatus.known():
        raise ValueError(f"unknown projection_status: {projection_status}")
    # A PROJECTED state without an active_content_hash would leave the authority
    # resolver with no currentness join key, so require it on the success path.
    # Failure paths use FAILED and are unaffected.
    if projection_status == ProjectionStatus.PROJECTED and not active_content_hash:
        raise ValueError("active_content_hash is required for projected state")
    if active_content_hash:
        # Defensive: a malformed hash stored here would silently break the
        # authority resolver's currentness match later.
        assert_hash_like("active_content_hash", active_content_hash)
    if source_hash:
        assert_hash_like("source_hash", source_hash)
    if projected_source_hash:
        assert_hash_like("projected_source_hash", projected_source_hash)
    doc = _base_document(
        doc_type=SourceDocType.PROJECTION_STATE,
        doc_id=projection_state_doc_id(session_id_hash),
        provider=provider,
        project=project,
        session_id_hash=session_id_hash,
        source_locator_hash=source_locator_hash,
        redaction_version=REDACTION_VERSION,
    )
    doc.update(
        {
            "target_profile": target_profile,
            "projection_status": projection_status,
            "session_memory_knowledge_id": session_memory_knowledge_id,
            "active_content_hash": active_content_hash,
            "source_hash": source_hash,
            "projected_source_hash": projected_source_hash,
            "materialized_at": materialized_at,
            "failure_reason": failure_reason,
        }
    )
    return _finalize(doc)


def build_retention_manifest_document(
    *,
    session_id_hash: str,
    provider: str,
    project: str,
    tier: str,
    cold_archive_ref: str = "",
    source_locator_hash: str = "",
) -> dict:
    """Per-session retention tier state (hot full -> hot manifest -> cold ref)."""

    if tier not in RetentionTier.known():
        raise ValueError(f"unknown retention tier: {tier}")
    if tier == RetentionTier.COLD_ARCHIVE_REF and not cold_archive_ref:
        raise ValueError("cold_archive_ref is required for the cold_archive_ref tier")
    doc = _base_document(
        doc_type=SourceDocType.RETENTION_MANIFEST,
        doc_id=retention_manifest_doc_id(session_id_hash),
        provider=provider,
        project=project,
        session_id_hash=session_id_hash,
        source_locator_hash=source_locator_hash,
        redaction_version=REDACTION_VERSION,
    )
    doc.update(
        {
            "tier": tier,
            "cold_archive_ref": cold_archive_ref,
        }
    )
    return _finalize(doc)


__all__ = [
    "COUCHDB_SOURCE_SCHEMA_VERSION",
    "COUCHDB_SOURCE_OWNER",
    "COUCHDB_OWNED_DOC_TYPES",
    "INDEX_RECALL_PROFILE",
    "RETIRED_TRANSCRIPT_MEMORY_PROFILE",
    "SourceDocType",
    "ProjectionStatus",
    "RetentionTier",
    "OwnershipViolation",
    "SourceRedactionLeak",
    "SecretLikeMetadataError",
    "assert_no_secret_like_metadata",
    "assert_couchdb_owned",
    "assert_index_target_allowed",
    "assert_source_text_clean",
    "assert_hash_like",
    "sha256_hash",
    "build_session_id_hash",
    "build_source_locator_hash",
    "build_coverage_hash",
    "build_source_hash",
    "build_source_revision_token",
    "observed_time_bounds",
    "session_doc_id",
    "conversation_chunk_doc_id",
    "tool_evidence_bundle_doc_id",
    "coverage_manifest_doc_id",
    "projection_state_doc_id",
    "retention_manifest_doc_id",
    "source_revision_member_doc_id",
    "source_revision_manifest_doc_id",
    "active_source_revision_pointer_doc_id",
    "build_transcript_session_document",
    "build_conversation_chunk_document",
    "build_tool_evidence_bundle_document",
    "build_coverage_manifest_document",
    "build_projection_state_document",
    "build_retention_manifest_document",
    "ToolEvidenceSummaryRecord",
    "TranscriptChunk",
    "TranscriptSession",
    "PiSourceStreamRejected",
    "PiSourceStreamView",
    "PI_SOURCE_WIRE_SCHEMA_VERSION",
    "validate_pi_source_stream",
    "build_pi_source_stream_session_document",
    "build_pi_source_stream_documents",
]
