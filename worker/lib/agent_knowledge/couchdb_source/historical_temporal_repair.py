"""Repair historical CouchDB temporal gaps from re-parsed provider evidence.

This command is intentionally narrower than transcript migration: it never
calls ``put`` for transcript/session/chunk imports.  It reads a bounded live
snapshot of temporal-gap conversation chunks, re-parses the selected provider
sources, and conditionally patches only a deterministic document id whose
content hash *and* CouchDB revision still match that snapshot.
"""

from __future__ import annotations

import argparse
import base64
import itertools
import json
import math
import os
import re
import sys
import tempfile
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .couchdb_http_store import CouchDBHttpSourceStore
from .document_model import (
    SourceDocType,
    SourceRedactionLeak,
    build_conversation_chunk_document,
    build_source_locator_hash,
    normalize_observed_interval,
    sha256_hash,
)
from .migration_cli import (
    MIGRATION_PROVIDERS,
    _gemini_project_from_path,
    _grok_project_from_path,
    _has_symlink_component_below,
    convert_gemini_json_to_fixture,
    extract_cwd,
)
from .project_authority import ProjectAuthorityInput, resolve_project
from .session_memory_materializer import (
    mark_projection_pending_if_source_changed,
    update_coverage_with_tool_evidence,
)
from .source_store import CouchDBSourceStore, SourceStoreConflict
from ..session_memory.native_memory_sync_approval import (
    ApprovalError,
    validate_memory_enqueue_approval,
)
from ..session_memory.transcript_chunking import build_transcript_chunks
from ..session_memory.transcript_model import canonicalize_provider
from ..session_memory.transcript_parsers import parse_transcript_source


REPAIR_OPERATION = "couchdb_historical_temporal_repair"
REPAIR_SCHEMA_VERSION = "couchdb_historical_temporal_repair.v1"
# Keeps legacy callers bounded without making them add a compatibility-only
# argument.  A five-digit ceiling keeps each directory sort reviewable; larger
# archives must opt in with an explicit bound.
DEFAULT_SOURCE_ENTRY_LIMIT = 10_000
# A single bounded source can contain many chunks.  Keep the exact legacy
# lookup bounded as well, instead of allowing source materialization to fan
# out into an unbounded number of CouchDB reads.
MAX_LEGACY_IDENTITY_COUNT = 256
_SHA256_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_SNAPSHOT_FIELDS = [
    "_id",
    "_rev",
    "session_id_hash",
    "provider",
    "project",
    "source_locator_hash",
    "content_hash",
    "observed_at_start",
    "observed_at_end",
]
_UNREPAIRABLE_GAP_COUNT_FIELDS = (
    "content_conflict_count",
    "session_identity_conflict_count",
    "source_locator_conflict_count",
    "target_locator_missing_count",
    "legacy_identity_match_required_count",
    "legacy_candidate_missing_count",
    "legacy_candidate_ambiguous_count",
    "legacy_target_ambiguous_count",
    "replacement_locator_invalid_count",
    "legacy_source_error_count",
    "legacy_source_error_blocked_count",
    "snapshot_integrity_error_count",
    "target_archive_conflict_count",
)
_GAP_COUNT_FIELDS = (
    *_UNREPAIRABLE_GAP_COUNT_FIELDS,
    "write_conflict_count",
    "write_error_count",
)


@dataclass(frozen=True)
class _Target:
    couchdb_url: str = field(repr=False)
    couchdb_db: str = field(repr=False)
    couchdb_user: str = field(repr=False)
    couchdb_password: str = field(repr=False)
    target_fingerprints: dict[str, str]


@dataclass(frozen=True)
class _PlanItem:
    document_id: str
    expected_rev: str
    expected_content_hash: str
    session_id_hash: str
    provider: str
    project: str
    expected_source_locator_hash: str
    replacement_source_locator_hash: str
    observed_at_start: str
    observed_at_end: str

    @property
    def digest(self) -> str:
        return sha256_hash(
            json.dumps(
                {
                    "document_ref_hash": sha256_hash(self.document_id),
                    "revision_hash": sha256_hash(self.expected_rev),
                    "content_hash": self.expected_content_hash,
                    "session_id_hash": self.session_id_hash,
                    "expected_source_locator_hash": self.expected_source_locator_hash,
                    "replacement_source_locator_hash": self.replacement_source_locator_hash,
                    "observed_at_start_hash": sha256_hash(self.observed_at_start),
                    "observed_at_end_hash": sha256_hash(self.observed_at_end),
                },
                sort_keys=True,
                separators=(",", ":"),
            )
        )


def _target_fingerprint(value: Mapping[str, object]) -> str:
    return sha256_hash(json.dumps(dict(value), sort_keys=True, separators=(",", ":")))


def _resolve_target(environ: Mapping[str, str]) -> _Target:
    from .couchdb_http_store import DEFAULT_COUCHDB_DB

    url = str(environ.get("COUCHDB_URL") or "").strip().rstrip("/")
    database = str(environ.get("COUCHDB_DB") or DEFAULT_COUCHDB_DB).strip()
    return _Target(
        couchdb_url=url,
        couchdb_db=database,
        couchdb_user=str(environ.get("COUCHDB_USER") or "").strip(),
        couchdb_password=str(environ.get("COUCHDB_PASSWORD") or ""),
        target_fingerprints={
            "couchdb_source": _target_fingerprint(
                {"kind": "couchdb_source", "base_url": url, "database": database}
            )
        },
        )


class _SourceTraversalDeadlineExceeded(RuntimeError):
    def __init__(self, source_entry_count: int) -> None:
        self.source_entry_count = source_entry_count


class _SourceEntryLimitExceeded(RuntimeError):
    def __init__(self, source_entry_count: int) -> None:
        self.source_entry_count = source_entry_count


def _auth_header(user: str, password: str) -> str:
    if not user:
        return ""
    from .couchdb_http_store import basic_auth_header

    return basic_auth_header(user=user, password=password)


def _optional_int(value: object | None) -> int | None:
    return int(value) if value is not None else None


def _effective_source_entry_limit(value: object | None) -> int:
    limit = DEFAULT_SOURCE_ENTRY_LIMIT if value is None else int(value)
    if limit <= 0:
        raise ValueError("source_entry_limit must be positive")
    return limit


def _validate_bounds(
    *,
    provider: str,
    project: str,
    source_file_limit: int,
    source_entry_limit: int | None = None,
    target_document_limit: int,
    patch_limit: int,
    batch_limit: int | None = None,
    max_runtime_seconds: float,
) -> None:
    if canonicalize_provider(provider) not in MIGRATION_PROVIDERS:
        raise ValueError("provider scope is invalid")
    if not str(project or "").strip():
        raise ValueError("project scope is required")
    if any(int(limit) <= 0 for limit in (source_file_limit, target_document_limit, patch_limit)):
        raise ValueError("all limits must be positive")
    _effective_source_entry_limit(source_entry_limit)
    if batch_limit is not None and (
        int(batch_limit) <= 0 or int(batch_limit) > int(patch_limit)
    ):
        raise ValueError("batch_limit must be positive and no greater than patch_limit")
    if not math.isfinite(float(max_runtime_seconds)) or float(max_runtime_seconds) <= 0:
        raise ValueError("max_runtime_seconds must be positive")


def _gap_kind(document: Mapping[str, object]) -> str:
    start = str(document.get("observed_at_start") or "")
    end = str(document.get("observed_at_end") or "")
    if not start and not end:
        return "absent"
    if normalize_observed_interval(start, end) is None:
        return "malformed"
    return "complete"


def _snapshot_gaps(
    store: CouchDBSourceStore,
    *,
    provider: str,
    project: str,
    target_document_limit: int,
) -> tuple[list[dict[str, object]], list[dict[str, object]], dict[str, int]]:
    documents = store.find_by_type(
        SourceDocType.CONVERSATION_CHUNK,
        fields=_SNAPSHOT_FIELDS,
        selector={"project": project, "provider": provider},
        limit=int(target_document_limit) + 1,
    )
    return _summarize_snapshot(documents, target_document_limit=target_document_limit)


def _legacy_candidate_identities(
    documents: Iterable[Mapping[str, object]],
    *,
    provider: str,
    project: str,
) -> set[tuple[str, str]]:
    """Return valid source identities eligible to constrain legacy targets."""
    return {
        (session_id_hash, content_hash)
        for document in documents
        if str(document.get("provider") or "") == provider
        and str(document.get("project") or "") == project
        and _SHA256_RE.fullmatch(
            session_id_hash := str(document.get("session_id_hash") or "")
        )
        is not None
        and _SHA256_RE.fullmatch(
            content_hash := str(document.get("content_hash") or "")
        )
        is not None
    }


def _snapshot_legacy_identity_gaps(
    store: CouchDBSourceStore,
    *,
    provider: str,
    project: str,
    candidate_identities: Iterable[tuple[str, str]],
    target_document_limit: int,
    monotonic: Callable[[], float] = time.monotonic,
    started: float | None = None,
    max_runtime_seconds: float | None = None,
) -> tuple[list[dict[str, object]], list[dict[str, object]], dict[str, int]]:
    """Read legacy gaps only for identities derived from bounded source evidence.

    Legacy records have no source locator, so a provider/project snapshot would
    be broader than the approved source evidence.  Query each distinct identity
    with equality selectors instead of an ``$or`` selector so the in-memory
    store and the HTTP backend follow the same narrow contract.
    """
    identities = sorted(set(candidate_identities))
    if not identities:
        raise ValueError("legacy_candidate_identity_missing")
    if len(identities) > MAX_LEGACY_IDENTITY_COUNT:
        raise ValueError("legacy_candidate_identity_limit_exceeded")
    deduplicated: dict[str, dict[str, object]] = {}
    malformed: list[dict[str, object]] = []
    for session_id_hash, content_hash in identities:
        if _deadline_exceeded(
            started=started,
            max_runtime_seconds=max_runtime_seconds,
            monotonic=monotonic,
        ):
            raise TimeoutError("snapshot_deadline_exceeded")
        documents = store.find_by_type(
            SourceDocType.CONVERSATION_CHUNK,
            fields=_SNAPSHOT_FIELDS,
            selector={
                "project": project,
                "provider": provider,
                "source_locator_hash": "",
                "session_id_hash": session_id_hash,
                "content_hash": content_hash,
            },
            limit=int(target_document_limit) + 1,
        )
        if _deadline_exceeded(
            started=started,
            max_runtime_seconds=max_runtime_seconds,
            monotonic=monotonic,
        ):
            raise TimeoutError("snapshot_deadline_exceeded")
        for document in documents:
            snapshot_document = dict(document)
            document_id = str(snapshot_document.get("_id") or "")
            if document_id:
                deduplicated[document_id] = snapshot_document
            else:
                malformed.append(snapshot_document)
    snapshot, gaps, counts = _summarize_snapshot(
        [*deduplicated.values(), *malformed],
        target_document_limit=target_document_limit,
    )
    if not snapshot:
        raise ValueError("legacy_target_not_found")
    if not gaps:
        raise ValueError("legacy_target_gap_not_found")
    return snapshot, gaps, counts


def _snapshot_legacy_intersection_gaps(
    store: CouchDBSourceStore,
    *,
    provider: str,
    project: str,
    target_document_limit: int,
    monotonic: Callable[[], float] = time.monotonic,
    started: float | None = None,
    max_runtime_seconds: float | None = None,
) -> tuple[list[dict[str, object]], list[dict[str, object]], dict[str, int]]:
    """Read one bounded legacy-only metadata snapshot for exact intersection.

    Unlike ``_snapshot_legacy_identity_gaps``, this deliberately does not make
    a query per source candidate.  The caller must first parse the one staged
    source completely, then intersect its exact identities with this bounded
    legacy-only snapshot in memory.
    """
    if _deadline_exceeded(
        started=started,
        max_runtime_seconds=max_runtime_seconds,
        monotonic=monotonic,
    ):
        raise TimeoutError("snapshot_deadline_exceeded")
    documents = store.find_by_type(
        SourceDocType.CONVERSATION_CHUNK,
        fields=_SNAPSHOT_FIELDS,
        selector={"project": project, "provider": provider, "source_locator_hash": ""},
        limit=int(target_document_limit) + 1,
    )
    if _deadline_exceeded(
        started=started,
        max_runtime_seconds=max_runtime_seconds,
        monotonic=monotonic,
    ):
        raise TimeoutError("snapshot_deadline_exceeded")
    # The selector is the authority.  Keep this defensive filter so a broken
    # store implementation can never let a normal-locator document enter the
    # intersection plan or its later postcheck.
    legacy_documents = [
        dict(document) for document in documents if document.get("source_locator_hash") == ""
    ]
    snapshot, gaps, counts = _summarize_snapshot(
        legacy_documents,
        target_document_limit=target_document_limit,
    )
    if not snapshot:
        raise ValueError("legacy_target_not_found")
    if not gaps:
        raise ValueError("legacy_target_gap_not_found")
    return snapshot, gaps, counts


def _select_legacy_identity_intersection(
    *,
    candidates: Iterable[Mapping[str, object]],
    legacy_snapshot: Iterable[Mapping[str, object]],
    legacy_gaps: Iterable[Mapping[str, object]],
    provider: str,
    project: str,
) -> tuple[dict[str, object], dict[str, object], int]:
    """Return the sole safe legacy target/source pair, or fail closed.

    Full source parsing keeps provider chunk identity stable.  This helper is
    intentionally stricter than the regular legacy matcher: a duplicate,
    malformed, or conflicting candidate cannot be silently reduced to one
    source record before it is used to patch a legacy target.
    """
    candidate_by_id: dict[str, dict[str, object]] = {}
    candidate_id_conflicts: set[str] = set()
    candidates_by_identity: dict[tuple[str, str], list[dict[str, object]]] = {}
    malformed_candidate_identities: set[tuple[str, str]] = set()
    malformed_candidate_count = 0

    for document in candidates:
        if (
            str(document.get("provider") or "") != provider
            or str(document.get("project") or "") != project
        ):
            continue
        candidate = dict(document)
        session_id_hash = str(candidate.get("session_id_hash") or "")
        content_hash = str(candidate.get("content_hash") or "")
        identity = (session_id_hash, content_hash)
        if (
            _SHA256_RE.fullmatch(session_id_hash) is None
            or _SHA256_RE.fullmatch(content_hash) is None
        ):
            malformed_candidate_count += 1
            continue
        document_id = str(candidate.get("_id") or "")
        bounds = _provider_native_interval(
            candidate.get("observed_at_start"), candidate.get("observed_at_end")
        )
        if (
            not document_id
            or _SHA256_RE.fullmatch(str(candidate.get("source_locator_hash") or "")) is None
            or bounds is None
        ):
            malformed_candidate_identities.add(identity)
            malformed_candidate_count += 1
            continue
        candidate["observed_at_start"], candidate["observed_at_end"] = bounds
        existing = candidate_by_id.get(document_id)
        if existing is not None:
            candidate_id_conflicts.add(document_id)
        else:
            candidate_by_id[document_id] = candidate
        candidates_by_identity.setdefault(identity, []).append(candidate)

    if malformed_candidate_count or candidate_id_conflicts:
        raise ValueError("legacy_intersection_candidate_malformed_or_conflicting")

    target_by_identity: dict[tuple[str, str], list[dict[str, object]]] = {}
    for document in legacy_snapshot:
        target = dict(document)
        if target.get("source_locator_hash") != "":
            continue
        session_id_hash = str(target.get("session_id_hash") or "")
        content_hash = str(target.get("content_hash") or "")
        if (
            str(target.get("provider") or "") != provider
            or str(target.get("project") or "") != project
            or not str(target.get("_id") or "")
            or not str(target.get("_rev") or "")
            or _SHA256_RE.fullmatch(session_id_hash) is None
            or _SHA256_RE.fullmatch(content_hash) is None
        ):
            raise ValueError("legacy_intersection_target_malformed")
        target_by_identity.setdefault((session_id_hash, content_hash), []).append(target)

    if any(len(targets) != 1 for targets in target_by_identity.values()):
        raise ValueError("legacy_intersection_target_duplicate")

    selected: list[tuple[dict[str, object], dict[str, object]]] = []
    for document in legacy_gaps:
        target = dict(document)
        if target.get("source_locator_hash") != "":
            continue
        session_id_hash = str(target.get("session_id_hash") or "")
        content_hash = str(target.get("content_hash") or "")
        if (
            _SHA256_RE.fullmatch(session_id_hash) is None
            or _SHA256_RE.fullmatch(content_hash) is None
        ):
            raise ValueError("legacy_intersection_target_malformed")
        identity = (session_id_hash, content_hash)
        if identity in malformed_candidate_identities:
            raise ValueError("legacy_intersection_candidate_malformed_or_conflicting")
        source_candidates = candidates_by_identity.get(identity, [])
        if len(source_candidates) > 1:
            raise ValueError("legacy_intersection_candidate_duplicate")
        if len(source_candidates) == 1:
            selected.append((target, source_candidates[0]))

    if len(selected) != 1:
        raise ValueError("legacy_intersection_match_count_invalid")
    target, candidate = selected[0]
    return target, candidate, len(selected)


def _summarize_snapshot(
    documents: Iterable[Mapping[str, object]],
    *,
    target_document_limit: int,
) -> tuple[list[dict[str, object]], list[dict[str, object]], dict[str, int]]:
    snapshot = [dict(document) for document in documents]
    if len(snapshot) > int(target_document_limit):
        raise ValueError("target_document_limit_exceeded")
    gaps = [document for document in snapshot if _gap_kind(document) != "complete"]
    return snapshot, gaps, {
        "snapshot_document_count": len(snapshot),
        "snapshot_gap_count": len(gaps),
        "snapshot_complete_count": len(snapshot) - len(gaps),
    }


def _source_project(provider: str, path: Path) -> str:
    cwd = extract_cwd(provider, path)
    capture_project = cwd
    if not capture_project:
        if provider == "antigravity":
            capture_project = "antigravity"
        elif provider == "gemini":
            capture_project = _gemini_project_from_path(path)
        elif provider == "grok":
            capture_project = _grok_project_from_path(path)
    provider_path = "" if provider == "grok" else str(path)
    return resolve_project(
        ProjectAuthorityInput(
            capture_metadata_project=capture_project,
            provider_source_path=provider_path,
            cwd=cwd,
        )
    ).project


def _iter_source_entries(
    root: Path,
    *,
    source_entry_limit: int | None = None,
    monotonic: Callable[[], float] = time.monotonic,
    started: float | None = None,
    max_runtime_seconds: float | None = None,
) -> Iterable[Path]:
    """Yield a deterministic DFS without following directory symlinks.

    A finite entry limit is enforced before yielding a directory's bounded,
    sorted entries.  This prevents a required target encountered first from
    turning an over-limit tree into an order-dependent successful repair.
    """
    root = Path(root)
    if not root.is_dir():
        return
    entry_limit = _effective_source_entry_limit(source_entry_limit)
    pending = [root]
    source_entry_count = 0
    while pending:
        directory = pending.pop()
        if _deadline_exceeded(
            started=started, max_runtime_seconds=max_runtime_seconds, monotonic=monotonic
        ):
            raise _SourceTraversalDeadlineExceeded(source_entry_count)
        try:
            with os.scandir(directory) as scanner:
                remaining_entries = entry_limit - source_entry_count
                maximum_entries = max(0, remaining_entries) + 1
                entries = []
                for entry in itertools.islice(scanner, maximum_entries):
                    inspected_entry_count = source_entry_count + len(entries) + 1
                    if _deadline_exceeded(
                        started=started,
                        max_runtime_seconds=max_runtime_seconds,
                        monotonic=monotonic,
                    ):
                        raise _SourceTraversalDeadlineExceeded(inspected_entry_count)
                    try:
                        is_directory = entry.is_dir(follow_symlinks=False)
                    except OSError:
                        is_directory = False
                    entries.append((Path(entry.path), is_directory))
        except OSError:
            continue
        if _deadline_exceeded(
            started=started, max_runtime_seconds=max_runtime_seconds, monotonic=monotonic
        ):
            raise _SourceTraversalDeadlineExceeded(source_entry_count + len(entries))
        if len(entries) > remaining_entries:
            raise _SourceEntryLimitExceeded(source_entry_count + len(entries))
        child_directories: list[Path] = []
        for path, is_directory in sorted(entries, key=lambda item: item[0].name):
            source_entry_count += 1
            yield path
            if is_directory:
                child_directories.append(path)
        pending.extend(reversed(child_directories))


def _is_provider_source_file(provider: str, root: Path, path: Path) -> bool:
    """Match ``migration_cli.enumerate_provider_files`` without broadening it."""
    if not path.is_file():
        return False
    try:
        relative = path.relative_to(root)
    except ValueError:
        return False
    if _has_symlink_component_below(root, path):
        return False
    if provider == "gemini":
        return (
            len(relative.parts) == 3
            and relative.parts[1] == "chats"
            and path.suffix in {".jsonl", ".json"}
        )
    if provider == "antigravity":
        return path.suffix == ".jsonl" and ".system_generated" in relative.parts[:-1]
    if provider == "grok":
        return path.name == "updates.jsonl"
    return path.suffix == ".jsonl"


def _iter_provider_files(
    provider: str,
    root: Path,
    *,
    source_entry_limit: int | None = None,
) -> Iterable[Path]:
    """Yield matching provider sources in filesystem traversal order."""
    root = Path(root)
    for path in _iter_source_entries(root, source_entry_limit=source_entry_limit):
        if _is_provider_source_file(provider, root, path):
            yield path


def collect_historical_candidates(
    *,
    provider: str,
    project: str,
    source_root: Path,
    source_file_limit: int,
    source_entry_limit: int | None = None,
    required_source_locator_hashes: Iterable[str] | None = None,
    target_source_locator_hashes: Iterable[str] | None = None,
    target_session_id_hashes: Iterable[str] | None = None,
    target_session_identities_complete: bool = False,
    monotonic: Callable[[], float] = time.monotonic,
    started: float | None = None,
    max_runtime_seconds: float | None = None,
) -> tuple[list[dict[str, object]], dict[str, int | bool | None], bool]:
    """Re-parse bounded historical sources without invoking migration/upsert."""
    source_entry_limit = _effective_source_entry_limit(source_entry_limit)
    if _deadline_exceeded(started=started, max_runtime_seconds=max_runtime_seconds, monotonic=monotonic):
        return [], _collection_counts(source_entry_limit=source_entry_limit), True
    required_hashes = (
        {str(value) for value in required_source_locator_hashes if _SHA256_RE.fullmatch(str(value))}
        if required_source_locator_hashes is not None
        else None
    )
    target_locator_hashes = (
        {
            str(value)
            for value in target_source_locator_hashes
            if _SHA256_RE.fullmatch(str(value))
        }
        if target_source_locator_hashes is not None
        else None
    )
    target_session_hashes = (
        {str(value) for value in target_session_id_hashes if _SHA256_RE.fullmatch(str(value))}
        if target_session_id_hashes is not None
        else None
    )
    if required_hashes == set():
        return [], _collection_counts(
            source_entry_limit=source_entry_limit,
            required_hashes=required_hashes,
            source_scan_complete=True,
            required_target_scan_satisfied=True,
        ), False

    files: list[Path] = []
    matched_hashes: set[str] = set()
    source_entry_count = 0
    scan_count = 0
    source_tree_scan_complete = True
    required_target_scan_satisfied = required_hashes is None
    source_root = Path(source_root)
    try:
        for path in _iter_source_entries(
            source_root,
            source_entry_limit=source_entry_limit,
            monotonic=monotonic,
            started=started,
            max_runtime_seconds=max_runtime_seconds,
        ):
            source_entry_count += 1
            if _deadline_exceeded(
                started=started, max_runtime_seconds=max_runtime_seconds, monotonic=monotonic
            ):
                return [], _collection_counts(
                    source_entry_limit=source_entry_limit,
                    source_entry_count=source_entry_count,
                    discovered_source_file_count=scan_count,
                    required_hashes=required_hashes,
                    matched_hashes=matched_hashes,
                    source_scan_complete=False,
                    source_tree_scan_complete=False,
                    source_scan_truncated=True,
                ), True
            if not _is_provider_source_file(provider, source_root, path):
                continue
            scan_count += 1
            if scan_count > int(source_file_limit):
                return [], _collection_counts(
                    source_entry_limit=source_entry_limit,
                    source_entry_count=source_entry_count,
                    discovered_source_file_count=scan_count,
                    required_hashes=required_hashes,
                    matched_hashes=matched_hashes,
                    source_file_limit_exceeded=True,
                    source_file_truncated=True,
                    source_tree_scan_complete=False,
                    source_scan_truncated=True,
                ), False
            if required_hashes is None:
                files.append(path)
                continue
            locator_hash = build_source_locator_hash(str(path))
            if locator_hash not in required_hashes:
                continue
            files.append(path)
            matched_hashes.add(locator_hash)
            if matched_hashes == required_hashes:
                required_target_scan_satisfied = True
    except _SourceTraversalDeadlineExceeded as exc:
        return [], _collection_counts(
            source_entry_limit=source_entry_limit,
            source_entry_count=exc.source_entry_count,
            discovered_source_file_count=scan_count,
            required_hashes=required_hashes,
            matched_hashes=matched_hashes,
            source_scan_complete=False,
            source_tree_scan_complete=False,
            source_scan_truncated=True,
        ), True
    except _SourceEntryLimitExceeded as exc:
        return [], _collection_counts(
            source_entry_limit=source_entry_limit,
            source_entry_count=exc.source_entry_count,
            discovered_source_file_count=scan_count,
            required_hashes=required_hashes,
            matched_hashes=matched_hashes,
            source_entry_limit_exceeded=True,
            source_tree_scan_complete=False,
            source_scan_truncated=True,
        ), False
    documents: list[dict[str, object]] = []
    parsed_source_count = 0
    parser_error_count = 0
    non_target_source_redaction_skip_count = 0
    excluded_temporal_count = 0
    timed_out = False
    with tempfile.TemporaryDirectory(prefix="neurons-historical-temporal-repair-") as temporary:
        runtime_dir = Path(temporary)
        for path in files:
            if _deadline_exceeded(started=started, max_runtime_seconds=max_runtime_seconds, monotonic=monotonic):
                timed_out = True
                break
            source_locator_hash = ""
            parsed: Any | None = None
            source_documents: list[dict[str, object]] = []
            source_excluded_temporal_count = 0
            try:
                source_locator_hash = build_source_locator_hash(str(path))
                resolved_project = _source_project(provider, path)
                if resolved_project != project:
                    continue
                parser_path = path
                # Native Gemini .json chats are not parser fixtures. Convert in a
                # private temporary directory, but keep the original locator hash
                # so reconstructed document IDs match the historical source.
                if provider == "gemini" and path.suffix == ".json":
                    parser_path = convert_gemini_json_to_fixture(path, runtime_dir)
                parsed = parse_transcript_source(
                    provider,
                    parser_path,
                    project=resolved_project,
                    source_locator_hash=source_locator_hash,
                )
                parsed_source_count += 1
                for chunk in build_transcript_chunks(parsed):
                    if _deadline_exceeded(started=started, max_runtime_seconds=max_runtime_seconds, monotonic=monotonic):
                        timed_out = True
                        break
                    document = build_conversation_chunk_document(
                        chunk=chunk,
                        source_locator_hash=source_locator_hash,
                    )
                    if _provider_native_interval(
                        document.get("observed_at_start"), document.get("observed_at_end")
                    ) is None:
                        source_excluded_temporal_count += 1
                        continue
                    source_documents.append(document)
                if timed_out:
                    break
                documents.extend(source_documents)
                excluded_temporal_count += source_excluded_temporal_count
            except SourceRedactionLeak:
                parsed_session_id_hash = str(
                    getattr(getattr(parsed, "session", None), "session_id_hash", "") or ""
                )
                is_proven_non_target = (
                    target_session_identities_complete
                    and target_locator_hashes is not None
                    and target_session_hashes is not None
                    and _SHA256_RE.fullmatch(parsed_session_id_hash) is not None
                    and source_locator_hash not in target_locator_hashes
                    and parsed_session_id_hash not in target_session_hashes
                )
                if is_proven_non_target:
                    non_target_source_redaction_skip_count += 1
                else:
                    parser_error_count += 1
            except Exception:
                parser_error_count += 1
    return documents, _collection_counts(
        source_entry_limit=source_entry_limit,
        source_entry_count=source_entry_count,
        discovered_source_file_count=scan_count,
        required_hashes=required_hashes,
        matched_hashes=matched_hashes,
        source_file_count=len(files),
        source_scan_complete=required_target_scan_satisfied,
        source_tree_scan_complete=source_tree_scan_complete,
        required_target_scan_satisfied=required_target_scan_satisfied,
        parsed_source_count=parsed_source_count,
        parser_error_count=parser_error_count,
        non_target_source_redaction_skip_count=non_target_source_redaction_skip_count,
        excluded_temporal_candidate_count=excluded_temporal_count,
    ), timed_out


def _collection_counts(
    *,
    source_entry_limit: int | None = None,
    source_entry_count: int = 0,
    discovered_source_file_count: int = 0,
    required_hashes: set[str] | None = None,
    matched_hashes: set[str] | None = None,
    **updates: int | bool | None,
) -> dict[str, int | bool | None]:
    required = required_hashes or set()
    matched = matched_hashes or set()
    report: dict[str, int | bool | None] = {
        "source_entry_limit": source_entry_limit,
        "source_entry_count": source_entry_count,
        "source_entry_limit_exceeded": False,
        "discovered_source_file_count": discovered_source_file_count,
        "source_file_count": 0,
        "source_file_limit_exceeded": False,
        "source_file_truncated": False,
        "source_scan_complete": False,
        "source_tree_scan_complete": False,
        "required_target_scan_satisfied": False,
        "source_scan_truncated": False,
        "parsed_source_count": 0,
        "parser_error_count": 0,
        "non_target_source_redaction_skip_count": 0,
        "excluded_temporal_candidate_count": 0,
        "required_source_locator_hash_count": len(required),
        "matched_source_locator_hash_count": len(matched),
        "unmatched_source_locator_hash_count": len(required - matched),
    }
    report.update(updates)
    return report


def _deadline_exceeded(
    *,
    started: float | None,
    max_runtime_seconds: float | None,
    monotonic: Callable[[], float],
) -> bool:
    return (
        started is not None
        and max_runtime_seconds is not None
        and monotonic() >= started + max_runtime_seconds
    )


def _provider_native_interval(start: object, end: object) -> tuple[str, str] | None:
    """Validate provider evidence without accepting inferred/naive values."""
    raw_start = str(start or "").strip()
    raw_end = str(end or "").strip()
    if not raw_start or not raw_end:
        return None
    try:
        from datetime import datetime, timezone

        parsed_start = datetime.fromisoformat(raw_start.replace("Z", "+00:00"))
        parsed_end = datetime.fromisoformat(raw_end.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed_start.tzinfo is None or parsed_end.tzinfo is None:
        return None
    normalized_start = parsed_start.astimezone(timezone.utc)
    normalized_end = parsed_end.astimezone(timezone.utc)
    if normalized_start > normalized_end:
        return None
    return (
        normalized_start.isoformat().replace("+00:00", "Z"),
        normalized_end.isoformat().replace("+00:00", "Z"),
    )


def _snapshot_digest_entry(document: Mapping[str, object]) -> dict[str, str]:
    return {
        "document_ref_hash": sha256_hash(str(document.get("_id") or "")),
        "revision_hash": sha256_hash(str(document.get("_rev") or "")),
        "content_hash": str(document.get("content_hash") or ""),
        "session_id_hash": str(document.get("session_id_hash") or ""),
        "source_locator_hash": str(document.get("source_locator_hash") or ""),
        "observed_at_start": str(document.get("observed_at_start") or ""),
        "observed_at_end": str(document.get("observed_at_end") or ""),
    }


def _snapshot_fingerprint(snapshot_documents: Iterable[Mapping[str, object]]) -> str:
    return sha256_hash(
        json.dumps(
            sorted(
                (_snapshot_digest_entry(document) for document in snapshot_documents),
                key=lambda entry: entry["document_ref_hash"],
            ),
            sort_keys=True,
            separators=(",", ":"),
        )
    )


def _selected_batch_fingerprint(items: Iterable[_PlanItem]) -> str:
    return sha256_hash(
        json.dumps(sorted(item.digest for item in items), separators=(",", ":"))
    )


def _report_count_sum(report: Mapping[str, object], fields: Iterable[str]) -> int:
    return sum(int(report[field]) for field in fields)


def _batch_status(status: str, *, report: Mapping[str, object]) -> str:
    if report["unrepairable_gap_count"]:
        return f"{status}_with_gaps"
    return status


def _candidate_matches_existing(
    existing: Mapping[str, object],
    candidate: Mapping[str, object],
) -> bool:
    return (
        str(existing.get("content_hash") or "") == str(candidate.get("content_hash") or "")
        and str(existing.get("session_id_hash") or "") == str(candidate.get("session_id_hash") or "")
        and str(existing.get("source_locator_hash") or "")
        == str(candidate.get("source_locator_hash") or "")
        and str(existing.get("observed_at_start") or "")
        == str(candidate.get("observed_at_start") or "")
        and str(existing.get("observed_at_end") or "")
        == str(candidate.get("observed_at_end") or "")
    )


def _plan_digest(
    items: Iterable[_PlanItem],
    *,
    provider: str,
    project: str,
    snapshot_documents: Iterable[Mapping[str, object]],
    target_fingerprints: Mapping[str, str],
    source_file_limit: int,
    source_entry_limit: int | None,
    target_document_limit: int,
    patch_limit: int,
    batch_limit: int | None,
    max_runtime_seconds: float,
    non_target_source_redaction_skip_count: int,
    match_strategy: str,
    legacy_identity_targeted_intersection: bool,
    legacy_intersection_snapshot_fingerprint: str,
    legacy_intersection_count: int,
    legacy_source_error_count: int,
) -> str:
    selected_items = list(items)
    snapshot = list(snapshot_documents)
    snapshot_fingerprint = _snapshot_fingerprint(snapshot)
    selected_batch_fingerprint = _selected_batch_fingerprint(selected_items)
    return sha256_hash(
        json.dumps(
            {
                "scope": {"provider": provider, "project": project},
                "bounds": {
                    "source_file_limit": int(source_file_limit),
                    "source_entry_limit": _optional_int(source_entry_limit),
                    "target_document_limit": int(target_document_limit),
                    "patch_limit": int(patch_limit),
                    "batch_limit": _optional_int(batch_limit),
                    "max_runtime_seconds": float(max_runtime_seconds),
                },
                "selected_batch_fingerprint": selected_batch_fingerprint,
                "match_strategy": match_strategy,
                "legacy_identity_targeted_intersection": bool(
                    legacy_identity_targeted_intersection
                ),
                "legacy_intersection_snapshot_fingerprint": (
                    legacy_intersection_snapshot_fingerprint
                ),
                "legacy_intersection_count": int(legacy_intersection_count),
                "legacy_source_error_count": int(legacy_source_error_count),
                "non_target_source_redaction_skip_count": int(
                    non_target_source_redaction_skip_count
                ),
                "items": sorted(item.digest for item in selected_items),
                "snapshot_document_count": len(snapshot),
                "snapshot_fingerprint": snapshot_fingerprint,
                "target_fingerprints": dict(sorted(target_fingerprints.items())),
            },
            sort_keys=True,
            separators=(",", ":"),
        )
    )


def _revision_generation(value: object) -> int | None:
    generation, separator, digest = str(value or "").partition("-")
    if separator != "-" or not digest or not generation.isdigit():
        return None
    parsed = int(generation)
    return parsed if parsed > 0 else None


def _uncertain_temporal_patch_is_applied(
    current: Mapping[str, object],
    *,
    item: _PlanItem,
) -> bool:
    expected_generation = _revision_generation(item.expected_rev)
    current_generation = _revision_generation(current.get("_rev"))
    return (
        str(current.get("_id") or "") == item.document_id
        and str(current.get("content_hash") or "") == item.expected_content_hash
        and str(current.get("session_id_hash") or "") == item.session_id_hash
        and str(current.get("provider") or "") == item.provider
        and str(current.get("project") or "") == item.project
        and str(current.get("source_locator_hash") or "")
        == item.replacement_source_locator_hash
        and expected_generation is not None
        and current_generation is not None
        and current_generation > expected_generation
        and normalize_observed_interval(
            current.get("observed_at_start"), current.get("observed_at_end")
        )
        == (item.observed_at_start, item.observed_at_end)
    )


def repair_historical_temporal_gaps(
    *,
    source_store: CouchDBSourceStore,
    provider: str,
    project: str,
    historical_documents: Iterable[Mapping[str, object]],
    source_file_limit: int,
    source_entry_limit: int | None = None,
    target_document_limit: int,
    patch_limit: int,
    max_runtime_seconds: float,
    batch_limit: int | None = None,
    execute: bool = False,
    expected_plan_digest: str = "",
    target_fingerprints: Mapping[str, str] | None = None,
    monotonic: Callable[[], float] = time.monotonic,
    started: float | None = None,
    snapshot_documents: Iterable[Mapping[str, object]] | None = None,
    postcheck_document_ids: Iterable[str] | None = None,
    non_target_source_redaction_skip_count: int = 0,
    legacy_identity_match: bool = False,
    legacy_identity_targeted_snapshot: bool = False,
    legacy_identity_targeted_intersection: bool = False,
    legacy_source_error_count: int = 0,
) -> dict[str, Any]:
    """Snapshot, plan, and conditionally patch historical temporal gaps.

    ``historical_documents`` must be built by the provider parser.  No migration
    upsert seam is accepted here; only ``patch_observed_time_if_content_hash`` is
    used for source writes.
    """
    provider = canonicalize_provider(provider)
    project = str(project or "").strip()
    source_entry_limit = _effective_source_entry_limit(source_entry_limit)
    non_target_source_redaction_skip_count = int(non_target_source_redaction_skip_count)
    if non_target_source_redaction_skip_count < 0:
        raise ValueError("non_target_source_redaction_skip_count must be non-negative")
    legacy_identity_match = bool(legacy_identity_match)
    legacy_identity_targeted_snapshot = bool(legacy_identity_targeted_snapshot)
    legacy_identity_targeted_intersection = bool(legacy_identity_targeted_intersection)
    legacy_source_error_count = int(legacy_source_error_count)
    if legacy_source_error_count < 0:
        raise ValueError("legacy_source_error_count must be non-negative")
    if legacy_source_error_count and not legacy_identity_match:
        raise ValueError("legacy_source_errors_require_legacy_identity_match")
    if legacy_identity_targeted_snapshot and not legacy_identity_match:
        raise ValueError("legacy_targeted_snapshot_requires_legacy_identity_match")
    if legacy_identity_targeted_intersection and not legacy_identity_match:
        raise ValueError("legacy_targeted_intersection_requires_legacy_identity_match")
    if legacy_identity_targeted_snapshot and legacy_identity_targeted_intersection:
        raise ValueError("legacy_targeted_modes_mutually_exclusive")
    match_strategy = "exact_source_locator"
    if legacy_identity_match:
        match_strategy = "legacy_identity_match"
    if legacy_identity_targeted_snapshot:
        match_strategy = "legacy_identity_targeted_snapshot"
    if legacy_identity_targeted_intersection:
        match_strategy = "legacy_identity_targeted_intersection"
    _validate_bounds(
        provider=provider,
        project=project,
        source_file_limit=source_file_limit,
        source_entry_limit=source_entry_limit,
        target_document_limit=target_document_limit,
        patch_limit=patch_limit,
        batch_limit=batch_limit,
        max_runtime_seconds=max_runtime_seconds,
    )
    if legacy_identity_targeted_snapshot and (
        int(source_file_limit) != 1
        or int(source_entry_limit) != 1
        or int(target_document_limit) != 1
    ):
        raise ValueError("legacy_targeted_snapshot_bounds_invalid")
    if legacy_identity_targeted_intersection and (
        int(source_file_limit) != 1
        or int(source_entry_limit) != 1
        or not 1 <= int(target_document_limit) <= MAX_LEGACY_IDENTITY_COUNT
        or int(patch_limit) != 1
        or int(batch_limit or 0) != 1
    ):
        raise ValueError("legacy_targeted_intersection_bounds_invalid")
    if legacy_identity_targeted_intersection and snapshot_documents is not None:
        raise ValueError("legacy_targeted_intersection_snapshot_documents_forbidden")
    if postcheck_document_ids is not None:
        postcheck_document_ids = tuple(
            str(document_id) for document_id in postcheck_document_ids if document_id
        )
    if legacy_identity_targeted_snapshot and execute and not postcheck_document_ids:
        raise ValueError("legacy_targeted_snapshot_postcheck_document_ids_required")
    started = monotonic() if started is None else started
    target = dict(sorted((target_fingerprints or {}).items()))
    legacy_intersection_snapshot_fingerprint = ""
    legacy_intersection_count = 0
    report: dict[str, Any] = {
        "schema_version": REPAIR_SCHEMA_VERSION,
        "status": "dry_run" if not execute else "completed",
        "dry_run": not execute,
        "provider": provider,
        "project_scope_hash": sha256_hash(project),
        "source_file_limit": int(source_file_limit),
        "source_entry_limit": _optional_int(source_entry_limit),
        "target_document_limit": int(target_document_limit),
        "patch_limit": int(patch_limit),
        "batch_limit": _optional_int(batch_limit),
        "batch_mode": batch_limit is not None,
        "batch_ready": False,
        "batch_pending": False,
        "batch_execution_succeeded": False,
        "max_runtime_seconds": float(max_runtime_seconds),
        "match_strategy": match_strategy,
        "legacy_identity_match_enabled": legacy_identity_match,
        "legacy_identity_targeted_intersection_enabled": legacy_identity_targeted_intersection,
        "legacy_intersection_count": legacy_intersection_count,
        "legacy_intersection_snapshot_fingerprint": legacy_intersection_snapshot_fingerprint,
        "legacy_source_error_count": legacy_source_error_count,
        "non_target_source_redaction_skip_count": non_target_source_redaction_skip_count,
        "snapshot_document_count": 0,
        "snapshot_gap_count": 0,
        "snapshot_complete_count": 0,
        "historical_candidate_count": 0,
        "eligible_update_count": 0,
        "total_eligible_update_count": 0,
        "selected_batch_count": 0,
        "remaining_eligible_update_count": 0,
        "unrepairable_gap_count": 0,
        "remaining_unresolved_gap_count": 0,
        "candidate_duplicate_count": 0,
        "archive_conflict_count": 0,
        "target_archive_conflict_count": 0,
        "planned_update_count": 0,
        "content_conflict_count": 0,
        "session_identity_conflict_count": 0,
        "source_locator_conflict_count": 0,
        "target_locator_missing_count": 0,
        "legacy_target_count": 0,
        "legacy_identity_match_required_count": 0,
        "legacy_source_error_blocked_count": 0,
        "legacy_candidate_missing_count": 0,
        "legacy_candidate_ambiguous_count": 0,
        "legacy_target_ambiguous_count": 0,
        "replacement_locator_invalid_count": 0,
        "snapshot_integrity_error_count": 0,
        "write_conflict_count": 0,
        "write_error_count": 0,
        "updated_count": 0,
        "coverage_recomputed_session_count": 0,
        "projection_pending_session_count": 0,
        "partial_session_count": 0,
        "partial_session_gap_count": 0,
        "postcheck_snapshot_document_count": 0,
        "postcheck_gap_count": 0,
        "remaining_temporal_gap_count": 0,
        "plan_digest": "",
        "snapshot_fingerprint": "",
        "selected_batch_fingerprint": "",
        "expected_plan_digest_match": None,
        "timed_out": False,
        "mutation_performed": False,
        "raw_ids_printed": False,
        "raw_bodies_printed": False,
        "target_fingerprints": target,
    }
    if _deadline_exceeded(
        started=started, max_runtime_seconds=max_runtime_seconds, monotonic=monotonic
    ):
        report.update(
            {"status": "aborted_timeout", "timed_out": True, "error_count": 1, "gap_count": 1}
        )
        return report
    try:
        if legacy_identity_targeted_intersection:
            full_candidates = list(historical_documents)
            legacy_snapshot, legacy_gaps, _legacy_snapshot_counts = (
                _snapshot_legacy_intersection_gaps(
                    source_store,
                    provider=provider,
                    project=project,
                    target_document_limit=target_document_limit,
                    monotonic=monotonic,
                    started=started,
                    max_runtime_seconds=max_runtime_seconds,
                )
            )
            selected_target, selected_candidate, legacy_intersection_count = (
                _select_legacy_identity_intersection(
                    candidates=full_candidates,
                    legacy_snapshot=legacy_snapshot,
                    legacy_gaps=legacy_gaps,
                    provider=provider,
                    project=project,
                )
            )
            legacy_intersection_snapshot_fingerprint = _snapshot_fingerprint(legacy_snapshot)
            snapshot_documents, gaps, snapshot_counts = _summarize_snapshot(
                [selected_target],
                target_document_limit=target_document_limit,
            )
            historical_documents = [selected_candidate]
            postcheck_document_ids = (str(selected_target.get("_id") or ""),)
        elif snapshot_documents is None:
            snapshot_documents, gaps, snapshot_counts = _snapshot_gaps(
                source_store,
                provider=provider,
                project=project,
                target_document_limit=target_document_limit,
            )
        else:
            snapshot_documents, gaps, snapshot_counts = _summarize_snapshot(
                snapshot_documents,
                target_document_limit=target_document_limit,
            )
    except TimeoutError:
        report.update(
            {
                "status": "aborted_timeout",
                "timed_out": True,
                "error_count": 1,
                "gap_count": 1,
            }
        )
        return report
    except ValueError as exc:
        report.update({"status": "blocked", "error": str(exc), "error_count": 1, "gap_count": 1})
        return report
    except Exception:
        report.update(
            {
                "status": "blocked",
                "error": "snapshot_read_failed",
                "error_count": 1,
                "gap_count": 1,
            }
        )
        return report
    report["legacy_intersection_count"] = legacy_intersection_count
    report["legacy_intersection_snapshot_fingerprint"] = (
        legacy_intersection_snapshot_fingerprint
    )
    report.update(snapshot_counts)
    if _deadline_exceeded(
        started=started, max_runtime_seconds=max_runtime_seconds, monotonic=monotonic
    ):
        report.update(
            {
                "status": "aborted_timeout",
                "timed_out": True,
                "error_count": 1,
                "gap_count": max(1, len(gaps)),
            }
        )
        return report
    target_gap_ids = {str(document.get("_id") or "") for document in gaps}
    by_id: dict[str, dict[str, object]] = {}
    archive_conflicts: set[str] = set()
    candidate_rows: list[dict[str, object]] = []
    for document in historical_documents:
        if str(document.get("provider") or "") != provider or str(document.get("project") or "") != project:
            continue
        bounds = _provider_native_interval(
            document.get("observed_at_start"), document.get("observed_at_end")
        )
        if bounds is None:
            continue
        document_id = str(document.get("_id") or "")
        if not document_id or document_id in archive_conflicts:
            continue
        candidate = dict(document)
        candidate["observed_at_start"], candidate["observed_at_end"] = bounds
        candidate_rows.append(candidate)
        existing = by_id.get(document_id)
        if existing is None:
            by_id[document_id] = candidate
        elif _candidate_matches_existing(existing, candidate):
            report["candidate_duplicate_count"] += 1
        else:
            by_id.pop(document_id, None)
            archive_conflicts.add(document_id)
            report["archive_conflict_count"] += 1
    report["historical_candidate_count"] = len(by_id)
    report["target_archive_conflict_count"] = len(archive_conflicts & target_gap_ids)
    legacy_target_occurrence_count: dict[tuple[str, str, str, str], int] = {}
    for snapshot in gaps:
        if snapshot.get("source_locator_hash") != "":
            continue
        if (
            str(snapshot.get("provider") or "") != provider
            or str(snapshot.get("project") or "") != project
        ):
            continue
        document_id = str(snapshot.get("_id") or "")
        expected_rev = str(snapshot.get("_rev") or "")
        content_hash = str(snapshot.get("content_hash") or "")
        session_id_hash = str(snapshot.get("session_id_hash") or "")
        if (
            not document_id
            or not expected_rev
            or _SHA256_RE.fullmatch(content_hash) is None
            or _SHA256_RE.fullmatch(session_id_hash) is None
        ):
            continue
        identity = (provider, project, session_id_hash, content_hash)
        legacy_target_occurrence_count[identity] = (
            legacy_target_occurrence_count.get(identity, 0) + 1
        )
    legacy_candidates_by_identity: dict[tuple[str, str, str, str], list[dict[str, object]]] = {}
    for candidate in candidate_rows:
        if str(candidate.get("_id") or "") in archive_conflicts:
            continue
        content_hash = str(candidate.get("content_hash") or "")
        session_id_hash = str(candidate.get("session_id_hash") or "")
        if (
            _SHA256_RE.fullmatch(content_hash) is None
            or _SHA256_RE.fullmatch(session_id_hash) is None
        ):
            continue
        identity = (provider, project, session_id_hash, content_hash)
        # This deliberately counts materialized candidate records, rather than
        # deduplicating an equal locator/interval.  A legacy target is safe to
        # patch only when the bounded evidence set proves exactly one record.
        legacy_candidates_by_identity.setdefault(identity, []).append(candidate)
    planned: list[_PlanItem] = []
    for snapshot in gaps:
        if _deadline_exceeded(
            started=started, max_runtime_seconds=max_runtime_seconds, monotonic=monotonic
        ):
            report["timed_out"] = True
            break
        document_id = str(snapshot.get("_id") or "")
        candidate = by_id.get(document_id)
        expected_rev = str(snapshot.get("_rev") or "")
        expected_hash = str(snapshot.get("content_hash") or "")
        expected_session_id_hash = str(snapshot.get("session_id_hash") or "")
        snapshot_locator = snapshot.get("source_locator_hash")
        expected_source_locator_hash = str(snapshot_locator or "")
        is_legacy_locator_target = snapshot_locator == ""
        if (
            str(snapshot.get("provider") or "") != provider
            or str(snapshot.get("project") or "") != project
        ):
            report["snapshot_integrity_error_count"] += 1
            continue
        if (
            not document_id
            or not expected_rev
            or not _SHA256_RE.fullmatch(expected_hash)
            or not _SHA256_RE.fullmatch(expected_session_id_hash)
        ):
            report["snapshot_integrity_error_count"] += 1
            continue
        if not is_legacy_locator_target and not expected_source_locator_hash:
            report["target_locator_missing_count"] += 1
            continue
        if (
            not is_legacy_locator_target
            and _SHA256_RE.fullmatch(expected_source_locator_hash) is None
        ):
            report["snapshot_integrity_error_count"] += 1
            continue
        if is_legacy_locator_target:
            report["legacy_target_count"] += 1
            if not legacy_identity_match:
                report["legacy_identity_match_required_count"] += 1
                continue
            if legacy_source_error_count:
                report["legacy_source_error_blocked_count"] += 1
                continue
        if document_id in archive_conflicts:
            continue
        if is_legacy_locator_target:
            identity = (provider, project, expected_session_id_hash, expected_hash)
            target_occurrence_count = legacy_target_occurrence_count.get(identity, 0)
            if target_occurrence_count != 1:
                report["legacy_target_ambiguous_count"] += 1
                continue
            legacy_candidates = legacy_candidates_by_identity.get(identity, [])
            occurrence_count = len(legacy_candidates)
            if occurrence_count == 0:
                report["legacy_candidate_missing_count"] += 1
                continue
            if occurrence_count != 1:
                report["legacy_candidate_ambiguous_count"] += 1
                continue
            candidate = legacy_candidates[0]
        if candidate is None or str(candidate.get("content_hash") or "") != expected_hash:
            report["content_conflict_count"] += 1
            continue
        if str(candidate.get("session_id_hash") or "") != expected_session_id_hash:
            report["session_identity_conflict_count"] += 1
            continue
        replacement_source_locator_hash = str(candidate.get("source_locator_hash") or "")
        if _SHA256_RE.fullmatch(replacement_source_locator_hash) is None:
            if is_legacy_locator_target:
                report["replacement_locator_invalid_count"] += 1
            else:
                report["source_locator_conflict_count"] += 1
            continue
        if (
            not is_legacy_locator_target
            and replacement_source_locator_hash != expected_source_locator_hash
        ):
            report["source_locator_conflict_count"] += 1
            continue
        bounds = _provider_native_interval(candidate.get("observed_at_start"), candidate.get("observed_at_end"))
        if bounds is None:
            report["snapshot_integrity_error_count"] += 1
            continue
        planned.append(
            _PlanItem(
                document_id=document_id,
                expected_rev=expected_rev,
                expected_content_hash=expected_hash,
                session_id_hash=expected_session_id_hash,
                provider=provider,
                project=project,
                expected_source_locator_hash=expected_source_locator_hash,
                replacement_source_locator_hash=replacement_source_locator_hash,
                observed_at_start=bounds[0],
                observed_at_end=bounds[1],
            )
        )
    if report["timed_out"]:
        report.update(
            {
                "status": "aborted_timeout",
                "error_count": 1,
                "gap_count": max(1, len(gaps) - len(planned)),
            }
        )
        return report
    eligible = sorted(planned, key=lambda item: item.document_id)
    selected = eligible if batch_limit is None else eligible[: int(batch_limit)]
    report["eligible_update_count"] = len(eligible)
    # Compatibility alias retained for existing report consumers.
    report["total_eligible_update_count"] = report["eligible_update_count"]
    report["selected_batch_count"] = len(selected)
    report["remaining_eligible_update_count"] = len(eligible) - len(selected)
    report["batch_pending"] = batch_limit is not None and bool(report["remaining_eligible_update_count"])
    report["planned_update_count"] = len(selected)
    report["snapshot_fingerprint"] = _snapshot_fingerprint(snapshot_documents)
    report["selected_batch_fingerprint"] = _selected_batch_fingerprint(selected)
    report["plan_digest"] = _plan_digest(
        selected,
        provider=provider,
        project=project,
        snapshot_documents=snapshot_documents,
        target_fingerprints=target,
        source_file_limit=source_file_limit,
        source_entry_limit=source_entry_limit,
        target_document_limit=target_document_limit,
        patch_limit=patch_limit,
        batch_limit=batch_limit,
        max_runtime_seconds=max_runtime_seconds,
        non_target_source_redaction_skip_count=non_target_source_redaction_skip_count,
        match_strategy=match_strategy,
        legacy_identity_targeted_intersection=legacy_identity_targeted_intersection,
        legacy_intersection_snapshot_fingerprint=legacy_intersection_snapshot_fingerprint,
        legacy_intersection_count=legacy_intersection_count,
        legacy_source_error_count=legacy_source_error_count,
    )
    if execute and expected_plan_digest != report["plan_digest"]:
        report.update({"status": "blocked_plan_drift", "expected_plan_digest_match": False, "error_count": 1, "gap_count": 1})
        return report
    if batch_limit is None and len(eligible) > patch_limit:
        report.update(
            {
                "status": "blocked_patch_limit" if execute else "dry_run_patch_limit_exceeded",
                "error": "patch_limit_exceeded",
                "error_count": 1,
                "gap_count": 1,
            }
        )
        return report
    report["unrepairable_gap_count"] = _report_count_sum(report, _UNREPAIRABLE_GAP_COUNT_FIELDS)
    if batch_limit is not None and selected:
        report["batch_ready"] = True
    if execute:
        report["expected_plan_digest_match"] = True
        failed_sessions: set[str] = set()
        mutated_sessions: set[str] = set()
        for item in selected:
            if _deadline_exceeded(
                started=started, max_runtime_seconds=max_runtime_seconds, monotonic=monotonic
            ):
                report["timed_out"] = True
                failed_sessions.add(item.session_id_hash)
                break
            try:
                try:
                    revision = source_store.patch_observed_time_if_content_hash(
                        doc_id=item.document_id,
                        expected_content_hash=item.expected_content_hash,
                        expected_rev=item.expected_rev,
                        observed_at_start=item.observed_at_start,
                        observed_at_end=item.observed_at_end,
                        expected_source_locator_hash=item.expected_source_locator_hash,
                        replacement_source_locator_hash=item.replacement_source_locator_hash,
                    )
                except SourceStoreConflict:
                    raise
                except Exception:
                    current = source_store.get(item.document_id) or {}
                    if not _uncertain_temporal_patch_is_applied(current, item=item):
                        raise
                    patch_mutated = True
                else:
                    patch_mutated = revision.outcome != "duplicate"
                    current = source_store.get(item.document_id) or {}
                if patch_mutated:
                    report["updated_count"] += 1
                    report["mutation_performed"] = True
                    mutated_sessions.add(item.session_id_hash)
                if (
                    str(current.get("content_hash") or "") != item.expected_content_hash
                    or str(current.get("session_id_hash") or "") != item.session_id_hash
                    or str(current.get("source_locator_hash") or "")
                    != item.replacement_source_locator_hash
                    or normalize_observed_interval(
                        current.get("observed_at_start"), current.get("observed_at_end")
                    ) != (item.observed_at_start, item.observed_at_end)
                ):
                    raise SourceStoreConflict("historical temporal repair postcheck failed")
            except SourceStoreConflict:
                report["write_conflict_count"] += 1
                failed_sessions.add(item.session_id_hash)
            except Exception:
                report["write_error_count"] += 1
                failed_sessions.add(item.session_id_hash)
        partial_sessions = mutated_sessions & failed_sessions
        report["partial_session_count"] = len(partial_sessions)
        report["partial_session_gap_count"] = len(partial_sessions)
        # A session changed by an earlier CAS must have its derived state
        # refreshed even when another item in that session later conflicts.
        for session_id_hash in sorted(mutated_sessions):
            try:
                coverage = update_coverage_with_tool_evidence(
                    session_id_hash=session_id_hash, store=source_store
                )
                if coverage is None or not str(coverage.get("source_hash") or ""):
                    raise ValueError("coverage source hash is unavailable")
                mark_projection_pending_if_source_changed(
                    session_id_hash=session_id_hash,
                    provider=provider,
                    project=project,
                    source_hash=str(coverage["source_hash"]),
                    store=source_store,
                    source_changed=True,
                )
                report["coverage_recomputed_session_count"] += 1
                report["projection_pending_session_count"] += 1
            except Exception:
                report["write_error_count"] += 1
        if report["timed_out"]:
            report["status"] = "aborted_timeout"
        elif _deadline_exceeded(
            started=started, max_runtime_seconds=max_runtime_seconds, monotonic=monotonic
        ):
            report["timed_out"] = True
            report["status"] = "aborted_timeout"
        else:
            try:
                if postcheck_document_ids is None:
                    _, remaining, postcheck_counts = _snapshot_gaps(
                        source_store,
                        provider=provider,
                        project=project,
                        target_document_limit=target_document_limit,
                    )
                else:
                    document_ids = sorted(
                        {str(document_id) for document_id in postcheck_document_ids if document_id}
                    )
                    if not document_ids:
                        raise ValueError("targeted_postcheck_document_ids_missing")
                    postcheck_documents = []
                    for document_id in document_ids:
                        document = source_store.get(document_id)
                        if document is None:
                            raise ValueError("targeted_postcheck_document_missing")
                        postcheck_documents.append(document)
                    _, remaining, postcheck_counts = _summarize_snapshot(
                        postcheck_documents,
                        target_document_limit=target_document_limit,
                    )
                report["postcheck_snapshot_document_count"] = postcheck_counts["snapshot_document_count"]
                report["postcheck_gap_count"] = postcheck_counts["snapshot_gap_count"]
                report["remaining_temporal_gap_count"] = len(remaining)
            except Exception:
                report["write_error_count"] += 1
    if batch_limit is not None:
        report["remaining_unresolved_gap_count"] = max(
            0,
            int(report["remaining_temporal_gap_count"])
            - int(report["remaining_eligible_update_count"]),
        )
    remaining_gap_count = (
        report["remaining_unresolved_gap_count"]
        if batch_limit is not None
        else report["remaining_temporal_gap_count"]
    )
    report["gap_count"] = _report_count_sum(report, _GAP_COUNT_FIELDS) + int(remaining_gap_count)
    report["error_count"] = report["gap_count"]
    if report["timed_out"]:
        report["batch_ready"] = False
    if batch_limit is not None and selected and not report["timed_out"]:
        execution_error_count = (
            int(report["write_conflict_count"])
            + int(report["write_error_count"])
            + max(
                0,
                int(report["remaining_unresolved_gap_count"])
                - int(report["unrepairable_gap_count"]),
            )
        )
        if execute and execution_error_count == 0:
            report["batch_execution_succeeded"] = True
            status = "completed_batch_pending" if report["batch_pending"] else "completed_batch_complete"
            report["status"] = _batch_status(status, report=report)
        elif not execute:
            report["status"] = _batch_status("dry_run_batch_ready", report=report)
        elif execution_error_count:
            report["batch_ready"] = False
    if report["error_count"] and not report["timed_out"] and not report["batch_execution_succeeded"] and not report["batch_ready"]:
        report["status"] = "dry_run_with_gaps" if not execute else "completed_with_errors"
    return report


def _error_report(error: str, *, dry_run: bool) -> dict[str, Any]:
    return {
        "schema_version": REPAIR_SCHEMA_VERSION,
        "status": "blocked",
        "error": error,
        "dry_run": dry_run,
        "mutation_performed": False,
        "raw_ids_printed": False,
        "raw_bodies_printed": False,
    }


def _batch_execute_succeeded_without_reported_errors(report: Mapping[str, object]) -> bool:
    successful_batch_or_noop = bool(report.get("batch_execution_succeeded")) or (
        report.get("status") == "completed"
        and not report.get("selected_batch_count")
        and not report.get("mutation_performed")
    )
    return bool(
        successful_batch_or_noop
        and not report.get("timed_out")
        and not report.get("write_conflict_count")
        and not report.get("write_error_count")
        and not report.get("error_count")
    )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="neuron-knowledge couchdb-historical-temporal-repair")
    parser.add_argument("--provider", required=True, choices=list(MIGRATION_PROVIDERS))
    parser.add_argument("--project", required=True)
    parser.add_argument("--source-root", required=True)
    parser.add_argument("--source-file-limit", required=True, type=int)
    parser.add_argument("--source-entry-limit", type=int)
    parser.add_argument("--target-document-limit", required=True, type=int)
    parser.add_argument("--patch-limit", required=True, type=int)
    parser.add_argument("--batch-limit", type=int)
    parser.add_argument("--max-runtime-seconds", required=True, type=float)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true")
    mode.add_argument("--execute", action="store_true")
    parser.add_argument("--legacy-identity-match", action="store_true")
    legacy_targeting = parser.add_mutually_exclusive_group()
    legacy_targeting.add_argument("--legacy-identity-targeted-snapshot", action="store_true")
    legacy_targeting.add_argument("--legacy-identity-targeted-intersection", action="store_true")
    parser.add_argument("--expected-plan-digest", default="")
    parser.add_argument("--approval", default="")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    effective_argv = list(sys.argv[1:] if argv is None else argv)
    execute = bool(args.execute)
    try:
        provider = canonicalize_provider(args.provider)
        if args.legacy_identity_targeted_snapshot and not args.legacy_identity_match:
            raise ValueError("legacy_targeted_snapshot_requires_legacy_identity_match")
        if args.legacy_identity_targeted_intersection and not args.legacy_identity_match:
            raise ValueError("legacy_targeted_intersection_requires_legacy_identity_match")
        # The approved one-file staging and Jenkins runner are Codex-only.  Do
        # not pretend the same one-entry bound can safely traverse providers
        # whose native source formats require nested directories.
        if args.legacy_identity_targeted_snapshot and provider != "codex":
            raise ValueError("legacy_targeted_snapshot_provider_unsupported")
        if args.legacy_identity_targeted_intersection and provider != "codex":
            raise ValueError("legacy_targeted_intersection_provider_unsupported")
        if args.legacy_identity_targeted_snapshot and (
            int(args.source_file_limit) != 1
            or _effective_source_entry_limit(args.source_entry_limit) != 1
            or int(args.target_document_limit) != 1
        ):
            raise ValueError("legacy_targeted_snapshot_bounds_invalid")
        if args.legacy_identity_targeted_intersection and (
            int(args.source_file_limit) != 1
            or _effective_source_entry_limit(args.source_entry_limit) != 1
            or not 1 <= int(args.target_document_limit) <= MAX_LEGACY_IDENTITY_COUNT
            or int(args.patch_limit) != 1
            or int(args.batch_limit or 0) != 1
        ):
            raise ValueError("legacy_targeted_intersection_bounds_invalid")
        _validate_bounds(
            provider=args.provider,
            project=args.project,
            source_file_limit=args.source_file_limit,
            source_entry_limit=args.source_entry_limit,
            target_document_limit=args.target_document_limit,
            patch_limit=args.patch_limit,
            batch_limit=args.batch_limit,
            max_runtime_seconds=args.max_runtime_seconds,
        )
    except ValueError as exc:
        error = (
            "legacy_targeted_snapshot_provider_unsupported"
            if str(exc) == "legacy_targeted_snapshot_provider_unsupported"
            else "legacy_targeted_intersection_provider_unsupported"
            if str(exc) == "legacy_targeted_intersection_provider_unsupported"
            else "invalid_bounds"
        )
        print(json.dumps(_error_report(error, dry_run=not execute), sort_keys=True))
        return 2
    target = _resolve_target(os.environ)
    if not target.couchdb_url:
        print(json.dumps(_error_report("env_missing", dry_run=not execute), sort_keys=True))
        return 2
    if execute:
        if _SHA256_RE.fullmatch(str(args.expected_plan_digest or "")) is None:
            print(json.dumps(_error_report("expected_plan_digest_invalid", dry_run=False), sort_keys=True))
            return 2
        try:
            approval = validate_memory_enqueue_approval(
                args.approval or None, operation=REPAIR_OPERATION, command_argv=effective_argv
            )
            approved = (approval.get("target") or {}).get("target_fingerprints")
            if approved != target.target_fingerprints:
                raise ApprovalError("approval target fingerprint mismatch")
            if float(approval.get("timeout_seconds") or 0) < float(args.max_runtime_seconds):
                raise ApprovalError("approval timeout is below execution bound")
        except ApprovalError:
            print(json.dumps(_error_report("approval_rejected", dry_run=False), sort_keys=True))
            return 2
    started = time.monotonic()
    store = CouchDBHttpSourceStore(
        base_url=target.couchdb_url,
        db=target.couchdb_db,
        auth_header=_auth_header(target.couchdb_user, target.couchdb_password),
        request_timeout_seconds=min(30.0, max(0.001, float(args.max_runtime_seconds) - (time.monotonic() - started))),
        deadline_monotonic=started + float(args.max_runtime_seconds),
    )
    project = str(args.project)
    legacy_intersection_candidate_count = 0
    if args.legacy_identity_targeted_intersection:
        # Parse the complete, single staged source before its source identities
        # are compared with the one bounded legacy-only metadata snapshot.
        # Slicing the source would change its native chunk identities.
        candidates, collection, timed_out = collect_historical_candidates(
            provider=provider,
            project=project,
            source_root=Path(args.source_root).expanduser(),
            source_file_limit=int(args.source_file_limit),
            source_entry_limit=_optional_int(args.source_entry_limit),
            required_source_locator_hashes=None,
            started=started,
            max_runtime_seconds=float(args.max_runtime_seconds),
        )
        if (
            timed_out
            or collection.get("source_entry_limit_exceeded")
            or collection["source_file_limit_exceeded"]
        ):
            if timed_out:
                error = "runtime_bound_exceeded"
            elif collection.get("source_entry_limit_exceeded"):
                error = "source_entry_limit_exceeded"
            else:
                error = "source_file_limit_exceeded"
            report = _error_report(error, dry_run=not execute)
            report.update(collection)
            print(json.dumps(report, sort_keys=True))
            return 1
        if collection["parser_error_count"]:
            report = _error_report("historical_source_parse_error", dry_run=not execute)
            report.update(collection)
            report.update(
                {
                    "error_count": int(collection["parser_error_count"]),
                    "gap_count": int(collection["parser_error_count"]),
                }
            )
            print(json.dumps(report, sort_keys=True))
            return 1
        excluded_temporal_candidate_count = int(
            collection["excluded_temporal_candidate_count"] or 0
        )
        if excluded_temporal_candidate_count:
            report = _error_report(
                "legacy_intersection_excluded_temporal_candidate",
                dry_run=not execute,
            )
            report.update(collection)
            report.update(
                {
                    "error_count": excluded_temporal_candidate_count,
                    "gap_count": excluded_temporal_candidate_count,
                }
            )
            print(json.dumps(report, sort_keys=True))
            return 1
        legacy_intersection_candidate_count = len(
            _legacy_candidate_identities(candidates, provider=provider, project=project)
        )
        has_legacy_locator_target = False
    elif args.legacy_identity_targeted_snapshot:
        # Legacy targets have no locator to select before source parsing.  The
        # bounded source corpus therefore establishes their only valid CouchDB
        # identity scope; never read a provider/project-wide snapshot here.
        candidates, collection, timed_out = collect_historical_candidates(
            provider=provider,
            project=project,
            source_root=Path(args.source_root).expanduser(),
            source_file_limit=int(args.source_file_limit),
            source_entry_limit=_optional_int(args.source_entry_limit),
            required_source_locator_hashes=None,
            started=started,
            max_runtime_seconds=float(args.max_runtime_seconds),
        )
        if (
            timed_out
            or collection.get("source_entry_limit_exceeded")
            or collection["source_file_limit_exceeded"]
        ):
            if timed_out:
                error = "runtime_bound_exceeded"
            elif collection.get("source_entry_limit_exceeded"):
                error = "source_entry_limit_exceeded"
            else:
                error = "source_file_limit_exceeded"
            report = _error_report(error, dry_run=not execute)
            report.update(collection)
            print(json.dumps(report, sort_keys=True))
            return 1
        if collection["parser_error_count"]:
            report = _error_report("historical_source_parse_error", dry_run=not execute)
            report.update(collection)
            report.update(
                {
                    "error_count": int(collection["parser_error_count"]),
                    "gap_count": int(collection["parser_error_count"]),
                }
            )
            print(json.dumps(report, sort_keys=True))
            return 1
        try:
            snapshot_documents, target_gaps, _snapshot_counts = _snapshot_legacy_identity_gaps(
                store,
                provider=provider,
                project=project,
                candidate_identities=_legacy_candidate_identities(
                    candidates,
                    provider=provider,
                    project=project,
                ),
                target_document_limit=int(args.target_document_limit),
                monotonic=time.monotonic,
                started=started,
                max_runtime_seconds=float(args.max_runtime_seconds),
            )
        except TimeoutError:
            report = _error_report("runtime_bound_exceeded", dry_run=not execute)
            report.update(collection)
            print(json.dumps(report, sort_keys=True))
            return 1
        except ValueError as exc:
            report = _error_report(str(exc), dry_run=not execute)
            report.update(collection)
            print(json.dumps(report, sort_keys=True))
            return 1
        except Exception:
            report = _error_report("snapshot_read_failed", dry_run=not execute)
            report.update(collection)
            print(json.dumps(report, sort_keys=True))
            return 1
        has_legacy_locator_target = bool(target_gaps)
    else:
        try:
            snapshot_documents, target_gaps, _snapshot_counts = _snapshot_gaps(
                store,
                provider=provider,
                project=project,
                target_document_limit=int(args.target_document_limit),
            )
        except ValueError as exc:
            print(json.dumps(_error_report(str(exc), dry_run=not execute), sort_keys=True))
            return 1
        except Exception:
            print(json.dumps(_error_report("snapshot_read_failed", dry_run=not execute), sort_keys=True))
            return 1
        has_legacy_locator_target = any(
            document.get("source_locator_hash") == "" for document in target_gaps
        )
        required_source_locator_hashes = {
            str(document.get("source_locator_hash") or "")
            for document in target_gaps
            if _SHA256_RE.fullmatch(str(document.get("source_locator_hash") or ""))
        }
        target_session_id_hashes = {
            str(document.get("session_id_hash") or "")
            for document in target_gaps
            if _SHA256_RE.fullmatch(str(document.get("session_id_hash") or ""))
        }
        target_session_identities_complete = all(
            _SHA256_RE.fullmatch(str(document.get("session_id_hash") or "")) is not None
            for document in target_gaps
        )
        candidates, collection, timed_out = collect_historical_candidates(
            provider=provider,
            project=project,
            source_root=Path(args.source_root).expanduser(),
            source_file_limit=int(args.source_file_limit),
            source_entry_limit=_optional_int(args.source_entry_limit),
            # Preserve the legacy-only compatibility path: it retains the
            # original target-first snapshot and bounded full-source scan.
            required_source_locator_hashes=(
                None
                if args.legacy_identity_match and has_legacy_locator_target
                else required_source_locator_hashes
            ),
            target_source_locator_hashes=required_source_locator_hashes,
            target_session_id_hashes=target_session_id_hashes,
            target_session_identities_complete=target_session_identities_complete,
            started=started,
            max_runtime_seconds=float(args.max_runtime_seconds),
        )
    if (
        timed_out
        or collection.get("source_entry_limit_exceeded")
        or collection["source_file_limit_exceeded"]
    ):
        if timed_out:
            error = "runtime_bound_exceeded"
        elif collection.get("source_entry_limit_exceeded"):
            error = "source_entry_limit_exceeded"
        else:
            error = "source_file_limit_exceeded"
        report = _error_report(
            error,
            dry_run=not execute,
        )
        report.update(collection)
        print(json.dumps(report, sort_keys=True))
        return 1
    legacy_source_errors_are_reportable = bool(
        args.legacy_identity_match and has_legacy_locator_target
    )
    if collection["parser_error_count"] and not legacy_source_errors_are_reportable:
        report = _error_report("historical_source_parse_error", dry_run=not execute)
        report.update(collection)
        report.update(
            {
                "error_count": int(collection["parser_error_count"]),
                "gap_count": int(collection["parser_error_count"]),
            }
        )
        print(json.dumps(report, sort_keys=True))
        return 1
    report = repair_historical_temporal_gaps(
        source_store=store,
        provider=args.provider,
        project=args.project,
        historical_documents=candidates,
        source_file_limit=int(args.source_file_limit),
        source_entry_limit=_optional_int(args.source_entry_limit),
        target_document_limit=int(args.target_document_limit),
        patch_limit=int(args.patch_limit),
        batch_limit=args.batch_limit,
        max_runtime_seconds=float(args.max_runtime_seconds),
        execute=execute,
        expected_plan_digest=str(args.expected_plan_digest or ""),
        target_fingerprints=target.target_fingerprints,
        started=started,
        snapshot_documents=(
            None if args.legacy_identity_targeted_intersection else snapshot_documents
        ),
        postcheck_document_ids=(
            [str(document.get("_id") or "") for document in snapshot_documents]
            if args.legacy_identity_targeted_snapshot
            else None
        ),
        non_target_source_redaction_skip_count=int(
            collection["non_target_source_redaction_skip_count"]
        ),
        legacy_identity_match=bool(args.legacy_identity_match),
        legacy_identity_targeted_snapshot=bool(args.legacy_identity_targeted_snapshot),
        legacy_identity_targeted_intersection=bool(
            args.legacy_identity_targeted_intersection
        ),
        legacy_source_error_count=(
            int(collection["parser_error_count"])
            if legacy_source_errors_are_reportable
            else 0
        ),
    )
    report.update(collection)
    if args.legacy_identity_targeted_intersection:
        report["legacy_intersection_candidate_count"] = legacy_intersection_candidate_count
    print(json.dumps(report, sort_keys=True))
    if execute and args.batch_limit is not None:
        return int(not _batch_execute_succeeded_without_reported_errors(report))
    return 0 if not report.get("error_count") and not report.get("timed_out") else 1


__all__ = [
    "DEFAULT_SOURCE_ENTRY_LIMIT",
    "REPAIR_OPERATION",
    "REPAIR_SCHEMA_VERSION",
    "collect_historical_candidates",
    "repair_historical_temporal_gaps",
    "main",
]
