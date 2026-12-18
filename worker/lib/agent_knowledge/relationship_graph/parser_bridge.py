"""Deterministic, LLM-free preservation of provider transcript structure.

The order is fixed by the design: establish each input event's stable position
and explicit parent first, match results to calls by provider key inside one
``(S, R)``, and only then classify, summarize and chunk. No provider id is
joined across sessions and no summary index is used to recover a lost match.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
import json
import re
from pathlib import Path
from typing import Any

from ..public_safe_util import hash_payload, require_non_empty, require_sha256
from ..session_memory.transcript_chunking import build_transcript_chunks
from ..session_memory.transcript_model import (
    TranscriptSession,
    TranscriptToolEvent,
    TranscriptTurn,
    canonicalize_provider,
)
from ..session_memory.transcript_parsers.common import (
    ParsedTranscript,
    _load_jsonl_source,
    _normalize_role,
)
from ..session_memory.transcript_parsers.providers.codex import iter_codex_records
from .schema import (
    ChunkMeta,
    ChangeMeta,
    CheckMeta,
    CitationMeta,
    EventEdge,
    EventNode,
    KeyCoverageStats,
    MentionMeta,
    OmissionRecord,
    RG_DICT_VERSION,
    RG_NORMALIZER_VERSION,
    RG_RULE_VERSION,
    RelationshipGraphValidationError,
    SessionEvents,
    TurnMeta,
    build_edge_props,
    build_node_props,
    normalize_repo_relative_path,
    normalize_utc_timestamp,
    serialize_natural_key,
)

MAX_DIAGNOSTIC_FRAMES = 8
EDIT_TOOL_NAMES = {
    "apply_patch",
    "edit",
    "write",
    "multiedit",
    "multi_edit",
    "notebookedit",
    "create_file",
    "str_replace",
    "search_replace",
    "replace",
}
SHELL_TOOL_NAMES = {
    "exec_command",
    "shell",
    "bash",
    "run_shell_command",
    "run_command",
    "run_terminal_command",
    "local_shell",
    "exec",
}

_TRACEBACK_HEADER_RE = re.compile(r"Traceback \(most recent call last\)")
_FRAME_RE = re.compile(r'File "([^"]+)", line (\d+)')
_PYTEST_LOC_RE = re.compile(r"(?m)^(\S+?\.py):(\d+):")
_EXIT_CODE_RE = re.compile(r"\bexit(?:ed)?(?: with)?(?: code)?\s*[:=]?\s*(-?\d+)\b", re.IGNORECASE)
_PYTEST_SUMMARY_RE = re.compile(r"\b(\d+)\s+(passed|failed|error|errors|skipped|xfailed|deselected)\b", re.IGNORECASE)
_GRADLE_SUCCESS_RE = re.compile(r"\bBUILD SUCCESSFUL\b")
_GRADLE_FAIL_RE = re.compile(r"\bBUILD FAILED\b")
_PATCH_FILE_LINE_RE = re.compile(r"(?m)^(M|A|D)\s+(\S+)\s*$")
_PATCH_ROLE_BY_PREFIX = {"M": "modified", "A": "added", "D": "deleted"}
_CLAUDE_UPDATED_FILE_RE = re.compile(
    r"(?:The file|File)\s+(\S+?)\s+has been (?:updated|created|written)", re.IGNORECASE
)
_CLAUDE_WROTE_FILE_RE = re.compile(r"Successfully (?:wrote|updated|edited)\s+(?:to\s+)?(\S+)", re.IGNORECASE)
_MARKDOWN_LINK_RE = re.compile(r"\[[^\]]*\]\(([^)\s]+)\)")
_TYPED_ARG_KEYS: Mapping[str, str] = {
    "file_path": "file",
    "path": "file",
    "file": "file",
    "files": "file",
    "target_file": "file",
    "module": "module",
    "modules": "module",
    "feature": "feature",
    "features": "feature",
    "entity": "entity",
    "entities": "entity",
}


def _evidence(rule_id: str, *parts: Any) -> str:
    return hash_payload(["rg-evidence-v1", rule_id, *parts])


def _coerce_text(value: Any) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        for key in ("content", "output", "stdout", "text", "result"):
            item = value.get(key)
            if isinstance(item, str) and item:
                return item
        return ""
    if isinstance(value, list):
        parts: list[str] = []
        for block in value:
            if isinstance(block, str):
                parts.append(block)
            elif isinstance(block, dict):
                text = block.get("text") or block.get("output") or block.get("content")
                if isinstance(text, str) and text:
                    parts.append(text)
        return "\n".join(parts)
    return ""


def _structured_dict(value: Any) -> dict[str, Any]:
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, str):
        text = value.strip()
        if text.startswith("{") and text.endswith("}"):
            try:
                parsed = json.loads(text)
            except (json.JSONDecodeError, ValueError):
                return {}
            return dict(parsed) if isinstance(parsed, dict) else {}
    return {}


def _extract_diagnostics(text: str) -> list[tuple[str, int, int]]:
    frames: list[tuple[str, int, int]] = []
    seen: set[tuple[str, int]] = set()
    for match in _FRAME_RE.finditer(text):
        item = (match.group(1), int(match.group(2)))
        if item not in seen:
            seen.add(item)
            frames.append((item[0], item[1], len(frames)))
    if not frames:
        for match in _PYTEST_LOC_RE.finditer(text):
            item = (match.group(1), int(match.group(2)))
            if item not in seen:
                seen.add(item)
                frames.append((item[0], item[1], len(frames)))
    return frames[:MAX_DIAGNOSTIC_FRAMES]


def _exit_code(payload: Mapping[str, Any], text: str) -> int | None:
    for key in ("exit_code", "exitCode", "returncode", "return_code"):
        value = payload.get(key)
        if isinstance(value, int) and not isinstance(value, bool):
            return value
        if isinstance(value, str) and re.fullmatch(r"-?\d+", value.strip()):
            return int(value.strip())
    match = _EXIT_CODE_RE.search(text)
    return int(match.group(1)) if match else None


def _check_runner(command: str) -> str:
    text = str(command or "").lower()
    if "pytest" in text:
        return "pytest"
    if "gradle" in text and "test" in text:
        return "gradle"
    if "go test" in text:
        return "go"
    if "cargo test" in text:
        return "cargo"
    if re.search(r"\b(?:npm|pnpm|yarn)\s+(?:run\s+)?test\b", text):
        return "npm"
    return ""


def _check_outcome(runner: str, text: str, structured: Mapping[str, Any]) -> str | None:
    explicit = structured.get("outcome")
    if isinstance(explicit, str) and explicit in {"pass", "fail"}:
        return explicit
    if runner == "pytest":
        failures = 0
        passes = 0
        for count, word in _PYTEST_SUMMARY_RE.findall(text):
            lowered = word.lower()
            if lowered in {"failed", "error", "errors"}:
                failures += int(count)
            elif lowered == "passed":
                passes += int(count)
        if failures:
            return "fail"
        if passes:
            return "pass"
        return None
    if runner == "gradle":
        if _GRADLE_FAIL_RE.search(text):
            return "fail"
        if _GRADLE_SUCCESS_RE.search(text):
            return "pass"
        return None
    return None


def _check_target(command: str, runner: str, repo_roots: Sequence[str] = ()) -> str:
    """Opaque target identity: file refs when present, else the runner itself."""

    tokens = str(command or "").split()
    kept = [token for token in tokens if not token.startswith("-") and token != runner]
    if runner == "pytest":
        kept = [token for token in kept if token not in {"uv", "run", "python", "-m", "pytest", "poetry", "pipenv"}]
    file_refs: list[str] = []
    for token in kept:
        if "/" not in token and not token.endswith((".py", ".java", ".ts", ".tsx", ".js", ".go", ".rs")):
            continue
        normalized = normalize_repo_relative_path(token, repo_roots=repo_roots)
        if normalized is not None:
            file_refs.append(normalized[1])
    if file_refs:
        return hash_payload(["rg-target-files-v1", sorted(set(file_refs))])
    return hash_payload(["rg-target-runner-v1", runner])


def _check_options(command: str) -> str:
    flags = sorted(token for token in str(command or "").split() if token.startswith("-"))
    return hash_payload(["rg-check-options-v1", flags])


def _patch_file_entries(text: str) -> list[tuple[str, str]]:
    """Split ``M/A/D path`` receipt lines into ``(path, role)`` pairs."""

    entries: list[tuple[str, str]] = []
    for prefix, raw_path in _PATCH_FILE_LINE_RE.findall(text):
        path = str(raw_path).strip()
        if path:
            entries.append((path, _PATCH_ROLE_BY_PREFIX.get(prefix.upper(), "target")))
    return entries


def _structured_file_entries(files: Any) -> list[tuple[str, str]]:
    entries: list[tuple[str, str]] = []
    if not isinstance(files, (list, tuple)):
        return entries
    role_map = {"M": "modified", "A": "added", "D": "deleted"}
    for item in files:
        if isinstance(item, Mapping):
            path = str(item.get("path") or item.get("file") or item.get("name") or "").strip()
            role = str(item.get("role") or item.get("status") or "target")
            role = role_map.get(role.upper(), role) if role else "target"
            if role not in {"modified", "added", "deleted", "target"}:
                role = "target"
        else:
            path = str(item or "").strip()
            role = "target"
        if path:
            entries.append((path, role))
    return entries


def _dedupe_file_entries(entries: list[tuple[str, str]]) -> list[tuple[str, str]]:
    seen: set[tuple[str, str]] = set()
    ordered: list[tuple[str, str]] = []
    for entry in entries:
        if entry not in seen:
            seen.add(entry)
            ordered.append(entry)
    return ordered


def _confirmed_files(
    *,
    tool_name: str,
    structured: Mapping[str, Any],
    text: str,
    is_error: bool,
    require_structured: bool = False,
) -> list[tuple[str, str]] | None:
    """Return confirmed ``(path, role)`` entries, or ``None`` without a receipt."""

    applied = structured.get("applied")
    success = structured.get("success")
    files = structured.get("files") or structured.get("changes")
    has_structured_receipt = applied is True or success is True
    if require_structured and not has_structured_receipt:
        return None
    if has_structured_receipt:
        structured_entries = _structured_file_entries(files)
        if structured_entries:
            return _dedupe_file_entries(structured_entries)
        text_entries = _patch_file_entries(text)
        if text_entries:
            return _dedupe_file_entries(text_entries)
        return []
    if is_error:
        return None
    if "Success. Updated the following files:" in text:
        tail = text.split("Success. Updated the following files:", 1)[1]
        tail_entries = _patch_file_entries(tail)
        if tail_entries:
            return _dedupe_file_entries(tail_entries)
        return [(line.strip(), "target") for line in tail.splitlines() if line.strip()]
    found = _CLAUDE_UPDATED_FILE_RE.findall(text) + _CLAUDE_WROTE_FILE_RE.findall(text)
    if found:
        return _dedupe_file_entries([(str(path), "target") for path in found])
    if re.search(r"\bSuccess\b|\bApplied\b", text):
        text_entries = _patch_file_entries(text)
        if text_entries:
            return _dedupe_file_entries(text_entries)
    return None


@dataclass
class _Call:
    handle: str
    order: tuple[int, int]
    key: str
    tool_name: str
    tool_input: Mapping[str, Any]
    observed_at: str | None
    precision: str
    parent_turn: str | None
    slot: int
    payload: Mapping[str, Any]


@dataclass
class _Result:
    handle: str
    order: tuple[int, int]
    key: str
    observed_at: str | None
    precision: str
    text: str
    is_error: bool
    exit_code: int | None
    part: int | None
    final: bool | None
    structured: Mapping[str, Any]
    payload: Mapping[str, Any]
    kind: str = "tool_result"


@dataclass
class _MatchOutcome:
    matches: dict[str, list[_Result]] = field(default_factory=dict)
    paired_call_handles: set[str] = field(default_factory=set)
    duplicate_call_handles: set[str] = field(default_factory=set)
    overflow_call_handles: set[str] = field(default_factory=set)
    omissions: list[OmissionRecord] = field(default_factory=list)
    stats: KeyCoverageStats = field(default_factory=KeyCoverageStats)


def _call_link_status(match: _MatchOutcome, call: _Call) -> str:
    if call.handle in match.matches:
        return "matched"
    if call.handle in match.duplicate_call_handles:
        return "duplicate_id"
    if call.handle in match.overflow_call_handles:
        return "overflow"
    return "unmatched"


def _result_extra(result: _Result, *, result_kind: str) -> dict[str, Any]:
    is_empty = result.text == "" and not result.structured
    if result.is_error or result.exit_code not in (None, 0):
        outcome = "error"
    elif is_empty:
        outcome = "empty"
    else:
        outcome = "ok"
    return {
        "outcome": outcome,
        "result_kind": result_kind,
        "final": bool(result.final) if result.final is not None else True,
        "part": result.part or 0,
        "is_empty": is_empty,
        "is_partial": result.part is not None and result.final is False,
        "exit_status": result.exit_code,
    }


@dataclass
class _EmitContext:
    provider: str
    project: str
    session_ref: str
    source_revision: str
    source_ref: str
    repo_roots: tuple[str, ...] = ()
    nodes: list[EventNode] = field(default_factory=list)
    edges: list[EventEdge] = field(default_factory=list)
    turns: list[TurnMeta] = field(default_factory=list)
    chunks: list[ChunkMeta] = field(default_factory=list)
    checks: list[CheckMeta] = field(default_factory=list)
    changes: list[ChangeMeta] = field(default_factory=list)
    citations: list[CitationMeta] = field(default_factory=list)
    mentions: list[MentionMeta] = field(default_factory=list)
    omissions: list[OmissionRecord] = field(default_factory=list)
    labels: dict[str, str] = field(default_factory=dict)
    file_handles: dict[str, str] = field(default_factory=dict)
    shared_handles: dict[str, str] = field(default_factory=dict)
    ref_index: dict[str, list[str]] = field(default_factory=dict)
    ordinal: int = 0

    # -- primitives --------------------------------------------------------

    def _next_ordinal(self) -> int:
        self.ordinal += 1
        return self.ordinal

    def add_node(
        self,
        handle: str,
        label: str,
        natural_key: str,
        props: Mapping[str, Any],
        *,
        refs: Iterable[str] = (),
    ) -> str:
        if handle in self.labels:
            return handle
        self.labels[handle] = label
        self.nodes.append(
            EventNode(handle=handle, label=label, natural_key=natural_key, props=dict(props), ordinal=self._next_ordinal())
        )
        for ref in refs:
            self.ref_index.setdefault(str(ref), []).append(handle)
        return handle

    def add_edge(
        self,
        src_handle: str,
        rel_type: str,
        dst_handle: str,
        *,
        rule_id: str,
        extra: Mapping[str, Any],
        observed_at: str | None,
        precision: str,
        evidence_seed: Any = 0,
    ) -> None:
        if src_handle not in self.labels or dst_handle not in self.labels:
            raise RelationshipGraphValidationError("edge endpoint was not emitted")
        evidence = _evidence(rule_id, src_handle, rel_type, dst_handle, evidence_seed)
        props = build_edge_props(
            rule_id=rule_id,
            evidence=[evidence],
            time={
                "observed_at": observed_at,
                "started_at": None,
                "ended_at": None,
                "source": "transcript",
                "precision": precision,
            },
            source_revision=self.source_revision,
            extra=extra,
        )
        self.edges.append(
            EventEdge(
                src_handle=src_handle,
                rel_type=rel_type,
                dst_handle=dst_handle,
                props=props,
                ordinal=self._next_ordinal(),
            )
        )

    def omit(self, reason_code: str, subject_ref: str = "", ordinal: int | None = None) -> None:
        self.omissions.append(
            OmissionRecord(
                reason_code=reason_code,
                provider=self.provider,
                subject_ref=subject_ref,
                ordinal=ordinal,
            )
        )

    # -- derived nodes -----------------------------------------------------

    def ensure_file(self, raw_path: str, *, ordinal: int | None = None) -> str | None:
        normalized = normalize_repo_relative_path(raw_path, repo_roots=self.repo_roots)
        if normalized is None:
            self.omit("path_outside_repo_boundary", ordinal=ordinal)
            return None
        rel_path, opaque = normalized
        handle = self.file_handles.get(opaque)
        if handle is None:
            handle = f"file:{opaque}"
            self.file_handles[opaque] = handle
            natural_key = serialize_natural_key("file", opaque)
            props = build_node_props(
                time_source="normalization_rule",
                precision="unknown",
                source_kind="normalization_rule",
                provider=self.provider,
                source_ref=self.source_ref,
                source_revision=self.source_revision,
                extra={
                    "path_ref": opaque,
                    "path_policy": "repo_relative_posix",
                    "kind": "file",
                },
            )
            self.add_node(handle, "RgFile", natural_key, props, refs=(rel_path, opaque))
        return handle

    def ensure_shared(self, kind: str, raw_value: str, *, ordinal: int | None = None) -> str:
        opaque = hash_payload([f"rg-{kind}-ref-v1", str(raw_value)])
        key = f"{kind}:{opaque}"
        handle = self.shared_handles.get(key)
        if handle is not None:
            return handle
        handle = key
        self.shared_handles[key] = handle
        label = {"module": "RgModule", "feature": "RgFeature", "entity": "RgEntity"}[kind]
        natural_key = serialize_natural_key(kind, opaque)
        props = build_node_props(
            time_source="normalization_rule",
            precision="unknown",
            source_kind="dictionary",
            provider=self.provider,
            source_ref=self.source_ref,
            source_revision=self.source_revision,
            extra={
                "dictionary_ref": opaque,
                "mapping_version": RG_DICT_VERSION,
                "normalizer_version": RG_NORMALIZER_VERSION,
                "entity_kind": kind,
            },
        )
        self.add_node(handle, label, natural_key, props, refs=(opaque,))
        return handle

    # -- finalize ----------------------------------------------------------

    def finalize(self, stats: KeyCoverageStats) -> SessionEvents:
        return SessionEvents(
            provider=self.provider,
            session_ref=self.session_ref,
            source_revision=self.source_revision,
            project=self.project,
            nodes=tuple(sorted(self.nodes, key=lambda item: (item.ordinal, item.handle))),
            edges=tuple(sorted(self.edges, key=lambda item: (item.ordinal, item.src_handle, item.rel_type, item.dst_handle))),
            turns=tuple(self.turns),
            chunks=tuple(self.chunks),
            checks=tuple(self.checks),
            changes=tuple(self.changes),
            citations=tuple(self.citations),
            mentions=tuple(self.mentions),
            omissions=tuple(sorted(self.omissions, key=lambda item: item.sort_key())),
            key_coverage=stats,
        )


# --- session / turn / chunk scaffolding -------------------------------------


def _session_ref(provider: str, session_id: str) -> str:
    return hash_payload(["rg-session-ref-v1", provider, session_id])


def _session_node(
    ctx: _EmitContext,
    *,
    started_at: str | None,
    ended_at: str | None,
    precision: str,
    source_status: str,
) -> None:
    # Session identity is S only; the adopted source revision lives in props and
    # provenance so a new revision of the same S reuses the RgSession node.
    natural_key = serialize_natural_key("session", ctx.provider, ctx.session_ref)
    props = build_node_props(
        started_at=started_at,
        ended_at=ended_at,
        time_source="transcript",
        precision=precision,
        source_kind="transcript",
        provider=ctx.provider,
        source_ref=ctx.source_ref,
        source_revision=ctx.source_revision,
        extra={"provider": ctx.provider, "source_status": source_status},
    )
    ctx.add_node("session", "RgSession", natural_key, props, refs=(ctx.session_ref,))


def _precision_for(*timestamps: str | None) -> str:
    known = [item for item in timestamps if item]
    if len(known) == len(timestamps):
        return "exact"
    if known:
        return "partial"
    return "unknown"


def _emit_turn(
    ctx: _EmitContext,
    *,
    turn_index: int,
    role: str,
    observed_at: str | None,
    precision: str,
    branch_id: str = "",
) -> str:
    handle = f"turn:{turn_index}"
    natural_key = serialize_natural_key("turn", ctx.session_ref, ctx.source_revision, turn_index)
    props = build_node_props(
        observed_at=observed_at,
        time_source="transcript",
        precision=precision,
        source_kind="transcript",
        provider=ctx.provider,
        source_ref=ctx.source_ref,
        source_revision=ctx.source_revision,
        ordinal=turn_index,
        extra={"role": role or "unknown"},
    )
    ctx.add_node(handle, "RgTurn", natural_key, props)
    ctx.turns.append(
        TurnMeta(handle=handle, turn_index=turn_index, branch_id=branch_id, observed_at=observed_at or "", role=role)
    )
    ctx.add_edge(
        "session",
        "RG_HAS_TURN",
        handle,
        rule_id="rg.has_turn.v1",
        extra={"turn_index": turn_index},
        observed_at=observed_at,
        precision=precision,
    )
    return handle


def _chunk_attr(chunk: Any, name: str, default: Any) -> Any:
    if isinstance(chunk, Mapping):
        return chunk.get(name, default)
    return getattr(chunk, name, default)


def _emit_chunks(ctx: _EmitContext, chunks: Sequence[Any]) -> None:
    for position, chunk in enumerate(chunks):
        handle = f"chunk:{position}"
        turn_start_index = int(_chunk_attr(chunk, "turn_start_index", 0))
        turn_end_index = int(_chunk_attr(chunk, "turn_end_index", turn_start_index))
        part_index = int(_chunk_attr(chunk, "part_index", 1))
        part_count = int(_chunk_attr(chunk, "part_count", 1))
        char_start = int(_chunk_attr(chunk, "char_start", 0))
        char_end = int(_chunk_attr(chunk, "char_end", 0))
        chunk_id = str(_chunk_attr(chunk, "chunk_id", "") or "")
        if not chunk_id:
            chunk_id = hash_payload(
                ["rg-chunk-ref-v1", ctx.session_ref, ctx.source_revision, turn_start_index, turn_end_index, part_index]
            )
        natural_key = serialize_natural_key(
            "chunk",
            ctx.session_ref,
            ctx.source_revision,
            chunk_id,
            part_index,
        )
        started_at, start_precision = normalize_utc_timestamp(_chunk_attr(chunk, "observed_at_start", ""))
        ended_at, end_precision = normalize_utc_timestamp(_chunk_attr(chunk, "observed_at_end", ""))
        precision = start_precision if start_precision == end_precision else "partial"
        props = build_node_props(
            started_at=started_at,
            ended_at=ended_at,
            time_source="transcript",
            precision=precision,
            source_kind="transcript",
            provider=ctx.provider,
            source_ref=ctx.source_ref,
            source_revision=ctx.source_revision,
            ordinal_range=(turn_start_index, turn_end_index),
            extra={
                "chunk_id": chunk_id,
                "part_index": part_index,
                "part_count": part_count,
                "char_start": char_start,
                "char_end": char_end,
            },
        )
        ctx.add_node(handle, "RgChunk", natural_key, props)
        ctx.chunks.append(
            ChunkMeta(
                handle=handle,
                turn_start_index=turn_start_index,
                turn_end_index=turn_end_index,
                part_index=part_index,
                part_count=part_count,
                char_start=char_start,
                char_end=char_end,
            )
        )
        ctx.add_edge(
            "session",
            "RG_HAS_CHUNK",
            handle,
            rule_id="rg.has_chunk.v1",
            extra={"part_index": part_index},
            observed_at=started_at,
            precision=precision,
        )


def _build_chunks(
    *,
    provider: str,
    project: str,
    session_ref: str,
    turns: Sequence[TranscriptTurn],
) -> list[Any]:
    if not turns:
        return []
    session = TranscriptSession(
        session_id_hash=session_ref,
        provider=provider,
        project=project,
        started_at=turns[0].observed_at,
        ended_at=turns[-1].observed_at,
    )
    parsed = ParsedTranscript(session=session, turns=list(turns), tool_events=[])
    return build_transcript_chunks(parsed)


# --- call / result matching -------------------------------------------------


def _match_calls_and_results(
    calls: Sequence[_Call],
    results: Sequence[_Result],
    *,
    provider: str,
    max_pending: int,
) -> _MatchOutcome:
    outcome = _MatchOutcome()
    pending_calls: dict[str, _Call] = {}
    pending_results: dict[str, list[_Result]] = {}
    pending_order: deque[tuple[str, str]] = deque()
    seen_calls: dict[str, str] = {}
    abandoned_calls: set[str] = set()
    collided_keys: set[str] = set()
    matched_result_handles: set[str] = set()
    paired_results: dict[str, list[_Result]] = {}

    def complementary(existing: list[_Result], result: _Result) -> bool:
        """A Codex call may own both its output and a patch_apply_end, any order."""

        kinds = [item.kind for item in existing]
        if result.kind == "patch_apply_end":
            return "patch_apply_end" not in kinds
        return "patch_apply_end" in kinds and result.kind not in kinds

    def subject(kind: str, order: tuple[int, int]) -> str:
        return hash_payload(["rg-omission-subject-v1", provider, kind, order])

    def trim_window() -> None:
        while len(pending_calls) + sum(len(items) for items in pending_results.values()) > max_pending:
            while pending_order:
                kind, key = pending_order.popleft()
                if kind == "call" and key in pending_calls:
                    evicted = pending_calls.pop(key)
                    abandoned_calls.add(key)
                    outcome.overflow_call_handles.add(evicted.handle)
                    outcome.omissions.append(
                        OmissionRecord(
                            reason_code="pending_window_overflow",
                            provider=provider,
                            subject_ref=subject("call", evicted.order),
                        )
                    )
                    outcome.omissions.append(
                        OmissionRecord(
                            reason_code="unmatched_call",
                            provider=provider,
                            subject_ref=subject("call", evicted.order),
                        )
                    )
                    break
                if kind == "result" and pending_results.get(key):
                    evicted_result = pending_results[key].pop(0)
                    if not pending_results[key]:
                        pending_results.pop(key, None)
                    outcome.omissions.append(
                        OmissionRecord(
                            reason_code="pending_window_overflow",
                            provider=provider,
                            subject_ref=subject("result", evicted_result.order),
                        )
                    )
                    outcome.omissions.append(
                        OmissionRecord(
                            reason_code="orphan_result",
                            provider=provider,
                            subject_ref=subject("result", evicted_result.order),
                        )
                    )
                    break

    events: list[tuple[tuple[int, int], int, Any]] = [
        (call.order, 0, call) for call in calls
    ] + [(result.order, 1, result) for result in results]
    events.sort(key=lambda item: (item[0], item[1]))

    for order, kind, item in events:
        if kind == 0:
            call: _Call = item
            if not call.key:
                outcome.omissions.append(
                    OmissionRecord(reason_code="unmatched_call", provider=provider, subject_ref=subject("call", call.order))
                )
                continue
            if call.key in seen_calls:
                outcome.duplicate_call_handles.add(call.handle)
                outcome.omissions.append(
                    OmissionRecord(reason_code="duplicate_call_id", provider=provider, subject_ref=subject("call", call.order))
                )
                first = pending_calls.pop(call.key, None)
                if first is not None:
                    collided_keys.add(call.key)
                    outcome.duplicate_call_handles.add(first.handle)
                    outcome.omissions.append(
                        OmissionRecord(
                            reason_code="unmatched_call",
                            provider=provider,
                            subject_ref=subject("call", first.order),
                        )
                    )
                    for stale in pending_results.pop(call.key, []):
                        outcome.omissions.append(
                            OmissionRecord(
                                reason_code="orphan_result",
                                provider=provider,
                                subject_ref=subject("result", stale.order),
                            )
                        )
                continue
            seen_calls[call.key] = call.handle
            waiting = pending_results.get(call.key)
            if waiting:
                result = waiting.pop(0)
                if not waiting:
                    pending_results.pop(call.key, None)
                paired_results.setdefault(call.handle, []).append(result)
                matched_result_handles.add(result.handle)
                outcome.paired_call_handles.add(call.handle)
            else:
                pending_calls[call.key] = call
                pending_order.append(("call", call.key))
        else:
            result: _Result = item
            if not result.key:
                outcome.omissions.append(
                    OmissionRecord(
                        reason_code="orphan_result", provider=provider, subject_ref=subject("result", result.order)
                    )
                )
                continue
            if result.key in collided_keys:
                outcome.omissions.append(
                    OmissionRecord(
                        reason_code="orphan_result", provider=provider, subject_ref=subject("result", result.order)
                    )
                )
                continue
            call = pending_calls.get(result.key)
            if call is not None:
                pending_calls.pop(result.key, None)
                paired_results.setdefault(call.handle, []).append(result)
                matched_result_handles.add(result.handle)
                outcome.paired_call_handles.add(call.handle)
            elif result.key in abandoned_calls:
                outcome.omissions.append(
                    OmissionRecord(
                        reason_code="orphan_result", provider=provider, subject_ref=subject("result", result.order)
                    )
                )
            elif result.key in seen_calls:
                existing = paired_results.get(seen_calls[result.key], [])
                has_markers = result.part is not None and result.final is not None
                existing_has_markers = bool(existing) and existing[0].part is not None
                if complementary(existing, result):
                    paired_results[seen_calls[result.key]].append(result)
                    matched_result_handles.add(result.handle)
                elif has_markers and existing_has_markers:
                    paired_results[seen_calls[result.key]].append(result)
                    matched_result_handles.add(result.handle)
                elif not has_markers:
                    outcome.omissions.append(
                        OmissionRecord(
                            reason_code="streaming_result_missing_marker",
                            provider=provider,
                            subject_ref=subject("result", result.order),
                        )
                    )
                else:
                    outcome.omissions.append(
                        OmissionRecord(
                            reason_code="duplicate_result_id",
                            provider=provider,
                            subject_ref=subject("result", result.order),
                        )
                    )
            else:
                pending_results.setdefault(result.key, []).append(result)
                pending_order.append(("result", result.key))
        trim_window()

    for key, call in pending_calls.items():
        outcome.omissions.append(
            OmissionRecord(reason_code="unmatched_call", provider=provider, subject_ref=subject("call", call.order))
        )
    for key, items in pending_results.items():
        for result in items:
            outcome.omissions.append(
                OmissionRecord(reason_code="orphan_result", provider=provider, subject_ref=subject("result", result.order))
            )

    # Streaming groups must be fully marked; otherwise keep the first result only.
    # This marker rule is a Claude tool_result contract; Codex legitimately pairs
    # a call output with a separate patch_apply_end result.
    for call_handle, items in list(paired_results.items()) if provider == "claude" else []:
        if len(items) > 1 and any(item.part is None or item.final is None for item in items):
            for extra in items[1:]:
                outcome.omissions.append(
                    OmissionRecord(
                        reason_code="streaming_result_missing_marker",
                        provider=provider,
                        subject_ref=subject("result", extra.order),
                    )
                )
                matched_result_handles.discard(extra.handle)
            paired_results[call_handle] = items[:1]
    outcome.matches = paired_results

    calls_with_key = sum(1 for call in calls if call.key)
    results_with_key = sum(1 for result in results if result.key)
    outcome.stats = KeyCoverageStats(
        calls_total=len(calls),
        calls_with_key=calls_with_key,
        results_total=len(results),
        results_with_key=results_with_key,
        matched_pairs=sum(len(items) for items in paired_results.values()),
    )
    return outcome


# --- pair semantics ---------------------------------------------------------


def _result_time(result: _Result) -> tuple[str | None, str]:
    return result.observed_at, result.precision


def _emit_error_and_diagnostics(
    ctx: _EmitContext,
    *,
    call: _Call,
    result: _Result,
    diagnostics: Sequence[tuple[str, int, int]],
    diagnostic_kind: str,
    error_class: str,
) -> None:
    error_handle = f"error:{call.handle}"
    natural_key = serialize_natural_key(
        "error", call.handle, diagnostic_kind, error_class, len(diagnostics)
    )
    props = build_node_props(
        observed_at=result.observed_at,
        time_source="transcript",
        precision=result.precision,
        source_kind="transcript",
        provider=ctx.provider,
        source_ref=ctx.source_ref,
        source_revision=ctx.source_revision,
        extra={
            "error_class": error_class,
            "diagnostic_kind": diagnostic_kind,
            "error_code": "tool_failure",
        },
    )
    ctx.add_node(error_handle, "RgError", natural_key, props)
    ctx.add_edge(
        result.handle,
        "RG_REPORTED",
        error_handle,
        rule_id="rg.reported.v1",
        extra={"diagnostic_kind": diagnostic_kind},
        observed_at=result.observed_at,
        precision=result.precision,
    )
    for raw_path, line, frame_index in diagnostics:
        file_handle = ctx.ensure_file(raw_path, ordinal=frame_index)
        if file_handle is None:
            continue
        ctx.add_edge(
            error_handle,
            "RG_LOCATED_IN",
            file_handle,
            rule_id="rg.located_in.v1",
            extra={"frame_index": frame_index, "line": int(line)},
            observed_at=result.observed_at,
            precision=result.precision,
        )


def _emit_pair_semantics(
    ctx: _EmitContext,
    *,
    call: _Call,
    results: Sequence[_Result],
) -> None:
    primary = results[0]
    combined_text = "\n".join(result.text for result in results)
    structured: dict[str, Any] = {}
    patch_results = [item for item in results if item.kind == "patch_apply_end"]
    for item in results:
        if item.kind == "patch_apply_end":
            continue
        for key, value in item.structured.items():
            if key not in structured:
                structured[key] = value
    if patch_results:
        # A patch_apply_end success=False is authoritative: never let another
        # result's success=True mask it via a logical OR.
        patch_ok = all(bool(item.structured.get("success")) for item in patch_results)
        structured["success"] = patch_ok
        structured["applied"] = patch_ok
        if not patch_ok:
            structured.pop("files", None)
            structured.pop("changes", None)
    exit_code = next((item.exit_code for item in results if item.exit_code is not None), None)
    is_error = any(item.is_error for item in results) or any(
        not bool(item.structured.get("success")) for item in patch_results
    )
    completed_at = max((item.observed_at for item in results if item.observed_at), default=None)
    diagnostics = _extract_diagnostics(combined_text)

    error_signalled = is_error or (exit_code not in (None, 0)) or bool(diagnostics)
    if error_signalled:
        if diagnostics:
            diagnostic_kind = "traceback"
            error_class = "diagnostic_error"
        elif exit_code not in (None, 0):
            diagnostic_kind = "exit_code"
            error_class = "nonzero_exit"
        else:
            diagnostic_kind = "is_error_flag"
            error_class = "tool_error"
        _emit_error_and_diagnostics(
            ctx,
            call=call,
            result=primary,
            diagnostics=diagnostics,
            diagnostic_kind=diagnostic_kind,
            error_class=error_class,
        )

    tool_name = str(call.tool_name or "").strip().lower()
    command = _coerce_text(call.tool_input.get("command") or call.tool_input.get("cmd") or "")

    if tool_name in EDIT_TOOL_NAMES:
        confirmed = _confirmed_files(
            tool_name=tool_name,
            structured=structured,
            text=combined_text,
            is_error=is_error,
            require_structured=tool_name == "apply_patch",
        )
        if confirmed is None:
            ctx.omit("unconfirmed_change", ordinal=ctx.ordinal)
        else:
            operation = "apply_patch" if tool_name == "apply_patch" else tool_name
            change_handle = f"change:{call.handle}"
            natural_key = serialize_natural_key("change", call.handle, operation, 0)
            change_time = completed_at
            props = build_node_props(
                observed_at=change_time,
                time_source="transcript",
                precision=primary.precision,
                source_kind="transcript",
                provider=ctx.provider,
                source_ref=ctx.source_ref,
                source_revision=ctx.source_revision,
                extra={
                    "operation": operation,
                    "applied": True,
                    "file_count": len(confirmed),
                },
            )
            ctx.add_node(change_handle, "RgChange", natural_key, props)
            ctx.add_edge(
                primary.handle,
                "RG_APPLIED",
                change_handle,
                rule_id="rg.applied.v1",
                extra={"operation": operation},
                observed_at=change_time,
                precision=primary.precision,
            )
            for file_position, (raw_path, role) in enumerate(confirmed):
                file_handle = ctx.ensure_file(raw_path, ordinal=file_position)
                if file_handle is None:
                    continue
                ctx.add_edge(
                    change_handle,
                    "RG_MODIFIED",
                    file_handle,
                    rule_id="rg.modified.v1",
                    extra={"role": role, "revision_ref": ctx.source_revision},
                    observed_at=change_time,
                    precision=primary.precision,
                )
            confirmed_refs: list[str] = []
            for raw_path, _role in confirmed:
                normalized = normalize_repo_relative_path(raw_path, repo_roots=ctx.repo_roots)
                if normalized is not None:
                    confirmed_refs.append(normalized[1])
            change_target_ref = (
                hash_payload(["rg-target-files-v1", sorted(set(confirmed_refs))])
                if confirmed_refs
                else hash_payload(["rg-target-operation-v1", operation])
            )
            ctx.changes.append(
                ChangeMeta(
                    handle=change_handle,
                    target_ref=change_target_ref,
                    applied_at=change_time,
                )
            )

    runner = _check_runner(command)
    if runner:
        outcome = _check_outcome(runner, combined_text, structured)
        if outcome is None:
            ctx.omit("unconfirmed_check_outcome", ordinal=ctx.ordinal)
        else:
            target_ref = _check_target(command, runner, ctx.repo_roots)
            options_digest = _check_options(command)
            env_qualifier = hash_payload(["rg-check-env-v1", ctx.project])
            check_key = hash_payload(["rg-check-key-v1", runner, target_ref, env_qualifier, options_digest])
            check_handle = f"check:{call.handle}:{check_key[:16]}"
            natural_key = serialize_natural_key("check", call.handle, check_key, 0)
            props = build_node_props(
                started_at=call.observed_at,
                ended_at=primary.observed_at,
                time_source="transcript",
                precision=_precision_for(call.observed_at, primary.observed_at),
                source_kind="transcript",
                provider=ctx.provider,
                source_ref=ctx.source_ref,
                source_revision=ctx.source_revision,
                extra={
                    "check_key": check_key,
                    "target_ref": target_ref,
                    "env_qualifier": env_qualifier,
                    "options_digest": options_digest,
                    "outcome": outcome,
                    "runner": runner,
                },
            )
            ctx.add_node(check_handle, "RgCheck", natural_key, props)
            ctx.add_edge(
                primary.handle,
                "RG_RAN_CHECK",
                check_handle,
                rule_id="rg.ran_check.v1",
                extra={"outcome": outcome, "runner": runner},
                observed_at=primary.observed_at,
                precision=primary.precision,
            )
            ctx.checks.append(
                CheckMeta(
                    handle=check_handle,
                    check_key=check_key,
                    target_ref=target_ref,
                    env_qualifier=env_qualifier,
                    options_digest=options_digest,
                    outcome=outcome,
                    started_at=call.observed_at,
                    ended_at=completed_at,
                )
            )

    _collect_mentions(ctx, call=call, result=primary, combined_text=combined_text)


def _collect_mentions(ctx: _EmitContext, *, call: _Call, result: _Result, combined_text: str) -> None:
    ordinal = 0
    for key, kind in _TYPED_ARG_KEYS.items():
        value = call.tool_input.get(key)
        values = value if isinstance(value, (list, tuple)) else [value]
        for item in values:
            if not isinstance(item, str) or not item.strip():
                continue
            target = _mention_target(ctx, kind, item.strip(), ordinal=ordinal)
            if target is None:
                continue
            ctx.mentions.append(
                MentionMeta(
                    source_handles=(result.handle, call.parent_turn or "", ""),
                    target_handle=target,
                    entity_kind=kind,
                    match_kind="typed_argument",
                    evidence=_evidence("rg.mentions.v1", call.handle, target, ordinal),
                    ordinal=ordinal,
                )
            )
            ordinal += 1
    for match in _MARKDOWN_LINK_RE.finditer(combined_text):
        target_text = match.group(1).strip()
        if not target_text or "://" in target_text:
            continue
        target = _mention_target(ctx, "file", target_text, ordinal=ordinal)
        if target is None:
            continue
        ctx.mentions.append(
            MentionMeta(
                source_handles=(result.handle, call.parent_turn or "", ""),
                target_handle=target,
                entity_kind="file",
                match_kind="markdown_link",
                evidence=_evidence("rg.mentions.v1", call.handle, target, ordinal),
                ordinal=ordinal,
            )
        )
        ordinal += 1


def _mention_target(ctx: _EmitContext, kind: str, value: str, *, ordinal: int) -> str | None:
    if kind == "file":
        return ctx.ensure_file(value, ordinal=ordinal)
    return ctx.ensure_shared(kind, value, ordinal=ordinal)


# --- provider record loading ------------------------------------------------


def _claude_records(source: Any) -> list[dict[str, Any]]:
    if isinstance(source, (str, Path)):
        return [record for record in _load_jsonl_source(Path(source)) if isinstance(record, dict)]
    return [record for record in source if isinstance(record, dict)]


def _codex_records(source: Any) -> list[dict[str, Any]]:
    if isinstance(source, (str, Path)):
        return [record for record in iter_codex_records(Path(source)) if isinstance(record, dict)]
    return [record for record in source if isinstance(record, dict)]


def _find_session_id(records: Iterable[Mapping[str, Any]], provider: str) -> str:
    for record in records:
        payload = record.get("payload")
        if provider == "codex" and record.get("type") == "session_meta" and isinstance(payload, Mapping):
            value = str(payload.get("id") or "")
            if value:
                return value
        if provider == "claude":
            value = str(record.get("sessionId") or record.get("session_id") or "")
            if value:
                return value
    return ""


def _blocks(content: Any) -> list[dict[str, Any]]:
    if isinstance(content, list):
        return [block for block in content if isinstance(block, dict)]
    if isinstance(content, str):
        return [{"type": "text", "text": content}]
    if isinstance(content, Mapping):
        return [dict(content)]
    return []


def _claude_text(content: Any) -> str:
    parts: list[str] = []
    for block in _blocks(content):
        if block.get("type") == "text" and isinstance(block.get("text"), str):
            parts.append(block["text"])
    if not parts and isinstance(content, str):
        parts.append(content)
    return "\n".join(parts)


# --- Claude extraction ------------------------------------------------------


def extract_claude_session_events(
    source: Any,
    *,
    project: str,
    version_key: str,
    source_locator_hash: str,
    source_revision: str,
    repo_roots: Sequence[str] = (),
    max_pending: int = 256,
) -> SessionEvents:
    """Preserve Claude JSONL structure: positions, parents, key matches, signals."""

    require_non_empty(project, "project")
    require_sha256(version_key, "version_key")
    records = _claude_records(source)
    provider = "claude"
    session_id = _find_session_id(records, provider)
    session_ref = _session_ref(provider, session_id)
    source_ref = source_locator_hash or session_ref
    ctx = _EmitContext(
        provider=provider,
        project=project,
        session_ref=session_ref,
        source_revision=source_revision,
        source_ref=source_ref,
        repo_roots=tuple(str(root) for root in repo_roots),
    )

    transcript_turns: list[TranscriptTurn] = []
    calls: list[_Call] = []
    results: list[_Result] = []
    started_at: str | None = None
    ended_at: str | None = None

    for record_index, record in enumerate(records):
        if record.get("truncated") is True:
            ctx.omit("truncated_record", ordinal=record_index)
            continue
        observed_at, precision = normalize_utc_timestamp(record.get("timestamp"))
        if observed_at and started_at is None:
            started_at = observed_at
        if observed_at:
            ended_at = observed_at
        message = record.get("message")
        if not isinstance(message, Mapping):
            continue
        role = _normalize_role(message.get("role"))
        content = message.get("content")
        text = _claude_text(content)
        parent_turn: str | None = None
        if text and role in {"user", "assistant"}:
            turn_index = len(transcript_turns) + 1
            turn_hash = hash_payload(["rg-turn-v1", session_ref, source_revision, turn_index, role, hash_payload(text)])
            transcript_turns.append(
                TranscriptTurn(
                    turn_id_hash=turn_hash,
                    session_id_hash=session_ref,
                    turn_index=turn_index,
                    role=role,
                    observed_at=observed_at or "",
                    redacted_text=text,
                )
            )
            parent_turn = f"turn:{turn_index}"
        call_slot = 0
        result_slot = 0
        for block_index, block in enumerate(_blocks(content)):
            block_type = str(block.get("type") or "")
            position = f"rec:{record_index}:blk:{block_index}"
            if block_type == "tool_use":
                raw_key = str(block.get("id") or "")
                handle = f"call:{position}:{call_slot}"
                calls.append(
                    _Call(
                        handle=handle,
                        order=(record_index, block_index),
                        key=raw_key,
                        tool_name=str(block.get("name") or "unknown"),
                        tool_input=dict(block.get("input") or {}) if isinstance(block.get("input"), Mapping) else {},
                        observed_at=observed_at,
                        precision=precision,
                        parent_turn=parent_turn,
                        slot=call_slot,
                        payload=block,
                    )
                )
                call_slot += 1
            elif block_type == "tool_result":
                raw_key = str(block.get("tool_use_id") or "")
                text_result = _coerce_text(block.get("content"))
                structured = _structured_dict(block.get("content")) or _structured_dict(text_result)
                part = block.get("part")
                final = block.get("final")
                if part is not None and (isinstance(part, bool) or not isinstance(part, int)):
                    part = None
                if not isinstance(final, bool):
                    final = None
                handle = f"result:{position}:{result_slot}"
                results.append(
                    _Result(
                        handle=handle,
                        order=(record_index, block_index),
                        key=raw_key,
                        observed_at=observed_at,
                        precision=precision,
                        text=text_result,
                        is_error=bool(block.get("is_error")),
                        exit_code=_exit_code(block, text_result),
                        part=part,
                        final=final,
                        structured=structured,
                        payload=block,
                    )
                )
                result_slot += 1

    _session_node(
        ctx,
        started_at=started_at,
        ended_at=ended_at,
        precision=_precision_for(started_at, ended_at),
        source_status="source_locator_private_spool_only",
    )
    for turn in transcript_turns:
        turn_observed_at, turn_precision = normalize_utc_timestamp(turn.observed_at)
        _emit_turn(
            ctx,
            turn_index=turn.turn_index,
            role=turn.role,
            observed_at=turn_observed_at,
            precision=turn_precision,
        )
    _emit_chunks(ctx, _build_chunks(provider=provider, project=project, session_ref=session_ref, turns=transcript_turns))
    match = _match_calls_and_results(calls, results, provider=provider, max_pending=max_pending)
    ctx.omissions.extend(match.omissions)

    for call in calls:
        call_natural = serialize_natural_key("call", session_ref, source_revision, call.handle, call.slot)
        call_props = build_node_props(
            observed_at=call.observed_at,
            time_source="transcript",
            precision=call.precision,
            source_kind="transcript",
            provider=provider,
            source_ref=source_ref,
            source_revision=source_revision,
            extra={
                "tool_name": call.tool_name,
                "call_kind": "tool_use",
                "link_status": _call_link_status(match, call),
                "attributed_to_turn": call.parent_turn is not None,
            },
        )
        ctx.add_node(call.handle, "RgCall", call_natural, call_props)
        if call.parent_turn:
            ctx.add_edge(
                call.parent_turn,
                "RG_ISSUED",
                call.handle,
                rule_id="rg.issued.v1",
                extra={"slot": call.slot},
                observed_at=call.observed_at,
                precision=call.precision,
            )
        else:
            ctx.omit("unattributed_call", ordinal=call.slot)

    for result in results:
        result_natural = serialize_natural_key(
            "result", session_ref, source_revision, result.handle, result.part or 0
        )
        result_props = build_node_props(
            observed_at=result.observed_at,
            time_source="transcript",
            precision=result.precision,
            source_kind="transcript",
            provider=provider,
            source_ref=source_ref,
            source_revision=source_revision,
            extra=_result_extra(result, result_kind="tool_result"),
        )
        ctx.add_node(result.handle, "RgResult", result_natural, result_props)

    call_by_handle = {call.handle: call for call in calls}
    for call_handle, matched in match.matches.items():
        call = call_by_handle[call_handle]
        for result in matched:
            ctx.add_edge(
                call.handle,
                "RG_RETURNED",
                result.handle,
                rule_id="rg.returned.v1",
                extra={
                    "match_kind": "provider_key",
                    "part": result.part or 0,
                    "final": bool(result.final) if result.final is not None else True,
                },
                observed_at=result.observed_at,
                precision=result.precision,
            )
        _emit_pair_semantics(ctx, call=call, results=matched)

    return ctx.finalize(match.stats)


# --- Codex extraction -------------------------------------------------------


def extract_codex_session_events(
    source: Any,
    *,
    project: str,
    version_key: str,
    source_locator_hash: str,
    source_revision: str,
    repo_roots: Sequence[str] = (),
    max_pending: int = 256,
) -> SessionEvents:
    """Preserve Codex JSONL/JSONL.ZST structure by explicit ``payload.call_id``."""

    require_non_empty(project, "project")
    require_sha256(version_key, "version_key")
    records = _codex_records(source)
    provider = "codex"
    session_id = _find_session_id(records, provider)
    session_ref = _session_ref(provider, session_id)
    source_ref = source_locator_hash or session_ref
    ctx = _EmitContext(
        provider=provider,
        project=project,
        session_ref=session_ref,
        source_revision=source_revision,
        source_ref=source_ref,
        repo_roots=tuple(str(root) for root in repo_roots),
    )

    transcript_turns: list[TranscriptTurn] = []
    turn_handle_by_provider_id: dict[str, str] = {}
    turn_handle_by_index: dict[int, str] = {}
    calls: list[_Call] = []
    results: list[_Result] = []
    started_at: str | None = None
    ended_at: str | None = None

    for record_index, record in enumerate(records):
        if record.get("truncated") is True:
            ctx.omit("truncated_record", ordinal=record_index)
            continue
        payload = record.get("payload")
        if not isinstance(payload, Mapping):
            continue
        payload_type = str(payload.get("type") or "")
        observed_at, precision = normalize_utc_timestamp(record.get("timestamp") or payload.get("timestamp"))
        if observed_at and started_at is None:
            started_at = observed_at
        if observed_at:
            ended_at = observed_at

        if record.get("type") == "response_item" and payload_type == "message":
            role = _normalize_role(payload.get("role"))
            text = _coerce_text(payload.get("content"))
            if text and role in {"user", "assistant"}:
                turn_index = len(transcript_turns) + 1
                turn_hash = hash_payload(["rg-turn-v1", session_ref, source_revision, turn_index, role, hash_payload(text)])
                transcript_turns.append(
                    TranscriptTurn(
                        turn_id_hash=turn_hash,
                        session_id_hash=session_ref,
                        turn_index=turn_index,
                        role=role,
                        observed_at=observed_at or "",
                        redacted_text=text,
                    )
                )
                handle = f"turn:{turn_index}"
                turn_handle_by_index[turn_index] = handle
                provider_turn_id = str(payload.get("id") or "")
                if provider_turn_id:
                    turn_handle_by_provider_id[provider_turn_id] = handle
            continue

        if payload_type in {"function_call", "custom_tool_call"}:
            raw_key = str(payload.get("call_id") or "")
            tool_name = str(payload.get("name") or payload_type)
            tool_input: dict[str, Any] = {}
            arguments = payload.get("arguments")
            if isinstance(arguments, str):
                parsed = _structured_dict(arguments)
                tool_input = parsed
            elif isinstance(arguments, Mapping):
                tool_input = dict(arguments)
            if payload_type == "custom_tool_call":
                tool_input = {"input": payload.get("input") or ""}
            parent_turn = _codex_parent_turn(
                payload,
                turn_handle_by_index=turn_handle_by_index,
                turn_handle_by_provider_id=turn_handle_by_provider_id,
            )
            calls.append(
                _Call(
                    handle=f"call:rec:{record_index}:0",
                    order=(record_index, 0),
                    key=raw_key,
                    tool_name=tool_name,
                    tool_input=tool_input,
                    observed_at=observed_at,
                    precision=precision,
                    parent_turn=parent_turn,
                    slot=0,
                    payload=payload,
                )
            )
        elif payload_type in {"function_call_output", "custom_tool_call_output"}:
            raw_key = str(payload.get("call_id") or "")
            text_result = _coerce_text(payload.get("output"))
            structured = _structured_dict(payload.get("output"))
            results.append(
                _Result(
                    handle=f"result:rec:{record_index}:0",
                    order=(record_index, 0),
                    key=raw_key,
                    observed_at=observed_at,
                    precision=precision,
                    text=text_result,
                    is_error=bool(payload.get("is_error")),
                    exit_code=_exit_code(payload, text_result),
                    part=None,
                    final=None,
                    structured=structured,
                    payload=payload,
                    kind=str(payload_type),
                )
            )
        elif payload_type == "patch_apply_end":
            raw_key = str(payload.get("call_id") or "")
            success = bool(payload.get("success"))
            results.append(
                _Result(
                    handle=f"result:patch:{record_index}:0",
                    order=(record_index, 0),
                    key=raw_key,
                    observed_at=observed_at,
                    precision=precision,
                    text="",
                    is_error=not success,
                    exit_code=None,
                    part=None,
                    final=None,
                    structured={"success": success, "applied": success},
                    payload=payload,
                    kind="patch_apply_end",
                )
            )

    _session_node(
        ctx,
        started_at=started_at,
        ended_at=ended_at,
        precision=_precision_for(started_at, ended_at),
        source_status="source_locator_private_spool_only",
    )
    for turn in transcript_turns:
        turn_observed_at, turn_precision = normalize_utc_timestamp(turn.observed_at)
        _emit_turn(
            ctx,
            turn_index=turn.turn_index,
            role=turn.role,
            observed_at=turn_observed_at,
            precision=turn_precision,
        )
    _emit_chunks(ctx, _build_chunks(provider=provider, project=project, session_ref=session_ref, turns=transcript_turns))
    match = _match_calls_and_results(calls, results, provider=provider, max_pending=max_pending)
    ctx.omissions.extend(match.omissions)

    for call in calls:
        call_natural = serialize_natural_key("call", session_ref, source_revision, call.handle, call.slot)
        call_props = build_node_props(
            observed_at=call.observed_at,
            time_source="transcript",
            precision=call.precision,
            source_kind="transcript",
            provider=provider,
            source_ref=source_ref,
            source_revision=source_revision,
            extra={
                "tool_name": call.tool_name,
                "call_kind": "provider_call",
                "link_status": _call_link_status(match, call),
                "attributed_to_turn": call.parent_turn is not None,
            },
        )
        ctx.add_node(call.handle, "RgCall", call_natural, call_props)
        if call.parent_turn:
            ctx.add_edge(
                call.parent_turn,
                "RG_ISSUED",
                call.handle,
                rule_id="rg.issued.v1",
                extra={"slot": call.slot},
                observed_at=call.observed_at,
                precision=call.precision,
            )
        else:
            ctx.omit("unattributed_call", ordinal=call.slot)

    for result in results:
        result_natural = serialize_natural_key("result", session_ref, source_revision, result.handle, 0)
        result_props = build_node_props(
            observed_at=result.observed_at,
            time_source="transcript",
            precision=result.precision,
            source_kind="transcript",
            provider=provider,
            source_ref=source_ref,
            source_revision=source_revision,
            extra=_result_extra(result, result_kind=str(result.payload.get("type") or "output")),
        )
        ctx.add_node(result.handle, "RgResult", result_natural, result_props)

    call_by_handle = {call.handle: call for call in calls}
    for call_handle, matched in match.matches.items():
        call = call_by_handle[call_handle]
        for result in matched:
            ctx.add_edge(
                call.handle,
                "RG_RETURNED",
                result.handle,
                rule_id="rg.returned.v1",
                extra={"match_kind": "provider_key", "part": 0, "final": True},
                observed_at=result.observed_at,
                precision=result.precision,
            )
        _emit_pair_semantics(ctx, call=call, results=matched)

    return ctx.finalize(match.stats)


def _codex_parent_turn(
    payload: Mapping[str, Any],
    *,
    turn_handle_by_index: Mapping[int, str],
    turn_handle_by_provider_id: Mapping[str, str],
) -> str | None:
    parent_index = payload.get("parent_turn_index")
    if isinstance(parent_index, int) and not isinstance(parent_index, bool):
        handle = turn_handle_by_index.get(parent_index)
        if handle:
            return handle
    turn_id = str(payload.get("turn_id") or "")
    if turn_id:
        return turn_handle_by_provider_id.get(turn_id)
    return None


# --- ParsedTranscript extraction -------------------------------------------


def extract_parsed_transcript_events(
    source: ParsedTranscript,
    *,
    project: str,
    version_key: str,
    source_locator_hash: str,
    source_revision: str,
    repo_roots: Sequence[str] = (),
    chunks: Sequence[Any] | None = None,
    structured_annotations: Mapping[str, Any] | None = None,
    max_pending: int = 256,
) -> SessionEvents:
    """Preserve a parsed transcript plus optional chunks and annotations."""

    require_non_empty(project, "project")
    require_sha256(version_key, "version_key")
    if not isinstance(source, ParsedTranscript):
        raise RelationshipGraphValidationError("parsed source must be a ParsedTranscript")
    provider = canonicalize_provider(source.session.provider) or "unknown"
    session_ref = hash_payload(["rg-session-ref-v1", provider, source.session.session_id_hash])
    source_ref = source_locator_hash or session_ref
    ctx = _EmitContext(
        provider=provider,
        project=project,
        session_ref=session_ref,
        source_revision=source_revision,
        source_ref=source_ref,
        repo_roots=tuple(str(root) for root in repo_roots),
    )
    annotations = dict(structured_annotations or {})

    # Turn index integrity: duplicates are isolated, gaps and branch splits are
    # recorded so NEXT_TURN is never fabricated across them.
    seen_indices: dict[int, str] = {}
    valid_turns: list[TranscriptTurn] = []
    branches = annotations.get("branches") if isinstance(annotations.get("branches"), Mapping) else {}
    branch_by_index: dict[int, str] = {}
    for turn in sorted(source.turns, key=lambda item: item.turn_index):
        if turn.turn_index in seen_indices:
            ctx.omit("duplicate_turn_index", ordinal=turn.turn_index)
            continue
        seen_indices[turn.turn_index] = turn.turn_id_hash
        branch = str(branches.get(turn.turn_index) or branches.get(str(turn.turn_index)) or "")
        branch_by_index[turn.turn_index] = branch
        valid_turns.append(turn)
    ordered_indices = [turn.turn_index for turn in valid_turns]
    for previous, current in zip(ordered_indices, ordered_indices[1:]):
        if current != previous + 1:
            ctx.omit("turn_index_gap", ordinal=current)
        elif branch_by_index.get(current) != branch_by_index.get(previous):
            ctx.omit("turn_branch_split", ordinal=current)

    session_started_at, started_precision = normalize_utc_timestamp(source.session.started_at)
    session_ended_at, ended_precision = normalize_utc_timestamp(source.session.ended_at)
    session_precision = (
        started_precision if started_precision == ended_precision else "partial"
    )
    _session_node(
        ctx,
        started_at=session_started_at,
        ended_at=session_ended_at,
        precision=session_precision,
        source_status=source.session.source_status,
    )
    turn_handle_by_hash: dict[str, str] = {}
    for turn in valid_turns:
        observed_at, precision = normalize_utc_timestamp(turn.observed_at)
        handle = _emit_turn(
            ctx,
            turn_index=turn.turn_index,
            role=turn.role,
            observed_at=observed_at,
            precision=precision,
            branch_id=branch_by_index.get(turn.turn_index, ""),
        )
        turn_handle_by_hash[turn.turn_id_hash] = handle
    if chunks is not None:
        _emit_chunks(ctx, list(chunks))
    else:
        _emit_chunks(ctx, _build_chunks(provider=provider, project=project, session_ref=session_ref, turns=valid_turns))

    # Provider tool events become Call nodes with an explicit turn parent.
    streaming = annotations.get("streaming") if isinstance(annotations.get("streaming"), Mapping) else {}
    for event in source.tool_events:
        if not isinstance(event, TranscriptToolEvent):
            continue
        parent = turn_handle_by_hash.get(event.turn_id_hash)
        handle = f"call:event:{event.event_index}"
        natural_key = serialize_natural_key("call", session_ref, source_revision, handle, 0)
        marker = streaming.get(str(event.event_index)) or streaming.get(event.event_index) or {}
        part = marker.get("part") if isinstance(marker, Mapping) else None
        final = marker.get("final") if isinstance(marker, Mapping) else None
        if (part is None or not isinstance(final, bool)) and marker:
            ctx.omit("streaming_result_missing_marker", ordinal=event.event_index)
        props = build_node_props(
            observed_at=None,
            time_source="transcript",
            precision="unknown",
            source_kind="transcript",
            provider=provider,
            source_ref=source_ref,
            source_revision=source_revision,
            ordinal=event.event_index,
            extra={"tool_name": event.tool_name, "call_kind": event.event_type},
        )
        ctx.add_node(handle, "RgCall", natural_key, props)
        if parent:
            ctx.add_edge(
                parent,
                "RG_ISSUED",
                handle,
                rule_id="rg.issued.v1",
                extra={"slot": event.event_index},
                observed_at=None,
                precision="unknown",
            )
        else:
            ctx.omit("unattributed_call", ordinal=event.event_index)

    _emit_structured_annotations(ctx, annotations)
    return ctx.finalize(KeyCoverageStats())


# --- structured annotations -------------------------------------------------


def _annotation_items(annotations: Mapping[str, Any], key: str) -> list[dict[str, Any]]:
    value = annotations.get(key)
    if not isinstance(value, (list, tuple)):
        return []
    return [dict(item) for item in value if isinstance(item, Mapping)]


def _resolve_ref(ctx: _EmitContext, target_ref: Any) -> str | None:
    text = str(target_ref or "")
    if not text:
        return None
    if text in ctx.labels:
        return text
    candidates = ctx.ref_index.get(text) or []
    unique = sorted(set(candidates))
    if len(unique) == 1:
        return unique[0]
    return None


def _emit_structured_annotations(ctx: _EmitContext, annotations: Mapping[str, Any]) -> None:
    for position, item in enumerate(_annotation_items(annotations, "modules")):
        ctx.ensure_shared("module", str(item.get("key") or item.get("ref") or position))
    for position, item in enumerate(_annotation_items(annotations, "features")):
        ctx.ensure_shared("feature", str(item.get("key") or item.get("ref") or position))
    for position, item in enumerate(_annotation_items(annotations, "entities")):
        ctx.ensure_shared("entity", f"{item.get('kind', 'entity')}:{item.get('key') or item.get('ref') or position}")

    decision_handles: dict[str, str] = {}
    for position, item in enumerate(_annotation_items(annotations, "decisions")):
        ref = str(item.get("ref") or item.get("decision_ref") or position)
        handle = f"decision:{ref}"
        natural_key = serialize_natural_key("decision", ctx.session_ref, ctx.source_revision, ref)
        props = build_node_props(
            observed_at=None,
            time_source="annotation",
            precision="unknown",
            source_kind="structured_annotation",
            provider=ctx.provider,
            source_ref=ctx.source_ref,
            source_revision=ctx.source_revision,
            ordinal=position,
            extra={"decision_ref": hash_payload(["rg-decision-ref-v1", ref]), "status": str(item.get("status") or "recorded")},
        )
        ctx.add_node(handle, "RgDecision", natural_key, props, refs=(ref,))
        decision_handles[ref] = handle
        for citation in item.get("citations") or ():
            ctx.citations.append(
                CitationMeta(
                    from_handle=handle,
                    target_ref=str(citation),
                    reference_kind="decision_citation",
                    evidence=_evidence("rg.cites.v1", handle, citation),
                    ordinal=position,
                )
            )

    fact_handles: dict[str, str] = {}
    for position, item in enumerate(_annotation_items(annotations, "facts")):
        ref = str(item.get("ref") or item.get("fact_ref") or position)
        handle = f"fact:{ref}"
        natural_key = serialize_natural_key("fact", ctx.session_ref, ctx.source_revision, ref)
        props = build_node_props(
            observed_at=None,
            time_source="annotation",
            precision="unknown",
            source_kind="structured_annotation",
            provider=ctx.provider,
            source_ref=ctx.source_ref,
            source_revision=ctx.source_revision,
            ordinal=position,
            extra={
                "fact_ref": hash_payload(["rg-fact-ref-v1", ref]),
                "predicate_class": str(item.get("predicate_class") or "statement"),
                "assertion_status": str(item.get("assertion_status") or "asserted"),
            },
        )
        ctx.add_node(handle, "RgFact", natural_key, props, refs=(ref,))
        fact_handles[ref] = handle
        for citation in item.get("citations") or ():
            ctx.citations.append(
                CitationMeta(
                    from_handle=handle,
                    target_ref=str(citation),
                    reference_kind="fact_citation",
                    evidence=_evidence("rg.cites.v1", handle, citation),
                    ordinal=position,
                )
            )

    for position, item in enumerate(_annotation_items(annotations, "citations")):
        from_ref = str(item.get("from") or "")
        from_handle = decision_handles.get(from_ref) or fact_handles.get(from_ref) or _resolve_ref(ctx, from_ref)
        if from_handle is None or ctx.labels.get(from_handle) not in {"RgDecision", "RgFact"}:
            ctx.omit("unresolved_citation", ordinal=position)
            continue
        raw_target = str(item.get("target") or "")
        target_handle = _resolve_ref(ctx, raw_target)
        if target_handle is None and raw_target:
            # A file reference may resolve through path normalization even
            # before any other annotation mentioned it.
            if "/" in raw_target or raw_target.endswith(
                (".py", ".java", ".ts", ".tsx", ".js", ".go", ".rs", ".md", ".json", ".sql")
            ):
                target_handle = ctx.ensure_file(raw_target, ordinal=position)
        ctx.citations.append(
            CitationMeta(
                from_handle=from_handle,
                target_ref=target_handle or raw_target,
                reference_kind=str(item.get("reference_kind") or "explicit"),
                evidence=_evidence("rg.cites.v1", from_handle, raw_target, position),
                ordinal=position,
            )
        )

    for position, item in enumerate(_annotation_items(annotations, "mentions")):
        source_ref = str(item.get("source") or "")
        source_handle = _resolve_ref(ctx, source_ref)
        kind = str(item.get("entity_kind") or "entity")
        target_value = str(item.get("target") or item.get("key") or "")
        target_handle = _resolve_ref(ctx, target_value)
        if target_handle is None:
            if kind == "file":
                target_handle = ctx.ensure_file(target_value, ordinal=position)
            elif kind in {"module", "feature", "entity"}:
                target_handle = ctx.ensure_shared(kind, target_value, ordinal=position)
        if source_handle is None or target_handle is None:
            ctx.omit("ambiguous_mention", ordinal=position)
            continue
        ctx.mentions.append(
            MentionMeta(
                source_handles=(source_handle,),
                target_handle=target_handle,
                entity_kind=kind,
                match_kind=str(item.get("match_kind") or "explicit"),
                evidence=_evidence("rg.mentions.v1", source_handle, target_handle, position),
                ordinal=position,
            )
        )


# --- unified entry point ----------------------------------------------------


def extract_phase1_relationship_graph(
    provider: str,
    source: Any,
    *,
    project: str,
    version_key: str,
    source_locator_hash: str,
    source_revision: str,
    repo_roots: Sequence[str] = (),
    chunks: Sequence[Any] | None = None,
    structured_annotations: Mapping[str, Any] | None = None,
    max_pending: int = 256,
) -> Any:
    """Extract one session's Phase 1 graph and validate it through the builder."""

    require_non_empty(project, "project")
    require_sha256(version_key, "version_key")
    token = canonicalize_provider(provider)
    common = {
        "project": project,
        "version_key": version_key,
        "source_locator_hash": source_locator_hash,
        "source_revision": source_revision,
        "repo_roots": repo_roots,
        "max_pending": max_pending,
    }
    if token == "claude":
        events = extract_claude_session_events(source, **common)
    elif token == "codex":
        events = extract_codex_session_events(source, **common)
    elif token in {"parsed", "transcript", "parsed_transcript"} or isinstance(source, ParsedTranscript):
        if not isinstance(source, ParsedTranscript):
            raise RelationshipGraphValidationError("parsed provider requires a ParsedTranscript source")
        events = extract_parsed_transcript_events(
            source,
            chunks=chunks,
            structured_annotations=structured_annotations,
            **common,
        )
    else:
        raise RelationshipGraphValidationError("unsupported provider")

    from .builder import build_session_graph

    return build_session_graph(events, project=project, version_key=version_key)
