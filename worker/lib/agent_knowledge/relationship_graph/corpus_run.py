"""원장 메타데이터에서 관계 그래프 코퍼스를 결정적으로 투영한다."""

from __future__ import annotations

import argparse
from collections.abc import Callable, Mapping, Sequence
from contextlib import nullcontext
from dataclasses import dataclass, field
from itertools import groupby
import json
import os
from pathlib import Path
import re
import tempfile
from typing import Any

import psycopg
from psycopg.rows import dict_row
from psycopg import IsolationLevel

from ..couchdb_source.couchdb_http_store import (
    DEFAULT_COUCHDB_DB,
    CouchDBHttpSourceStore,
    basic_auth_header,
)
from ..llm_brain_core.pi_compact.pg_pi_store import PgPiStore
from ..postgres_store.pg_graph_store import PgGraphStore
from ..project_scope import infer_project_scope_kind
from ..public_safe_util import SHA256_RE, hash_payload
from ..session_memory.transcript_model import (
    TranscriptSession,
    TranscriptToolEvent,
    TranscriptTurn,
    canonicalize_project,
    canonicalize_provider,
)
from ..session_memory.transcript_parsers import ParsedTranscript
from .corpus_couchdb import CouchDBCorpusLedger
from .corpus_sql import (
    LOCK_WRITER,
    SELECT_CHUNKS,
    SELECT_COMMITTED,
    SELECT_SESSIONS,
    SELECT_TOOL_EVENTS,
    SELECT_TURNS,
)
from .parser_bridge import extract_phase1_relationship_graph
from .phase2 import (
    PHASE2_OMISSION_REASON_CODES,
    Phase2SessionInput,
    ProjectScope,
    RG_PHASE2_DICT_VERSION,
    RG_PHASE2_NORMALIZER_VERSION,
    build_phase2_relationship_graph,
)
from .schema import OMISSION_REASON_CODES, compute_relationship_version_key

_PROJECT_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,159}")
_SAFE_REASON_RE = re.compile(r"[a-z][a-z0-9_]{0,95}\Z")

_REASON_PHASE1_EXTRACT = "phase1_extract"
_REASON_PHASE1_WRITE = "phase1_write"
_REASON_PHASE2_BUILD = "phase2_build"
_REASON_PHASE2_WRITE = "phase2_write"
_REASON_PHASE2_INCOMPLETE = "phase2_incomplete_input"
_REASON_PHASE2_MARKER = "phase2_marker_inconsistent"
_REASON_UNAPPROVED_PROJECT = "unapproved_project"
_REASON_MISSING_STRUCTURE = "missing_structure"
_REASON_LOCK_UNAVAILABLE = "writer_lock_unavailable"
_REASON_FATAL = "fatal_error"
_REASON_INTERRUPTED = "interrupted"

_COUNTERS = (
    "selected",
    "processed",
    "last_processed",
    "succeeded",
    "failed",
    "excluded",
    "reused_sessions",
    "phase2_projects",
    "phase2_failed_projects",
    "phase2_reused_projects",
    "projected_nodes",
    "projected_edges",
    "nodes_added",
    "edges_added",
)


class CorpusRunFailure(RuntimeError):
    """상세 값 없이 마지막 집계 상태를 실어 보내는 코퍼스 실행 실패."""

    def __init__(self, result: dict[str, Any], reason: str = _REASON_FATAL) -> None:
        super().__init__(reason)
        self.result = _copy_result(result)
        self.reason = reason


class CorpusRunInterrupted(KeyboardInterrupt):
    """사용자 중단 시 마지막 집계 상태를 유지한다."""

    def __init__(self, result: dict[str, Any]) -> None:
        super().__init__()
        self.result = _copy_result(result)


@dataclass
class _SessionCandidate:
    ordinal: int
    row: dict[str, Any]
    turns: list[dict[str, Any]] = field(default_factory=list)
    events: list[dict[str, Any]] = field(default_factory=list)
    chunks: list[dict[str, Any]] = field(default_factory=list)
    revision: str = ""
    excluded_reason: str = ""
    failure_reason: str = ""
    partial_reasons: tuple[str, ...] = ()
    phase1: Any | None = None
    phase2_input: Phase2SessionInput | None = None
    reused: bool = False
    write_failed: bool = False
    blocked_reason: str = ""
    write_nodes: int = 0
    write_edges: int = 0

    @property
    def admitted(self) -> bool:
        return not self.excluded_reason

    @property
    def extracted(self) -> bool:
        return self.phase1 is not None and not self.failure_reason


def _initial_result(mode: str) -> dict[str, Any]:
    result: dict[str, Any] = {"mode": mode, "running": True, "complete": False}
    result.update({name: 0 for name in _COUNTERS})
    result["reasons"] = {}
    result["omissions"] = {}
    return result


def _copy_result(result: Mapping[str, Any]) -> dict[str, Any]:
    copied = dict(result)
    copied["reasons"] = dict(result.get("reasons", {}))
    copied["omissions"] = dict(result.get("omissions", {}))
    return copied


def _increment(mapping: dict[str, int], reason: str, amount: int = 1) -> None:
    mapping[reason] = mapping.get(reason, 0) + amount


def _valid_project_label(project: Any) -> bool:
    return bool(
        isinstance(project, str)
        and _PROJECT_RE.fullmatch(project)
        and infer_project_scope_kind(project) != "unscoped"
        and canonicalize_project(project) == project
    )


def _positive_int(value: Any, field_name: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{field_name} must be a positive integer")
    return value


def _rows(result: Any) -> list[dict[str, Any]]:
    return [dict(row) for row in result.fetchall()]


def _group_rows(rows: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        grouped.setdefault(str(row.get("session_id_hash") or ""), []).append(row)
    return grouped


def _fetch_structure_batch(
    ledger_conn: Any,
    rows: list[dict[str, Any]],
) -> dict[str, tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]]:
    session_ids = [row["session_id_hash"] for row in rows]
    turns = _rows(ledger_conn.execute(SELECT_TURNS, (session_ids,)))
    events = _rows(ledger_conn.execute(SELECT_TOOL_EVENTS, (session_ids,)))
    project = rows[0]["project"]
    providers = sorted({row["provider"] for row in rows})
    chunks = _rows(ledger_conn.execute(SELECT_CHUNKS, (project, providers, session_ids)))
    turns_by_session = _group_rows(turns)
    events_by_session = _group_rows(events)
    chunks_by_session = _group_rows(chunks)
    return {
        row["session_id_hash"]: (
            turns_by_session.get(row["session_id_hash"], []),
            events_by_session.get(row["session_id_hash"], []),
            chunks_by_session.get(row["session_id_hash"], []),
        )
        for row in rows
    }


def _structural_revision(row: dict[str, Any], turns: list[dict[str, Any]], events: list[dict[str, Any]], chunks: list[dict[str, Any]]) -> str:
    return hash_payload(["rg-ledger-structure-v1", dict(row), turns, events, chunks])


def _partial_reasons(candidate: _SessionCandidate) -> tuple[str, ...]:
    if not (candidate.turns or candidate.events or candidate.chunks):
        return ()
    reasons: list[str] = []
    if not candidate.turns:
        reasons.append("missing_turns")
    if not candidate.chunks:
        reasons.append("missing_chunks")
    if not candidate.events:
        reasons.append("missing_tool_events")
    else:
        reasons.append("result_keys_unavailable")
    return tuple(reasons)


def _candidate_input_error(candidate: _SessionCandidate, project: str) -> bool:
    row = candidate.row
    session_id_hash = row.get("session_id_hash")
    provider = row.get("provider")
    if not (isinstance(session_id_hash, str) and SHA256_RE.fullmatch(session_id_hash)):
        return True
    if not isinstance(provider, str) or not provider or canonicalize_provider(provider) != provider:
        return True
    if row.get("project") != project or canonicalize_project(str(row.get("project") or "")) != project:
        return True
    if not isinstance(row.get("started_at"), str):
        return True
    ordinals = [event.get("event_index") for event in candidate.events]
    if len(ordinals) != len(set(ordinals)):
        return True
    for chunk in candidate.chunks:
        if chunk.get("project") != project or chunk.get("provider") != provider:
            return True
    return False


def _extract_candidate(candidate: _SessionCandidate, *, project: str, version: str) -> None:
    if _candidate_input_error(candidate, project):
        candidate.failure_reason = _REASON_PHASE1_EXTRACT
        return
    row = candidate.row
    turns = candidate.turns
    events = candidate.events
    chunks = candidate.chunks
    try:
        candidate.revision = _structural_revision(row, turns, events, chunks)
        session = TranscriptSession(**row)
        parsed = ParsedTranscript(
            session,
            [TranscriptTurn(**turn, redacted_text="") for turn in turns],
            [
                TranscriptToolEvent(
                    **{key: value for key, value in event.items() if key != "session_id_hash"},
                    redacted_summary="",
                )
                for event in events
            ],
        )
        phase1 = extract_phase1_relationship_graph(
            "parsed",
            parsed,
            project=project,
            version_key=version,
            source_locator_hash=session.source_locator_hash,
            source_revision=candidate.revision,
            chunks=chunks,
        )
        candidate.phase1 = phase1
        candidate.phase2_input = Phase2SessionInput(phase1, candidate.revision)
    except Exception:  # noqa: BLE001 - 상세 입력값을 밖으로 내보내지 않는다
        candidate.phase1 = None
        candidate.phase2_input = None
        candidate.failure_reason = _REASON_PHASE1_EXTRACT


def _record_phase1_omissions(result: dict[str, Any], graph: Any) -> None:
    for record in graph.omissions:
        if record.reason_code in OMISSION_REASON_CODES:
            _increment(result["omissions"], record.reason_code)


def _record_phase2_omissions(result: dict[str, Any], graph: Any) -> None:
    for record in graph.omissions:
        if record.reason_code in PHASE2_OMISSION_REASON_CODES:
            _increment(result["omissions"], record.reason_code)


def _apply_session_outcome(result: dict[str, Any], candidate: _SessionCandidate) -> None:
    if candidate.excluded_reason:
        result["excluded"] += 1
        _increment(result["reasons"], candidate.excluded_reason)
    elif candidate.failure_reason or candidate.write_failed or candidate.blocked_reason:
        result["failed"] += 1
        _increment(
            result["reasons"],
            candidate.failure_reason or candidate.blocked_reason or _REASON_PHASE1_WRITE,
        )
    else:
        result["succeeded"] += 1
        if candidate.reused:
            result["reused_sessions"] += 1
        else:
            result["nodes_added"] += candidate.write_nodes
            result["edges_added"] += candidate.write_edges
    for reason in candidate.partial_reasons:
        _increment(result["reasons"], reason)
    result["processed"] += 1
    result["last_processed"] = candidate.ordinal


def _emit(progress: Callable[[dict[str, Any]], None] | None, result: dict[str, Any]) -> None:
    if progress is not None:
        progress(_copy_result(result))


def _load_committed(graph_conn: Any, project: str, version: str) -> dict[str, set[str] | bool]:
    with graph_conn.transaction():
        rows = _rows(graph_conn.execute(SELECT_COMMITTED, (project, version)))
    sessions = {str(row["node_id"]) for row in rows if row.get("label") == "RgSession"}
    marker = any(row.get("label") == "RgProject" for row in rows)
    return {"sessions": sessions, "marker": marker}


def _process_batch_dry(
    batch: list[_SessionCandidate],
    result: dict[str, Any],
) -> None:
    for candidate in batch:
        _apply_session_outcome(result, candidate)


def _process_batch_execute(
    batch: list[_SessionCandidate],
    result: dict[str, Any],
    *,
    graph_conn: Any,
    store: Any,
    committed_sessions: set[str],
    writes_enabled: bool = True,
) -> None:
    with graph_conn.transaction():
        for candidate in batch:
            candidate.write_nodes = 0
            candidate.write_edges = 0
            if candidate.excluded_reason or candidate.failure_reason:
                continue
            candidate.reused = candidate.phase1.session_node_id in committed_sessions
            if candidate.reused:
                continue
            if not writes_enabled:
                candidate.blocked_reason = _REASON_PHASE2_MARKER
                continue
            try:
                with graph_conn.transaction():
                    write_result = store.write_relationship_graph(candidate.phase1, conn=graph_conn)
            except Exception:  # noqa: BLE001 - 원시 예외 값은 출력하지 않는다
                candidate.write_failed = True
            else:
                candidate.write_nodes = int(getattr(write_result, "nodes_written", len(candidate.phase1.nodes)))
                candidate.write_edges = int(getattr(write_result, "edges_written", len(candidate.phase1.edges)))
    # 바깥 트랜잭션이 커밋된 뒤에만 관측 결과를 집계한다.
    for candidate in batch:
        _apply_session_outcome(result, candidate)


def _phase2_write_failed_signal() -> type[RuntimeError]:
    class Phase2WriteFailed(RuntimeError):
        pass

    return Phase2WriteFailed


def _build_and_write_phase2(
    candidates: list[_SessionCandidate],
    *,
    project: str,
    version: str,
    scope: ProjectScope,
    execute: bool,
    graph_conn: Any | None,
    store: Any | None,
    project_marker: bool,
    marker_inconsistent: bool,
    result: dict[str, Any],
) -> None:
    successful = [candidate for candidate in candidates if candidate.admitted]
    if not successful:
        return
    if marker_inconsistent:
        result["phase2_failed_projects"] += 1
        _increment(result["reasons"], _REASON_PHASE2_MARKER)
        return
    incomplete = any(
        candidate.failure_reason or candidate.write_failed or not candidate.extracted
        for candidate in successful
    )
    if incomplete:
        result["phase2_failed_projects"] += 1
        _increment(result["reasons"], _REASON_PHASE2_INCOMPLETE)
        return

    inputs = [candidate.phase2_input for candidate in successful]
    try:
        phase2 = build_phase2_relationship_graph(
            inputs,
            project=project,
            version_key=version,
            project_scope=scope,
        )
    except Exception:  # noqa: BLE001 - 입력값이나 예외 상세를 출력하지 않는다
        result["phase2_failed_projects"] += 1
        _increment(result["reasons"], _REASON_PHASE2_BUILD)
        return

    result["projected_nodes"] += len(phase2.nodes)
    result["projected_edges"] += len(phase2.edges)
    _record_phase2_omissions(result, phase2)

    if not execute:
        result["phase2_projects"] += 1
        return

    all_phase1_reused = all(candidate.reused for candidate in successful)
    if project_marker and all_phase1_reused:
        result["phase2_projects"] += 1
        result["phase2_reused_projects"] += 1
        return

    write_failed_type = _phase2_write_failed_signal()
    try:
        with graph_conn.transaction():
            try:
                write_result = store.write_phase2_relationship_graph(phase2, conn=graph_conn)
            except Exception as exc:  # noqa: BLE001 - 저장소 예외 상세는 감춘다
                raise write_failed_type() from exc
    except write_failed_type:
        result["phase2_failed_projects"] += 1
        _increment(result["reasons"], _REASON_PHASE2_WRITE)
        return
    except Exception as exc:
        raise CorpusRunFailure(result) from exc

    result["phase2_projects"] += 1
    if not project_marker:
        result["nodes_added"] += int(getattr(write_result, "nodes_written", len(phase2.nodes)))
        result["edges_added"] += int(getattr(write_result, "edges_written", len(phase2.edges)))


def _run_corpus_impl(
    ledger_conn: Any,
    result: dict[str, Any],
    *,
    graph_conn: Any | None,
    store: Any | None,
    project: str | None,
    limit: int | None,
    batch_size: int,
    progress: Callable[[dict[str, Any]], None] | None,
) -> dict[str, Any]:
    execute = graph_conn is not None
    if project is not None and not _valid_project_label(project):
        raise ValueError("project must be a canonical approved project label")

    selected = _rows(ledger_conn.execute(SELECT_SESSIONS, {"project": project, "limit": limit}))
    result["selected"] = len(selected)
    for raw_reason in getattr(ledger_conn, "corpus_exclusions", ()):
        reason = str(raw_reason)
        if not _SAFE_REASON_RE.fullmatch(reason):
            reason = "feed_exclusion_unclassified"
        result["selected"] += 1
        result["processed"] += 1
        result["excluded"] += 1
        _increment(result["reasons"], reason)
    _emit(progress, result)

    if execute:
        with graph_conn.transaction():
            acquired = bool(graph_conn.execute(LOCK_WRITER).fetchone()["acquired"])
        if not acquired:
            _increment(result["reasons"], _REASON_LOCK_UNAVAILABLE)
            raise CorpusRunFailure(result, _REASON_LOCK_UNAVAILABLE)

    ordinal = 0
    for raw_project, group_iter in groupby(selected, key=lambda row: row.get("project")):
        group_rows = [dict(row) for row in group_iter]
        candidates: list[_SessionCandidate] = []
        for row in group_rows:
            ordinal += 1
            candidates.append(_SessionCandidate(ordinal=ordinal, row=row))

        if not _valid_project_label(raw_project):
            for candidate in candidates:
                candidate.excluded_reason = _REASON_UNAPPROVED_PROJECT
            for start in range(0, len(candidates), batch_size):
                batch = candidates[start : start + batch_size]
                if execute:
                    _process_batch_execute(
                        batch,
                        result,
                        graph_conn=graph_conn,
                        store=store,
                        committed_sessions=set(),
                    )
                else:
                    _process_batch_dry(batch, result)
                _emit(progress, result)
            continue

        project_label = str(raw_project)
        for start in range(0, len(candidates), batch_size):
            batch = candidates[start : start + batch_size]
            structure = _fetch_structure_batch(ledger_conn, [candidate.row for candidate in batch])
            for candidate in batch:
                turns, events, chunks = structure[candidate.row["session_id_hash"]]
                candidate.turns = turns
                candidate.events = events
                candidate.chunks = chunks
                if not (turns or events or chunks):
                    candidate.excluded_reason = _REASON_MISSING_STRUCTURE
                else:
                    candidate.revision = _structural_revision(candidate.row, turns, events, chunks)
                    candidate.partial_reasons = _partial_reasons(candidate)

        admitted = [candidate for candidate in candidates if candidate.admitted]
        if not admitted:
            for start in range(0, len(candidates), batch_size):
                batch = candidates[start : start + batch_size]
                if execute:
                    _process_batch_execute(
                        batch,
                        result,
                        graph_conn=graph_conn,
                        store=store,
                        committed_sessions=set(),
                    )
                else:
                    _process_batch_dry(batch, result)
                _emit(progress, result)
            continue

        version = hash_payload(
            [
                "rg-ledger-corpus-generation-v1",
                compute_relationship_version_key(),
                RG_PHASE2_NORMALIZER_VERSION,
                RG_PHASE2_DICT_VERSION,
                project_label,
                [(candidate.row["session_id_hash"], candidate.revision) for candidate in admitted],
            ]
        )
        scope = ProjectScope(
            project_label,
            "operator_approved_alias",
            hash_payload(["rg-ledger-project-scope-v1", project_label]),
        )

        for candidate in admitted:
            _extract_candidate(candidate, project=project_label, version=version)
            if candidate.extracted:
                result["projected_nodes"] += len(candidate.phase1.nodes)
                result["projected_edges"] += len(candidate.phase1.edges)
                _record_phase1_omissions(result, candidate.phase1)

        committed_sessions: set[str] = set()
        project_marker = False
        marker_inconsistent = False
        if execute:
            committed = _load_committed(graph_conn, project_label, version)
            committed_sessions = committed["sessions"]  # type: ignore[assignment]
            project_marker = bool(committed["marker"])
            extractable_sessions = {
                candidate.phase1.session_node_id for candidate in admitted if candidate.extracted
            }
            marker_inconsistent = project_marker and not extractable_sessions <= committed_sessions

        for start in range(0, len(candidates), batch_size):
            batch = candidates[start : start + batch_size]
            if execute:
                try:
                    _process_batch_execute(
                        batch,
                        result,
                        graph_conn=graph_conn,
                        store=store,
                        committed_sessions=committed_sessions,
                        writes_enabled=not marker_inconsistent,
                    )
                except CorpusRunFailure:
                    raise
                except Exception as exc:
                    raise CorpusRunFailure(result) from exc
            else:
                _process_batch_dry(batch, result)
            _emit(progress, result)

        _build_and_write_phase2(
            candidates,
            project=project_label,
            version=version,
            scope=scope,
            execute=execute,
            graph_conn=graph_conn,
            store=store,
            project_marker=project_marker,
            marker_inconsistent=marker_inconsistent,
            result=result,
        )
        _emit(progress, result)

    return result


def run_corpus(
    ledger_conn: Any,
    *,
    graph_conn: Any | None = None,
    store: Any | None = None,
    project: str | None = None,
    limit: int | None = None,
    batch_size: int = 100,
    progress: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """원장 세션 메타데이터를 읽어 Phase 1/2 관계 그래프 코퍼스를 실행한다."""

    if (graph_conn is None) != (store is None):
        raise ValueError("graph_conn and store must be provided together")
    checked_limit = _positive_int(limit, "limit")
    if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    execute = graph_conn is not None
    result = _initial_result("execute" if execute else "dry_run")
    try:
        finished = _run_corpus_impl(
            ledger_conn,
            result,
            graph_conn=graph_conn,
            store=store,
            project=project,
            limit=checked_limit,
            batch_size=batch_size,
            progress=progress,
        )
        finished["running"] = False
        finished["complete"] = finished["failed"] == 0 and finished["phase2_failed_projects"] == 0
        _emit(progress, finished)
        return _copy_result(finished)
    except CorpusRunFailure as exc:
        result["running"] = False
        exc.result = _copy_result(result)
        raise
    except KeyboardInterrupt as exc:
        result["running"] = False
        raise CorpusRunInterrupted(result) from exc
    except Exception as exc:
        result["running"] = False
        raise CorpusRunFailure(result) from exc


def _json_text(payload: Mapping[str, Any]) -> str:
    return json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(",", ":"))


def _atomic_status_writer(path_value: str) -> Callable[[dict[str, Any]], None]:
    target = Path(path_value)
    parent = target.parent

    def write_status(state: dict[str, Any]) -> None:
        fd, temporary_name = tempfile.mkstemp(prefix=target.name + ".", suffix=".tmp", dir=parent)
        temporary = Path(temporary_name)
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(_json_text(state))
                handle.write("\n")
            os.replace(temporary, target)
        except BaseException:
            try:
                temporary.unlink(missing_ok=True)
            finally:
                raise

    return write_status


class _InvalidArguments(Exception):
    pass


class _SafeArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> None:  # noqa: ARG002 - 원시 인자/메시지 echo 금지
        raise _InvalidArguments()


def _positive_cli_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("invalid") from exc
    if parsed <= 0:
        raise argparse.ArgumentTypeError("invalid")
    return parsed


def _parser() -> argparse.ArgumentParser:
    parser = _SafeArgumentParser(
        prog="python -m agent_knowledge.relationship_graph.corpus_run",
        description="원장 메타데이터만 사용해 관계 그래프 코퍼스를 점검하거나 PostgreSQL 그래프에 투영한다.",
        add_help=False,
    )
    parser.add_argument("-h", "--help", action="help", help="이 도움말을 출력하고 종료한다.")
    parser.add_argument(
        "--source",
        type=str.lower,
        choices=("pg", "couchdb"),
        default="pg",
        help="입력 소스: pg 원장 또는 CouchDB 트랜스크립트 코퍼스.",
    )
    parser.add_argument(
        "--couchdb-url",
        default=os.environ.get("COUCHDB_URL", ""),
        help="CouchDB 루트 URL(COUCHDB_URL 환경변수 허용).",
    )
    parser.add_argument(
        "--couchdb-db",
        default=os.environ.get("COUCHDB_DB", DEFAULT_COUCHDB_DB),
        help="CouchDB 데이터베이스(COUCHDB_DB 환경변수 허용).",
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dry-run", action="store_true", help="그래프 DB를 열지 않고 추출과 집계만 수행한다.")
    mode.add_argument("--execute", action="store_true", help="PostgreSQL 그래프에 Phase 1/2 투영을 커밋한다.")
    parser.add_argument("--project", help="정확히 일치하는 정규 프로젝트 slug만 선택한다.")
    parser.add_argument("--limit", type=_positive_cli_int, help="검증용 결정적 선두 부분집합 크기(페이지가 아니다).")
    parser.add_argument("--batch-size", type=_positive_cli_int, default=100, help="세션 쓰기/구조 조회 배치 크기.")
    parser.add_argument("--status-file", help="원자적으로 교체할 로컬 JSON 상태 파일.")
    return parser


def _invalid_result() -> dict[str, Any]:
    result = _initial_result("invalid")
    result["running"] = False
    result["reasons"] = {"invalid_arguments": 1}
    return result


def _failure_result(result: dict[str, Any] | None, reason: str) -> dict[str, Any]:
    payload = _copy_result(result) if result is not None else _initial_result("unknown")
    payload["running"] = False
    payload["complete"] = False
    _increment(payload["reasons"], reason)
    return payload


def _environment() -> tuple[str | None, str | None]:
    ledger_dsn = os.environ.get("NEURON_LEDGER_PG_DSN")
    graph_dsn = os.environ.get("NEURON_LBRAIN_PGVECTOR_DSN") or os.environ.get("LLM_BRAIN_PGVECTOR_DSN")
    return ledger_dsn, graph_dsn


def main(argv: Sequence[str] | None = None) -> int:
    """환경변수 DSN만 사용하는 코퍼스 실행 CLI."""

    try:
        args = _parser().parse_args(argv)
    except _InvalidArguments:
        print(_json_text(_invalid_result()))
        return 2

    if args.project is not None and not _valid_project_label(args.project):
        print(_json_text(_invalid_result()))
        return 2

    ledger_dsn, graph_dsn = _environment()
    if args.execute and not graph_dsn:
        result = _initial_result("execute")
        result["running"] = False
        result["reasons"] = {"missing_environment": 1}
        print(_json_text(result))
        return 2

    if args.source == "couchdb":
        if not str(args.couchdb_url or "").strip():
            result = _initial_result("execute" if args.execute else "dry_run")
            result["running"] = False
            result["reasons"] = {"missing_environment": 1}
            print(_json_text(result))
            return 2
    elif not ledger_dsn:
        result = _initial_result("dry_run")
        result["running"] = False
        result["reasons"] = {"missing_environment": 1}
        print(_json_text(result))
        return 2

    progress = _atomic_status_writer(args.status_file) if args.status_file else None
    try:
        if args.source == "couchdb":
            couchdb_user = os.environ.get("COUCHDB_USER", "")
            couchdb_password = os.environ.get("COUCHDB_PASSWORD", "")
            couchdb_store = CouchDBHttpSourceStore(
                base_url=str(args.couchdb_url).strip(),
                db=str(args.couchdb_db or DEFAULT_COUCHDB_DB),
                auth_header=(
                    basic_auth_header(user=couchdb_user, password=couchdb_password)
                    if couchdb_user and couchdb_password
                    else ""
                ),
            )
            ledger_context: Any = nullcontext(
                CouchDBCorpusLedger(
                    couchdb_store,
                    project=args.project,
                    limit=args.limit,
                )
            )
        else:
            ledger_context = psycopg.connect(
                ledger_dsn, row_factory=dict_row, connect_timeout=5
            )
        with ledger_context as ledger_conn:
            if args.source == "pg":
                ledger_conn.read_only = True
                ledger_conn.isolation_level = IsolationLevel.REPEATABLE_READ
            if args.dry_run:
                result = run_corpus(
                    ledger_conn,
                    project=args.project,
                    limit=args.limit,
                    batch_size=args.batch_size,
                    progress=progress,
                )
            else:
                with psycopg.connect(graph_dsn, row_factory=dict_row, connect_timeout=5) as graph_conn:
                    store = PgPiStore(graph=PgGraphStore(connection=graph_conn))
                    result = run_corpus(
                        ledger_conn,
                        graph_conn=graph_conn,
                        store=store,
                        project=args.project,
                        limit=args.limit,
                        batch_size=args.batch_size,
                        progress=progress,
                    )
    except CorpusRunInterrupted as exc:
        print(_json_text(_failure_result(exc.result, _REASON_INTERRUPTED)))
        return 130
    except CorpusRunFailure as exc:
        print(_json_text(_failure_result(exc.result, _REASON_FATAL)))
        return 1
    except KeyboardInterrupt:
        print(_json_text(_failure_result(None, _REASON_INTERRUPTED)))
        return 130
    except Exception:  # noqa: BLE001 - DSN, 경로, 예외 상세를 출력하지 않는다
        print(_json_text(_failure_result(None, _REASON_FATAL)))
        return 1

    print(_json_text(result))
    return 0 if result.get("complete") else 1


if __name__ == "__main__":
    raise SystemExit(main())
