"""Synthetic unit and contract tests for PR1 backfill tooling and safety gates."""

from __future__ import annotations

import json
import hashlib
import os
import stat
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, unquote, urlparse

import pytest

from agent_knowledge.couchdb_source import backfill_control as bc
from agent_knowledge.couchdb_source import document_model as dm
from agent_knowledge.couchdb_source import migration_cli as cli
from agent_knowledge.couchdb_source.couchdb_http_store import (
    CouchDBError,
    CouchDBHttpSourceStore,
)
from agent_knowledge.couchdb_source.historical_import import (
    ImportStatus,
    SourceLocator,
    import_historical_source,
    plan_historical_source,
)
from agent_knowledge.couchdb_source.source_revision import (
    SourceRevisionResolutionError,
    activate_source_revision,
)
from agent_knowledge.couchdb_source.source_store import (
    CouchDBSourceStore,
    InMemoryCouchDBSourceStore,
    SourceStoreConflict,
    StoredRevision,
)
from agent_knowledge.session_memory.native_memory_sync_approval import (
    TRANSCRIPT_MIGRATION_APPROVAL_SCHEMA_VERSION,
    ApprovalError,
    validate_memory_enqueue_approval,
    validate_transcript_migration_approval,
)
from agent_knowledge.session_memory.transcript_model import (
    TranscriptChunk,
    TranscriptSession,
)


_BACKFILL_STATE_DIR: Path | None = None


@pytest.fixture(autouse=True)
def _isolated_backfill_state(tmp_path_factory):
    global _BACKFILL_STATE_DIR
    fake_home = tmp_path_factory.mktemp("backfill-home")
    os.chmod(fake_home, 0o700)
    _BACKFILL_STATE_DIR = fake_home / ".local" / "state" / "neuron-backfill"
    original_getpwuid = bc.pwd.getpwuid
    bc.pwd.getpwuid = lambda _uid: SimpleNamespace(pw_dir=str(fake_home))
    try:
        yield
    finally:
        bc.pwd.getpwuid = original_getpwuid




@dataclass(frozen=True)
class _FakeHttpResponse:
    status_code: int
    body: bytes
    headers: dict[str, str]


class _FakeCouchTransport:
    """Minimal CouchDB HTTP fake supporting tombstones, db info, _find, PUT, DELETE."""

    def __init__(self, *, db_name: str = "transcript_source", start_time: str = "1700000000000000") -> None:
        self.db_name = db_name
        self.start_time = start_time
        self.docs: dict[str, dict] = {}
        self.deleted_revs: dict[str, str] = {}
        self.seq = 0

    @staticmethod
    def _next_rev(current: str) -> str:
        if current and "-" in current:
            gen = int(current.split("-", 1)[0]) + 1
        else:
            gen = 1
        return f"{gen}-synthrev{gen:04d}"

    def _json_resp(self, status: int, payload: object) -> _FakeHttpResponse:
        return _FakeHttpResponse(
            status_code=status,
            body=json.dumps(payload, separators=(",", ":"), ensure_ascii=True).encode("utf-8"),
            headers={"content-type": "application/json"},
        )

    def put_raw(self, doc: dict) -> str:
        doc_id = str(doc["_id"])
        rev = self._next_rev("")
        stored = dict(doc)
        stored["_rev"] = rev
        self.docs[doc_id] = stored
        self.deleted_revs.pop(doc_id, None)
        self.seq += 1
        return rev

    def mark_tombstone(self, doc_id: str, rev: str = "2-deleted0001") -> None:
        self.docs.pop(doc_id, None)
        self.deleted_revs[doc_id] = rev

    def __call__(self, method: str, url: str, headers: dict, body: bytes, **_kwargs) -> _FakeHttpResponse:
        parsed = urlparse(url)
        parts = [p for p in parsed.path.split("/") if p]
        if not parts or parts[0] != self.db_name:
            return self._json_resp(404, {"error": "not_found"})

        if method == "GET" and len(parts) == 1:
            return self._json_resp(
                200,
                {
                    "db_name": self.db_name,
                    "instance_start_time": self.start_time,
                    "update_seq": f"{self.seq}-synthseq",
                    "doc_count": len(self.docs),
                },
            )

        if method == "POST" and parts[1:] == ["_all_docs"]:
            req = json.loads(body.decode("utf-8"))
            rows = []
            for key in req.get("keys") or []:
                if key in self.docs:
                    doc = self.docs[key]
                    rows.append({"id": key, "key": key, "value": {"rev": doc["_rev"]}})
                elif key in self.deleted_revs:
                    rows.append(
                        {
                            "id": key,
                            "key": key,
                            "value": {"rev": self.deleted_revs[key], "deleted": True},
                        }
                    )
                else:
                    rows.append({"key": key, "error": "not_found"})
            return self._json_resp(200, {"total_rows": len(self.docs), "rows": rows})

        if method == "POST" and parts[1:] == ["_find"]:
            req = json.loads(body.decode("utf-8"))
            selector = req.get("selector") or {}
            fields = req.get("fields") or []
            matched = [
                dict(doc)
                for doc in sorted(self.docs.values(), key=lambda d: str(d.get("_id") or ""))
                if all(doc.get(k) == v for k, v in selector.items())
            ]
            if fields:
                matched = [{f: d.get(f) for f in fields if f in d} for d in matched]
            return self._json_resp(200, {"docs": matched, "bookmark": ""})

        doc_id = unquote(parts[1])
        if method == "GET":
            doc = self.docs.get(doc_id)
            if doc is None:
                return self._json_resp(404, {"error": "not_found", "reason": "missing"})
            return self._json_resp(200, doc)

        if method == "PUT":
            payload = json.loads(body.decode("utf-8"))
            existing = self.docs.get(doc_id)
            incoming_rev = str(payload.get("_rev") or "")
            if existing is not None and existing.get("_rev") != incoming_rev:
                return self._json_resp(409, {"error": "conflict"})
            if existing is None and incoming_rev:
                return self._json_resp(409, {"error": "conflict"})
            new_rev = self._next_rev(existing["_rev"] if existing else self.deleted_revs.get(doc_id, ""))
            stored = dict(payload)
            stored["_id"] = doc_id
            stored["_rev"] = new_rev
            self.docs[doc_id] = stored
            self.deleted_revs.pop(doc_id, None)
            self.seq += 1
            return self._json_resp(201, {"ok": True, "id": doc_id, "rev": new_rev})

        if method == "DELETE":
            qs = parse_qs(parsed.query)
            req_rev = (qs.get("rev") or [""])[0]
            existing = self.docs.get(doc_id)
            if existing is None:
                return self._json_resp(404, {"error": "not_found"})
            if str(existing.get("_rev") or "") != req_rev:
                return self._json_resp(409, {"error": "conflict"})
            del_rev = self._next_rev(req_rev)
            self.docs.pop(doc_id, None)
            self.deleted_revs[doc_id] = del_rev
            self.seq += 1
            return self._json_resp(200, {"ok": True, "id": doc_id, "rev": del_rev})

        return self._json_resp(400, {"error": "unsupported_method"})


def _write_codex_jsonl(path: Path, session_tag: str, user_text: str = "Inspect synthetic module") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [
        json.dumps(
            {
                "type": "session_meta",
                "payload": {
                    "id": session_tag,
                    "timestamp": "2026-06-17T01:00:00Z",
                    "cwd": "/tmp/synth/alpha-service",
                },
            }
        ),
        json.dumps(
            {
                "type": "response_item",
                "payload": {
                    "type": "message",
                    "role": "user",
                    "content": [{"type": "input_text", "text": user_text}],
                },
            }
        ),
        json.dumps(
            {
                "type": "response_item",
                "payload": {
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": f"Ack for {session_tag}"}],
                },
            }
        ),
    ]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _write_gemini_json(path: Path, session_tag: str, include_session_id: bool = True) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload: dict[str, object] = {
        "startTime": "2026-06-17T02:00:00Z",
        "messages": [
            {
                "id": "m1",
                "timestamp": "2026-06-17T02:00:00Z",
                "type": "user",
                "content": f"Check synthetic item {session_tag}",
            },
            {
                "id": "m2",
                "timestamp": "2026-06-17T02:00:05Z",
                "type": "gemini",
                "content": f"Verified synthetic item {session_tag}",
            },
        ],
    }
    if include_session_id:
        payload["sessionId"] = session_tag
    path.write_text(json.dumps(payload), encoding="utf-8")


def _build_codex_manifest(
    tmp_path: Path,
    tags: tuple[str, ...],
    *,
    pre_classification: str = "NEW",
) -> tuple[Path, dict[str, Path], list[dict]]:
    codex_root = tmp_path / "codex_root"
    entries = []
    for idx, tag in enumerate(tags, start=1):
        rel = Path(f"{tag}.jsonl")
        full = codex_root / rel
        _write_codex_jsonl(full, tag)
        sid_hash = dm.build_session_id_hash("codex", tag)
        stat_info = full.stat()
        entries.append(
            {
                "entry_seq": idx,
                "provider": "codex",
                "session_id_hash": sid_hash,
                "canonical_locator_hash": dm.sha256_hash(str(full)),
                "pre_classification": pre_classification,
                "source_files": [
                    {
                        "root_alias": "codex",
                        "relative_path": rel.as_posix(),
                        "format": "jsonl",
                        "compression": "none",
                        "byte_size": int(stat_info.st_size),
                        "mtime_ns": int(stat_info.st_mtime_ns),
                        "raw_sha256": bc.compute_file_sha256(full),
                    }
                ],
                "project": "",
            }
        )
    payload = bc.build_target_manifest_payload(
        provider="codex",
        wave="pr1-test",
        root_aliases={"codex": "synthetic://codex_root"},
        entries=entries,
        created_at_utc="2026-06-17T00:00:00Z",
    )
    manifest_path = tmp_path / "target-manifest.json"
    manifest_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return manifest_path, {"codex": codex_root}, entries


def _write_v2_approval(
    path: Path,
    *,
    operation: str = cli.MIGRATION_CLI_OPERATION,
    argv: list[str],
    url: str = "http://127.0.0.1:15984",
    db_name: str = "transcript_source",
    instance_start_time: str = "in-memory-0",
    manifest_sha256: str,
    batch_id: str,
    max_sessions: int = 5,
    max_docs: int = 50,
    max_writes_per_sec: float = 20.0,
    concurrency: int = 1,
    expires_delta_sec: int = 3600,
    code_ref: str = "PR1-local-test",
    max_leak_blocked: int = 0,
    max_errors_threshold: int = 0,
    timeout_seconds: int = 60,
    concurrent_ack: bool = True,
    watch_policy: str = "paused",
) -> Path:
    expires = (datetime.now(timezone.utc) + timedelta(seconds=expires_delta_sec)).isoformat()
    payload = {
        "schema_version": TRANSCRIPT_MIGRATION_APPROVAL_SCHEMA_VERSION,
        "operation": operation,
        "operator_approval": {"approved": True, "operator": "atlas-test"},
        "redaction_required": True,
        "timeout_seconds": timeout_seconds,
        "expires_at_utc": expires,
        "code_change_approval_ref": code_ref,
        "command": {"argv": argv},
        "target": {
            "couchdb_url_fingerprint": dm.sha256_hash(url.rstrip("/")),
            "couchdb_db": db_name,
            "couchdb_db_instance_id": instance_start_time,
            "target_manifest_sha256": manifest_sha256,
            "batch_id": batch_id,
        },
        "limits": {
            "max_sessions": max_sessions,
            "max_docs": max_docs,
            "max_writes_per_sec": max_writes_per_sec,
            "concurrency": concurrency,
        },
        "abort_thresholds": {
            "max_errors": max_errors_threshold,
            "max_conflicts": 0,
            "max_leak_blocked": max_leak_blocked,
            "max_http_5xx": 1,
            "max_p95_latency_ms": 5000.0,
        },
        "concurrent_writer_control": {
            "acknowledged": concurrent_ack,
            "watch_policy": watch_policy,
            "ingress_overlap_checked": True,
        },
    }
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def _make_session_docs(provider: str, tag: str) -> tuple[str, dict, dict, dict]:
    sid = dm.build_session_id_hash(provider, tag)
    session_doc = dm.build_transcript_session_document(
        session=TranscriptSession(
            session_id_hash=sid,
            provider=provider,
            project="alpha",
            started_at="2026-06-17T01:00:00Z",
        )
    )
    chunk = TranscriptChunk.from_text(
        chunk_id="chunk_000",
        session_id_hash=sid,
        provider=provider,
        project="alpha",
        turn_start_index=0,
        turn_end_index=1,
        text=f"synthetic body for {tag}",
    )
    chunk_doc = dm.build_conversation_chunk_document(chunk=chunk)
    cov_doc = dm.build_coverage_manifest_document(
        session_id_hash=sid,
        provider=provider,
        project="alpha",
        conversation_chunk_count=1,
        tool_evidence_bundle_count=0,
        conversation_content_hashes=[chunk_doc["content_hash"]],
        tool_evidence_coverage_hashes=[],
    )
    return sid, session_doc, chunk_doc, cov_doc


# --- 1. Store contract tests (InMemory + Http) ---


def test_inmemory_store_identity_status_tombstone_and_delete_cas():
    store = InMemoryCouchDBSourceStore(
        db_name="synth_db",
        instance_start_time="start-99",
        base_url="http://127.0.0.1:15984/",
    )
    assert isinstance(store, CouchDBSourceStore)
    ident = store.get_db_identity()
    assert ident["db_name"] == "synth_db"
    assert ident["instance_start_time"] == "start-99"
    assert ident["db_instance_id"]
    assert ident["url_fingerprint"] == dm.sha256_hash("http://127.0.0.1:15984")

    sid, session_doc, chunk_doc, _ = _make_session_docs("codex", "synth-store-1")
    rev1 = store.put_if_absent(session_doc).rev
    store.put_if_absent(chunk_doc)

    status = store.get_many_status(
        [session_doc["_id"], chunk_doc["_id"], "transcript_session:missing"]
    )
    assert status[session_doc["_id"]] == {"status": "present", "rev": rev1}
    assert status["transcript_session:missing"] == {"status": "missing", "rev": ""}

    with pytest.raises(SourceStoreConflict):
        store.delete_if_revision(session_doc["_id"], expected_rev="")
    with pytest.raises(SourceStoreConflict):
        store.delete_if_revision(session_doc["_id"], expected_rev="1-wrong")

    assert store.delete_if_revision(session_doc["_id"], expected_rev=rev1) is True
    assert store.delete_if_revision(session_doc["_id"], expected_rev=rev1) is False

    status_after = store.get_many_status([session_doc["_id"]])
    assert status_after[session_doc["_id"]]["status"] == "deleted"
    assert status_after[session_doc["_id"]]["rev"] != ""


def test_http_store_identity_tombstones_and_delete_cas():
    fake = _FakeCouchTransport(db_name="transcript_source", start_time="1700000123")
    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984",
        db="transcript_source",
        transport=fake,
    )
    assert isinstance(store, CouchDBSourceStore)

    _, session_doc, chunk_doc, _ = _make_session_docs("codex", "synth-http-1")
    rev = store.put_if_absent(session_doc).rev
    chunk_rev = store.put_if_absent(chunk_doc).rev
    fake.mark_tombstone("transcript_session:tomb", rev="3-tomb0001")

    ident = store.get_db_identity()
    assert ident["db_name"] == "transcript_source"
    assert ident["instance_start_time"] == "1700000123"
    assert ident["url_fingerprint"] == dm.sha256_hash("http://couch.test:5984")

    status = store.get_many_status(
        [session_doc["_id"], "transcript_session:tomb", "transcript_session:absent"]
    )
    assert status[session_doc["_id"]] == {"status": "present", "rev": rev}
    assert status["transcript_session:tomb"] == {"status": "deleted", "rev": "3-tomb0001"}
    assert status["transcript_session:absent"] == {"status": "missing", "rev": ""}

    with pytest.raises(SourceStoreConflict):
        store.delete_if_revision(chunk_doc["_id"], expected_rev="99-stale")
    assert store.delete_if_revision(chunk_doc["_id"], expected_rev=chunk_rev) is True
    assert store.get_many_status([chunk_doc["_id"]])[chunk_doc["_id"]]["status"] == "deleted"


# --- 2. Historical import partial failure tracking ---


def test_strict_import_midwrite_conflict_returns_partial_write_aborted(tmp_path):
    raw_file = tmp_path / "synth-partial.jsonl"
    _write_codex_jsonl(raw_file, "synth-partial-01")
    locator = cli.build_source_locator("codex", raw_file)

    inner = InMemoryCouchDBSourceStore()

    class _MidFailStore:
        def __init__(self, wrapped):
            self._wrapped = wrapped
            self.chunk_calls = 0

        def get(self, doc_id):
            return self._wrapped.get(doc_id)

        def get_many(self, doc_ids):
            return self._wrapped.get_many(doc_ids)

        def find_by_session(self, *, session_id_hash, doc_type=None, fields=None):
            return self._wrapped.find_by_session(
                session_id_hash=session_id_hash, doc_type=doc_type, fields=fields
            )

        def put(self, document):
            return self._wrapped.put(document)

        def put_if_absent(self, document):
            if document.get("doc_type") == dm.SourceDocType.CONVERSATION_CHUNK:
                self.chunk_calls += 1
                raise SourceStoreConflict("simulated mid-write chunk collision")
            return self._wrapped.put_if_absent(document)

    proxy_store = _MidFailStore(inner)
    result = import_historical_source(
        locator=locator,
        store=proxy_store,
        strict_put_if_absent=True,
    )
    assert result.status == ImportStatus.PARTIAL_WRITE_ABORTED
    assert result.write_started is True
    assert result.failed_stage == "chunk"
    assert len(result.written_revisions) == 1
    doc_id, doc_type, created_rev = result.written_revisions[0]
    assert doc_type == dm.SourceDocType.TRANSCRIPT_SESSION
    assert doc_id.startswith("transcript_session:")
    assert created_rev != ""

    # Precheck conflict before any write stays SOURCE_STORE_CONFLICT with write_started=False
    precheck_store = InMemoryCouchDBSourceStore()
    precheck_store.put_if_absent(inner.get(doc_id))
    precheck_res = import_historical_source(
        locator=locator,
        store=precheck_store,
        strict_put_if_absent=True,
    )
    assert precheck_res.status == ImportStatus.SOURCE_STORE_CONFLICT
    assert precheck_res.write_started is False
    assert precheck_res.written_revisions == ()


# --- 3. Approval v2 validation (and v1 invariance) ---


def test_v2_approval_validator_and_v1_invariance(tmp_path):
    manifest_sha = dm.sha256_hash("manifest-payload")
    argv = ["--target-manifest", "m.json", "--batch-id", "b001", "--live"]
    approval_path = _write_v2_approval(
        tmp_path / "approval-v2.json",
        argv=argv,
        manifest_sha256=manifest_sha,
        batch_id="b001",
    )

    validated = validate_transcript_migration_approval(
        approval_path,
        operation=cli.MIGRATION_CLI_OPERATION,
        command_argv=argv,
        couchdb_url_fingerprint=dm.sha256_hash("http://127.0.0.1:15984"),
        couchdb_db="transcript_source",
        couchdb_db_instance_id="in-memory-0",
        target_manifest_sha256=manifest_sha,
        batch_id="b001",
        requested_sessions=2,
        requested_max_docs=20,
        requested_writes_per_sec=10.0,
    )
    assert validated["schema_version"] == TRANSCRIPT_MIGRATION_APPROVAL_SCHEMA_VERSION

    # Wrong db_instance_id rejected
    with pytest.raises(ApprovalError, match="db_instance_id"):
        validate_transcript_migration_approval(
            approval_path,
            operation=cli.MIGRATION_CLI_OPERATION,
            command_argv=argv,
            couchdb_url_fingerprint=dm.sha256_hash("http://127.0.0.1:15984"),
            couchdb_db="transcript_source",
            couchdb_db_instance_id="different-instance",
            target_manifest_sha256=manifest_sha,
            batch_id="b001",
        )

    # Wrong manifest hash rejected
    with pytest.raises(ApprovalError, match="target_manifest_sha256"):
        validate_transcript_migration_approval(
            approval_path,
            operation=cli.MIGRATION_CLI_OPERATION,
            command_argv=argv,
            couchdb_url_fingerprint=dm.sha256_hash("http://127.0.0.1:15984"),
            couchdb_db="transcript_source",
            couchdb_db_instance_id="in-memory-0",
            target_manifest_sha256=dm.sha256_hash("other"),
            batch_id="b001",
        )

    # Disallowed concurrency, max_leak_blocked, bool threshold, expired UTC, missing code_ref
    for mutator, expected_err in (
        (lambda p: p.__setitem__("schema_version", "agent_knowledge_live_approval.v1"), "unsupported approval schema"),
        (
            lambda p: p.__setitem__("expires_at_utc", "2020-01-01T00:00:00+00:00"),
            "expired",
        ),
        (lambda p: p.__setitem__("expires_at_utc", "2030-01-01T00:00:00"), "timezone"),
        (lambda p: p.__setitem__("code_change_approval_ref", ""), "code_change_approval_ref"),
        (lambda p: p["limits"].__setitem__("concurrency", 2), "concurrency"),
        (lambda p: p["abort_thresholds"].__setitem__("max_leak_blocked", 1), "max_leak_blocked"),
        (lambda p: p["abort_thresholds"].__setitem__("max_errors", True), "max_errors"),
        (lambda p: p["concurrent_writer_control"].__setitem__("acknowledged", False), "concurrent_writer_control"),
    ):
        raw = json.loads(approval_path.read_text(encoding="utf-8"))
        mutator(raw)
        bad_path = tmp_path / "bad-v2.json"
        bad_path.write_text(json.dumps(raw), encoding="utf-8")
        with pytest.raises(ApprovalError, match=expected_err):
            validate_transcript_migration_approval(
                bad_path,
                operation=cli.MIGRATION_CLI_OPERATION,
                command_argv=argv,
                couchdb_url_fingerprint=dm.sha256_hash("http://127.0.0.1:15984"),
                couchdb_db="transcript_source",
                couchdb_db_instance_id="in-memory-0",
                target_manifest_sha256=manifest_sha,
                batch_id="b001",
            )

    # Exceeding requested limits rejected
    with pytest.raises(ApprovalError, match="max_sessions"):
        validate_transcript_migration_approval(
            approval_path,
            operation=cli.MIGRATION_CLI_OPERATION,
            command_argv=argv,
            couchdb_url_fingerprint=dm.sha256_hash("http://127.0.0.1:15984"),
            couchdb_db="transcript_source",
            couchdb_db_instance_id="in-memory-0",
            target_manifest_sha256=manifest_sha,
            batch_id="b001",
            requested_sessions=99,
        )

    # Legacy v1 validator stays intact
    v1_path = tmp_path / "approval-v1.json"
    v1_path.write_text(
        json.dumps(
            {
                "schema_version": "agent_knowledge_live_approval.v1",
                "operation": "memory_enqueue",
                "operator_approval": {"approved": True},
                "redaction_required": True,
                "timeout_seconds": 30,
                "rollback_or_abort_criteria": {"on_unexpected_error": "abort"},
                "command": {"argv": ["sync", "--live"]},
            }
        ),
        encoding="utf-8",
    )
    v1_ok = validate_memory_enqueue_approval(
        v1_path,
        operation="memory_enqueue",
        command_argv=["sync", "--live"],
    )
    assert v1_ok["schema_version"] == "agent_knowledge_live_approval.v1"


# --- 4. Gemini .json deterministic locator & zero runtime disk writes ---


def test_gemini_json_deterministic_across_hash_seeds_and_no_disk_writes(tmp_path):
    gem_root = tmp_path / "gemini_root"
    runtime_dir = tmp_path / "runtime_dir"
    runtime_dir.mkdir(parents=True)
    gem_file = gem_root / "proj-a" / "chats" / "session-synth-gem-01.json"
    _write_gemini_json(gem_file, "synth-secret-session-tag-01")

    script = (
        "import json; "
        "from pathlib import Path; "
        "from agent_knowledge.couchdb_source.migration_cli import build_source_locator, convert_gemini_json_to_fixture; "
        f"p = Path({str(gem_file)!r}); "
        f"rt = Path({str(runtime_dir)!r}); "
        "loc = build_source_locator('gemini', p); "
        "out = convert_gemini_json_to_fixture(p, rt); "
        "print(json.dumps({'name': out.name, 'loc': loc.source_locator_hash, 'sp': loc.source_path, 'csp': loc.canonical_source_path}))"
    )
    env1 = {**os.environ, "PYTHONHASHSEED": "101"}
    env2 = {**os.environ, "PYTHONHASHSEED": "909"}
    res1 = json.loads(
        subprocess.check_output([sys.executable, "-c", script], env=env1, text=True)
    )
    res2 = json.loads(
        subprocess.check_output([sys.executable, "-c", script], env=env2, text=True)
    )
    assert {k: v for k, v in res1.items() if k != "name"} == {
        k: v for k, v in res2.items() if k != "name"
    }
    assert res1["name"] != res2["name"]
    assert res1["sp"] == "" and res1["csp"] == ""
    assert res1["loc"] == dm.build_source_locator_hash(str(gem_file))
    assert "synth-secret-session-tag-01" not in res1["name"]
    assert res1["name"].startswith("gemini-") and res1["name"].endswith(".json")
    out_file = runtime_dir / res1["name"]
    assert stat.S_IMODE(runtime_dir.stat().st_mode) == 0o700
    assert stat.S_IMODE(out_file.stat().st_mode) == 0o600

    # temporary_gemini_fixture cleans up on exit and on exception
    temp_rt = tmp_path / "temp_rt"
    with cli.temporary_gemini_fixture(gem_file, temp_rt) as temp_path:
        assert temp_path.exists() and stat.S_IMODE(temp_path.stat().st_mode) == 0o600
    assert list(temp_rt.iterdir()) == []
    with pytest.raises(RuntimeError):
        with cli.temporary_gemini_fixture(gem_file, temp_rt) as temp_path:
            assert temp_path.exists()
            raise RuntimeError("boom")
    assert list(temp_rt.iterdir()) == []

    # run_tool_evidence uses transient fixture and leaves runtime_dir empty
    ev_store = InMemoryCouchDBSourceStore()
    cli.run_migration(
        store=ev_store,
        providers=["gemini"],
        roots={"gemini": gem_root},
        runtime_dir=tmp_path / "seed_rt",
        dry_run=True,
    )
    ev_rt = tmp_path / "ev_rt"
    ev_report = cli.run_tool_evidence(
        store=ev_store,
        roots={"gemini": gem_root},
        providers=["gemini"],
        runtime_dir=ev_rt,
    )
    assert ev_report["errors"] == 0
    assert list(ev_rt.iterdir()) == []

    # Verify Q3 seam: missing sessionId allowed iff allow_stem_fallback=True
    no_sid = tmp_path / "stem_dir" / "stem-only.json"
    _write_gemini_json(no_sid, "ignored", include_session_id=False)
    ok_payload = cli.build_gemini_json_fixture_payload(no_sid, allow_stem_fallback=True)
    assert ok_payload["session_id"] == "stem-only"
    with pytest.raises(ValueError, match="missing session_id"):
        cli.build_gemini_json_fixture_payload(no_sid, allow_stem_fallback=False)

    # Zero disk writes in runtime_dir during dry-run run_migration
    clean_runtime = tmp_path / "clean_runtime"
    clean_runtime.mkdir(parents=True)
    report = cli.run_migration(
        store=InMemoryCouchDBSourceStore(),
        providers=["gemini"],
        roots={"gemini": gem_root},
        runtime_dir=clean_runtime,
        dry_run=True,
    )
    assert report["by_provider"]["gemini"]["imported"] == 1
    assert list(clean_runtime.iterdir()) == []


# --- 5. Validate-only, Manifest selection, Resumption, Abort thresholds, Budgets ---


def test_validate_only_and_manifest_slice_resume_tamper(tmp_path):
    manifest_path, roots, entries = _build_codex_manifest(
        tmp_path, ("s01", "s02", "s03")
    )
    ledger_path = tmp_path / "validate-ledger.jsonl"

    r_reject = cli.main(
        [
            "--validate-only",
            "--target-manifest",
            str(manifest_path),
            "--source-root",
            f"codex={roots['codex']}",
            "--ledger-out",
            str(ledger_path),
        ]
    )
    assert r_reject == 2
    assert not ledger_path.exists()

    r1 = cli.main(
        [
            "--validate-only",
            "--target-manifest",
            str(manifest_path),
            "--source-root",
            f"codex={roots['codex']}",
        ]
    )
    r2 = cli.main(
        [
            "--validate-only",
            "--target-manifest",
            str(manifest_path),
            "--source-root",
            f"codex={roots['codex']}",
        ]
    )
    assert r1 == 0 and r2 == 0
    assert not ledger_path.exists()

    # --session-list CLI filtering
    slist_path = tmp_path / "session-list.txt"
    slist_path.write_text(f"{entries[0]['session_id_hash']}\n", encoding="utf-8")
    r_slist = cli.main(
        [
            "--validate-only",
            "--target-manifest",
            str(manifest_path),
            "--source-root",
            f"codex={roots['codex']}",
            "--session-list",
            str(slist_path),
        ]
    )
    assert r_slist == 0

    manifest = bc.load_target_manifest(manifest_path)
    res1 = bc.run_validate_only(roots=roots, manifest=manifest)
    res2 = bc.run_validate_only(roots=roots, manifest=manifest)
    assert res1["results_digest"] == res2["results_digest"]
    assert res1["mutation_performed"] is False
    assert res1["network_used"] is False

    # Hermes unsupported on validate-only
    hermes_res = bc.run_validate_only(roots={}, providers=["hermes"])
    assert hermes_res["status"] == "error"
    assert hermes_res["error_class"] == "hermes_validate_only_unsupported"

    # --limit disallowed with --target-manifest (exit 2)
    exit_limit = cli.main(
        [
            "--dry-run",
            "--target-manifest",
            str(manifest_path),
            "--source-root",
            f"codex={roots['codex']}",
            "--limit",
            "1",
        ]
    )
    assert exit_limit == 2

    # Direct dry-run does not mutate underlying store and marks dry_run_validated (not skipped on resume)
    dry_base_store = InMemoryCouchDBSourceStore()
    dry_ledger = tmp_path / "dry-ledger.jsonl"
    dry_res = bc.run_manifest_migration(
        store=dry_base_store,
        manifest=manifest,
        roots=roots,
        batch_id="dry-b0",
        dry_run=True,
        strict_put_if_absent=True,
        ledger_out=dry_ledger,
    )
    assert dry_res["status"] == "ok"
    assert dry_res["mutation_performed"] is False
    assert dry_base_store.get(dm.session_doc_id(entries[0]["session_id_hash"])) is None
    dry_rows = bc.load_ledger_entries(dry_ledger)
    dry_summaries = [r for r in dry_rows if r.get("event") == "session_summary"]
    assert len(dry_summaries) == 3 and all(r["status"] == "dry_run_validated" for r in dry_summaries)
    assert any(r.get("event") == "write_intent" for r in dry_rows)
    assert any(r.get("event") == "write_confirmed" for r in dry_rows)
    selected_after_dry, meta_after_dry = bc.select_manifest_entries(
        manifest, resume_ledger_path=dry_ledger
    )
    assert len(selected_after_dry) == 3 and meta_after_dry["skipped_already_imported"] == 0

    # Offset + batch_size selection, resume skips imported_verified
    selected_slice, slice_meta = bc.select_manifest_entries(manifest, offset=0, batch_size=2)
    assert len(selected_slice) == 2 and slice_meta["selected"] == 2
    store = InMemoryCouchDBSourceStore()
    mig_ledger = tmp_path / "mig-ledger.jsonl"
    first_batch = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="batch-1",
        max_chunks_per_batch=2,
        strict_put_if_absent=True,
        ledger_out=mig_ledger,
    )
    assert first_batch["errors"] == 0
    assert first_batch["stopped_reason"] == "max_chunks_per_batch_reached"
    assert first_batch["imported"] == 2
    assert _journal_last_state(mig_ledger) == "run_started"

    with pytest.raises(ValueError, match="resume_ledger_batch_id_mismatch"):
        bc.run_manifest_migration(
            store=store,
            manifest=manifest,
            roots=roots,
            batch_id="batch-2",
            resume_from_ledger=mig_ledger,
            strict_put_if_absent=True,
            ledger_out=mig_ledger,
        )
    # Retained ledger requires resume; batch binding still rejects mismatches.

    second_batch = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="batch-1",
        resume_from_ledger=mig_ledger,
        strict_put_if_absent=True,
        ledger_out=mig_ledger,
    )
    assert second_batch["skipped_already_imported"] == 2
    assert second_batch["selected"] == 1
    assert second_batch["imported"] == 1

    # Resume refuses if an unresolved partial_write_aborted row exists in ledger
    bad_ledger = tmp_path / "bad-ledger.jsonl"
    bc.append_ledger_entry(
        bad_ledger,
        {
            "schema_version": bc.LEDGER_SCHEMA_VERSION,
            "mode": "migration",
            "batch_id": "b-bad",
            "manifest_sha256": manifest.manifest_sha256,
            "db_fingerprint": bc._db_fingerprint_from_store(store),
            "entry_seq": 1,
            "provider": "codex",
            "session_id_hash": entries[0]["session_id_hash"],
            "status": ImportStatus.PARTIAL_WRITE_ABORTED,
        },
    )
    with pytest.raises(ValueError, match="resume_blocked_unresolved_partial_or_conflict"):
        bc.select_manifest_entries(manifest, resume_ledger_path=bad_ledger)

    # Tampered raw_sha256 fails closed during migration
    (roots["codex"] / "s03.jsonl").write_text("tampered\n", encoding="utf-8")
    tamper_store = InMemoryCouchDBSourceStore()
    tamper_res = bc.run_manifest_migration(
        store=tamper_store,
        manifest=manifest,
        roots=roots,
        batch_id="tamper-1",
        session_allowlist=[entries[2]["session_id_hash"]],
        strict_put_if_absent=True,
        ledger_out=tmp_path / "tamper-ledger.jsonl",
    )
    assert tamper_res["status"] == "error"
    assert tamper_res["stopped_reason"] == "error_threshold_reached"


def test_rate_limit_chunk_budget_and_abort_thresholds(tmp_path):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path, ("b1", "b2", "b3"))
    manifest = bc.load_target_manifest(manifest_path)

    sleeps: list[float] = []
    now = [0.0]

    def fake_monotonic() -> float:
        now[0] += 0.01
        return now[0]

    def fake_sleep(secs: float) -> None:
        sleeps.append(secs)
        now[0] += secs

    store = InMemoryCouchDBSourceStore()
    budget_ledger = tmp_path / "budget-ledger.jsonl"
    # max_chunks_per_batch=2 stops before 3rd session
    res = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="budget-test",
        max_chunks_per_batch=2,
        inter_session_delay_ms=25,
        max_writes_per_sec=10.0,
        strict_put_if_absent=True,
        ledger_out=budget_ledger,
        sleep_fn=fake_sleep,
        monotonic_fn=fake_monotonic,
    )
    assert res["imported"] == 2
    assert res["stopped_reason"] == "max_chunks_per_batch_reached"
    assert len(sleeps) >= 1 and any(s >= 0.025 for s in sleeps)

    # Abort on conflict threshold when target already exists in strict mode
    conflict_res = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="conflict-test",
        strict_put_if_absent=True,
        stop_on_error=False,
        max_conflicts=1,
        ledger_out=tmp_path / "conflict-ledger.jsonl",
    )
    assert conflict_res["status"] == "error"
    assert conflict_res["conflicts"] == 1
    assert conflict_res["stopped_reason"] == "conflict_threshold_reached"

    # Zero-tolerance abort_thresholds={"max_errors": 0, "max_conflicts": 0} aborts on 1st conflict
    zero_tol_res = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="conflict-zero-tol",
        strict_put_if_absent=True,
        stop_on_error=False,
        abort_thresholds={"max_errors": 0, "max_conflicts": 0},
        ledger_out=tmp_path / "zero-tol-ledger.jsonl",
    )
    assert zero_tol_res["status"] == "error"
    assert zero_tol_res["conflicts"] == 1
    assert zero_tol_res["stopped_reason"] == "conflict_threshold_reached"


# --- 6. Pre-classification (6 mutually exclusive states) ---


def test_classify_targets_all_six_mutually_exclusive_states(tmp_path):
    tags = ("c_new", "c_complete", "c_partial", "c_conflict", "c_tomb", "c_ptr")
    manifest_path, roots, entries = _build_codex_manifest(tmp_path, tags)
    manifest = bc.load_target_manifest(manifest_path)
    store = InMemoryCouchDBSourceStore()

    # COMPLETE_EXISTING via genuine strict import
    loc_complete = cli.build_source_locator("codex", roots["codex"] / "c_complete.jsonl")
    assert (
        import_historical_source(locator=loc_complete, store=store, strict_put_if_absent=True).status
        == ImportStatus.IMPORTED
    )

    # PARTIAL: only session doc present (matching identity & resolved project)
    loc_partial = cli.build_source_locator("codex", roots["codex"] / "c_partial.jsonl")
    planned_partial = plan_historical_source(locator=loc_partial)
    store.put_if_absent(dict(planned_partial.session_doc))

    # CONFLICT: session provider mismatch
    conf_sid = entries[3]["session_id_hash"]
    store.put_if_absent(
        {
            "_id": dm.session_doc_id(conf_sid),
            "doc_type": dm.SourceDocType.TRANSCRIPT_SESSION,
            "provider": "claude",
            "session_id_hash": conf_sid,
            "project": "",
            "started_at": "2026-06-17T01:00:00Z",
        }
    )

    # TOMBSTONE_PRESENT: write then delete session doc
    _, t_sess, _, _ = _make_session_docs("codex", "c_tomb")
    store.put_if_absent(t_sess)
    store.delete(t_sess["_id"])

    # ACTIVE_POINTER_PRESENT: pointer doc present
    ptr_sid = entries[5]["session_id_hash"]
    store.put_if_absent(
        {
            "_id": dm.active_source_revision_pointer_doc_id(ptr_sid),
            "doc_type": dm.SourceDocType.ACTIVE_SOURCE_REVISION,
            "session_id_hash": ptr_sid,
            "active_revision_id": "rev-1",
        }
    )

    report = bc.run_classify_targets(store=store, manifest=manifest, roots=roots)
    assert report["mutation_performed"] is False
    assert report["counts"] == {
        "ACTIVE_POINTER_PRESENT": 1,
        "COMPLETE_EXISTING": 1,
        "CONFLICT": 1,
        "NEW": 1,
        "PARTIAL": 1,
        "TOMBSTONE_PRESENT": 1,
    }


# --- 7. Conditional CAS rollback ---


def test_rollback_ledger_cas_downstream_and_dry_run(tmp_path):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path, ("r1", "r2"))
    manifest = bc.load_target_manifest(manifest_path)

    # Case A: dry-run plans created_docs without mutating; live rollback is disabled in PR1
    store_ok = InMemoryCouchDBSourceStore()
    ledger_ok = tmp_path / "ledger-ok.jsonl"
    bc.run_manifest_migration(
        store=store_ok,
        manifest=manifest,
        roots=roots,
        batch_id="rb-ok",
        strict_put_if_absent=True,
        ledger_out=ledger_ok,
    )
    dry_rb = bc.run_rollback_ledger(store=store_ok, ledger_path=ledger_ok, dry_run=True)
    assert dry_rb["status"] == "ok"
    assert dry_rb["mutation_performed"] is False
    assert dry_rb["would_delete_docs"] == 6
    assert dry_rb["docs_deleted"] == 0
    assert len(dry_rb["planned_doc_ids"]) == 6

    paused_fence = {
        "acknowledged": True,
        "watch_policy": "paused",
        "ingress_overlap_checked": True,
    }
    live_rb = bc.run_rollback_ledger(
        store=store_ok,
        ledger_path=ledger_ok,
        dry_run=False,
        ledger_out=tmp_path / "rb-ledger-ok.jsonl",
        batch_id="rb-live-disabled",
        concurrent_writer_control=paused_fence,
        stability_window_ms=0,
    )
    assert live_rb["status"] == "error"
    assert live_rb["error_class"] == "rollback_live_disabled_in_pr1"
    assert live_rb["docs_deleted"] == 0
    assert live_rb["mutation_performed"] is False
    assert store_ok.get(dm.session_doc_id(entries[0]["session_id_hash"])) is not None

    # Case B: moved _rev and downstream refs block dry-run rollback verification
    sid1 = entries[0]["session_id_hash"]
    sid2 = entries[1]["session_id_hash"]
    store_blocked = InMemoryCouchDBSourceStore()
    ledger_blocked = tmp_path / "ledger-blocked.jsonl"
    bc.run_manifest_migration(
        store=store_blocked,
        manifest=manifest,
        roots=roots,
        batch_id="rb-blk",
        strict_put_if_absent=True,
        ledger_out=ledger_blocked,
    )
    cov1 = store_blocked.get(dm.coverage_manifest_doc_id(sid1))
    cov1["updated_by_other_writer"] = True
    store_blocked.put(cov1)

    store_blocked.put_if_absent(
        {
            "_id": dm.projection_state_doc_id(sid2),
            "doc_type": dm.SourceDocType.PROJECTION_STATE,
            "session_id_hash": sid2,
        }
    )

    rb_blk = bc.run_rollback_ledger(
        store=store_blocked,
        ledger_path=ledger_blocked,
        dry_run=True,
    )
    assert rb_blk["status"] == "error"
    assert rb_blk["sessions_blocked"] == 2
    assert rb_blk["docs_deleted"] == 0
    assert rb_blk["would_delete_docs"] == 0
    assert rb_blk["blocked_reasons"] == {
        "rollback_blocked_rev_moved": 1,
        "rollback_blocked_downstream_ref": 1,
    }


# --- 8. Scoped reconcile_coverage & Live CLI v2 approval binding ---


def test_reconcile_coverage_scope_and_dry_run():
    store = InMemoryCouchDBSourceStore()
    sid1, sess1, chunk1, cov1 = _make_session_docs("codex", "rec-1")
    sid2, sess2, chunk2, cov2 = _make_session_docs("codex", "rec-2")
    cov1["conversation_chunk_count"] = 0
    cov2["conversation_chunk_count"] = 0
    for doc in (sess1, chunk1, cov1, sess2, chunk2, cov2):
        store.put(doc)

    # Refuses unscoped reconcile
    unscoped = cli.reconcile_coverage(store)
    assert unscoped["status"] == "error"
    assert unscoped["error_class"] == "reconcile_allowlist_required"
    assert unscoped["mutation_performed"] is False
    assert cli.main(["--reconcile-coverage"]) == 2

    # Dry-run with allowlist checks count without mutating
    dry = cli.reconcile_coverage(store, session_id_hashes=[sid1], dry_run=True)
    assert dry["would_reconcile"] == 1
    assert dry["reconciled"] == 0
    assert store.get(cov1["_id"])["conversation_chunk_count"] == 0

    # Targeted reconcile fixes only sid1, leaves sid2 untouched
    targeted = cli.reconcile_coverage(store, session_id_hashes=[sid1], dry_run=False)
    assert targeted["reconciled"] == 1
    assert store.get(cov1["_id"])["conversation_chunk_count"] == 1
    assert store.get(cov2["_id"])["conversation_chunk_count"] == 0

    # Full opt-in reconciles all sessions (sid1 + sid2)
    full = cli.reconcile_coverage(store, allow_full_reconcile=True, dry_run=False)
    assert full["scoped"] is False
    assert full["selected"] == 2
    assert full["reconciled"] == 2
    assert store.get(cov2["_id"])["conversation_chunk_count"] == 1


def test_cli_live_v2_approval_binding_with_mocked_store(tmp_path, monkeypatch):
    manifest_path, roots, _ = _build_codex_manifest(tmp_path, ("live1",))
    manifest = bc.load_target_manifest(manifest_path)

    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="start-match-77",
        base_url="http://127.0.0.1:15984",
    )
    monkeypatch.setattr(cli, "build_store_from_env", lambda **_kwargs: store)
    monkeypatch.setenv("COUCHDB_URL", "http://127.0.0.1:15984")
    monkeypatch.setenv("COUCHDB_DB", "transcript_source")

    ledger_path = tmp_path / "live-ledger.jsonl"
    approval_bad = tmp_path / "approval-bad.json"
    bad_argv = [
        "--target-manifest",
        str(manifest_path),
        "--source-root",
        f"codex={roots['codex']}",
        "--batch-id",
        "live-b1",
        "--strict-put-if-absent",
        "--ledger-out",
        str(ledger_path),
        "--approval",
        str(approval_bad),
    ]
    _write_v2_approval(
        approval_bad,
        argv=bad_argv,
        instance_start_time="wrong-instance-id",
        manifest_sha256=manifest.manifest_sha256,
        batch_id="live-b1",
    )
    # Fail closed on mismatched instance_start_time; the run artifacts are retained.
    assert cli.main(bad_argv) == 1
    assert ledger_path.exists()

    approval_ok = tmp_path / "approval-ok.json"
    ok_argv = [
        "--target-manifest",
        str(manifest_path),
        "--source-root",
        f"codex={roots['codex']}",
        "--batch-id",
        "live-b1",
        "--strict-put-if-absent",
        "--ledger-out",
        str(ledger_path),
        "--resume-from-ledger",
        str(ledger_path),
        "--approval",
        str(approval_ok),
    ]
    _write_v2_approval(
        approval_ok,
        argv=ok_argv,
        instance_start_time=str(store.get_db_identity()["db_instance_id"]),
        manifest_sha256=manifest.manifest_sha256,
        batch_id="live-b1",
    )
    assert cli.main(ok_argv) == 0
    rows = bc.load_ledger_entries(ledger_path)
    summaries = [r for r in rows if r.get("event") == "session_summary"]
    assert len(summaries) == 1 and summaries[0]["status"] == "imported_verified"

    # Live --rollback-ledger is disabled in PR1 (exit 2); dry-run --rollback-ledger binds approval cleanly
    rb_approval = tmp_path / "rb-approval.json"
    rb_live_argv = [
        "--rollback-ledger",
        str(ledger_path),
        "--ledger-out",
        str(tmp_path / "rb-live-ledger.jsonl"),
        "--batch-id",
        "live-rb-1",
        "--approval",
        str(rb_approval),
    ]
    assert cli.main(rb_live_argv) == 2

    rb_dry_argv = [
        "--rollback-ledger",
        str(ledger_path),
        "--dry-run",
        "--batch-id",
        "dry-rb-1",
        "--approval",
        str(rb_approval),
    ]
    _write_v2_approval(
        rb_approval,
        operation=cli.MIGRATION_ROLLBACK_OPERATION,
        argv=rb_dry_argv,
        instance_start_time="start-match-77",
        manifest_sha256=bc.compute_file_sha256(ledger_path),
        batch_id="dry-rb-1",
    )
    assert cli.main(rb_dry_argv) == 0


def test_cli_live_manifest_uses_approved_rate_cap_when_cli_omits_flag(tmp_path, monkeypatch):
    manifest_path, roots, _ = _build_codex_manifest(tmp_path, ("rate1",))
    manifest = bc.load_target_manifest(manifest_path)

    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="start-rate-1",
        base_url="http://127.0.0.1:15984",
    )
    monkeypatch.setattr(cli, "build_store_from_env", lambda **_kwargs: store)
    monkeypatch.setenv("COUCHDB_URL", "http://127.0.0.1:15984")
    monkeypatch.setenv("COUCHDB_DB", "transcript_source")

    captured: dict[str, object] = {}

    def _spy_run_manifest_migration(**kwargs):
        captured["max_writes_per_sec"] = kwargs.get("max_writes_per_sec")
        captured["max_docs"] = kwargs.get("max_docs")
        return {"status": "ok", "imported": 1, "errors": 0}

    monkeypatch.setattr(cli, "run_manifest_migration", _spy_run_manifest_migration)

    approval_path = tmp_path / "approval-rate.json"
    argv = [
        "--target-manifest",
        str(manifest_path),
        "--source-root",
        f"codex={roots['codex']}",
        "--batch-id",
        "rate-b1",
        "--strict-put-if-absent",
        "--ledger-out",
        str(tmp_path / "rate-ledger.jsonl"),
        "--approval",
        str(approval_path),
    ]
    _write_v2_approval(
        approval_path,
        argv=argv,
        instance_start_time=str(store.get_db_identity()["db_instance_id"]),
        manifest_sha256=manifest.manifest_sha256,
        batch_id="rate-b1",
        max_writes_per_sec=4.5,
        max_docs=25,
    )
    assert cli.main(argv) == 0
    assert captured == {"max_writes_per_sec": 4.5, "max_docs": 25}


# --- 9. Terra + OMP Security, TOCTOU, Race, Durability & Edge-Case Regressions ---


def test_toctou_single_open_swap_and_nested_symlinks(tmp_path, monkeypatch):
    # Case A: file replaced on disk AFTER read_verified_manifest_source completes (before import/store write)
    manifest_path, roots, entries = _build_codex_manifest(tmp_path, ("toctou1",))
    manifest = bc.load_target_manifest(manifest_path)
    src_file = roots["codex"] / "toctou1.jsonl"
    orig_verify = bc._verify_expected_manifest_match

    def _swap_after_verify(entry, planned):
        _write_codex_jsonl(src_file, "toctou1", user_text="SWAPPED MALICIOUS CONTENT")
        return orig_verify(entry, planned)

    monkeypatch.setattr(bc, "_verify_expected_manifest_match", _swap_after_verify)
    store = InMemoryCouchDBSourceStore()
    res = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="toctou-b1",
        strict_put_if_absent=True,
        ledger_out=tmp_path / "toctou-ledger.jsonl",
    )
    assert res["imported"] == 1
    chunks = store.find_by_session(
        session_id_hash=entries[0]["session_id_hash"],
        doc_type=dm.SourceDocType.CONVERSATION_CHUNK,
    )
    assert len(chunks) == 1
    assert "Inspect synthetic module" in chunks[0]["body"]
    assert "SWAPPED MALICIOUS CONTENT" not in chunks[0]["body"]

    # Case B: direct symlink and nested intermediate symlink both fail closed
    outside_dir = tmp_path / "outside"
    outside_dir.mkdir()
    outside_file = outside_dir / "real.jsonl"
    _write_codex_jsonl(outside_file, "sym-nested")

    sym_root = tmp_path / "sym_root"
    sym_root.mkdir()
    (sym_root / "nested_link").symlink_to(outside_dir)
    nested_target = sym_root / "nested_link" / "real.jsonl"
    nested_stat = nested_target.stat()
    nested_entry = {
        "entry_seq": 1,
        "provider": "codex",
        "session_id_hash": dm.build_session_id_hash("codex", "sym-nested"),
        "canonical_locator_hash": dm.sha256_hash("synth-sym"),
        "source_files": [
            {
                "root_alias": "codex",
                "relative_path": "nested_link/real.jsonl",
                "format": "jsonl",
                "compression": "none",
                "byte_size": int(nested_stat.st_size),
                "mtime_ns": int(nested_stat.st_mtime_ns),
                "raw_sha256": bc.compute_file_sha256(outside_file),
            }
        ],
    }
    sym_manifest_path = tmp_path / "sym-manifest.json"
    sym_manifest_path.write_text(
        json.dumps(
            bc.build_target_manifest_payload(
                provider="codex",
                wave="sym",
                root_aliases=["codex"],
                entries=[nested_entry],
                created_at_utc="2026-06-17T00:00:00Z",
            )
        ),
        encoding="utf-8",
    )
    sym_manifest = bc.load_target_manifest(sym_manifest_path)
    with pytest.raises(ValueError, match="manifest_source_symlink_rejected"):
        bc.read_verified_manifest_source(sym_manifest.entries[0], {"codex": sym_root})

    # Leaf symlink
    leaf_root = tmp_path / "leaf_root"
    (leaf_root / "sub").mkdir(parents=True)
    (leaf_root / "sub" / "real.jsonl").symlink_to(outside_file)
    leaf_entry = dict(nested_entry)
    leaf_entry["source_files"] = [{**nested_entry["source_files"][0], "relative_path": "sub/real.jsonl"}]
    leaf_m = tmp_path / "leaf-manifest.json"
    leaf_m.write_text(
        json.dumps(
            bc.build_target_manifest_payload(
                provider="codex",
                wave="leaf",
                root_aliases=["codex"],
                entries=[leaf_entry],
                created_at_utc="2026-06-17T00:00:00Z",
            )
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="manifest_source_symlink_rejected"):
        bc.read_verified_manifest_source(bc.load_target_manifest(leaf_m).entries[0], {"codex": leaf_root})


def test_manifest_hardening_header_hash_root_alias_types_and_pre_classification(tmp_path):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path, ("mh1",))
    raw = json.loads(manifest_path.read_text(encoding="utf-8"))

    # Top-level header mutation invalidates manifest_sha256
    tampered_header = dict(raw, wave="tampered-wave")
    bad_h = tmp_path / "bad-header.json"
    bad_h.write_text(json.dumps(tampered_header), encoding="utf-8")
    with pytest.raises(ValueError, match="manifest_sha256_mismatch"):
        bc.load_target_manifest(bad_h)

    # Unknown root_alias rejected; roots missing root_alias does NOT fall back to provider
    bad_alias_entry = json.loads(json.dumps(entries[0]))
    bad_alias_entry["source_files"][0]["root_alias"] = "unknown_root"
    bad_alias_p = tmp_path / "bad-alias.json"
    bad_alias_p.write_text(
        json.dumps(
            bc.build_target_manifest_payload(
                provider="codex",
                wave="w",
                root_aliases=["codex"],
                entries=[bad_alias_entry],
                created_at_utc="2026-06-17T00:00:00Z",
            )
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="unknown_root_alias"):
        bc.load_target_manifest(bad_alias_p)

    # Custom root_alias declared in manifest must exist in roots (no silent provider fallback)
    alias_entry = json.loads(json.dumps(entries[0]))
    alias_entry["source_files"][0]["root_alias"] = "codex_secondary"
    alias_p = tmp_path / "custom-alias.json"
    alias_p.write_text(
        json.dumps(
            bc.build_target_manifest_payload(
                provider="codex",
                wave="w",
                root_aliases=["codex_secondary"],
                entries=[alias_entry],
                created_at_utc="2026-06-17T00:00:00Z",
            )
        ),
        encoding="utf-8",
    )
    loaded_alias = bc.load_target_manifest(alias_p)
    with pytest.raises(ValueError, match="manifest_source_root_missing"):
        bc.read_verified_manifest_source(loaded_alias.entries[0], roots)

    # Bool / non-int types in shard_order and expected_doc_families rejected
    for bad_mutator, err_rx in (
        (lambda e: e["source_files"][0].__setitem__("shard_order", True), "invalid_shard_order"),
        (lambda e: e["source_files"][0].__setitem__("shard_order", "0"), "invalid_shard_order"),
        (lambda e: e.__setitem__("expected_doc_families", {"expected_chunk_count": True}), "expected_doc_families"),
        (lambda e: e.__setitem__("expected_doc_families", {"expected_chunk_count": "1"}), "expected_doc_families"),
        (lambda e: e.__setitem__("pre_classification", "BOGUS"), "invalid_pre_classification"),
    ):
        e_copy = json.loads(json.dumps(entries[0]))
        bad_mutator(e_copy)
        p_bad = tmp_path / "bad-types.json"
        p_bad.write_text(
            json.dumps(
                bc.build_target_manifest_payload(
                    provider="codex",
                    wave="w",
                    root_aliases=["codex"],
                    entries=[e_copy],
                    created_at_utc="2026-06-17T00:00:00Z",
                )
            ),
            encoding="utf-8",
        )
        with pytest.raises(ValueError, match=err_rx):
            bc.load_target_manifest(p_bad)

    # Entry with pre_classification="CONFLICT" blocked before store write
    conflict_entry = json.loads(json.dumps(entries[0]))
    conflict_entry["pre_classification"] = "CONFLICT"
    conflict_m = tmp_path / "conflict-pre.json"
    conflict_m.write_text(
        json.dumps(
            bc.build_target_manifest_payload(
                provider="codex",
                wave="w",
                root_aliases=["codex"],
                entries=[conflict_entry],
                created_at_utc="2026-06-17T00:00:00Z",
            )
        ),
        encoding="utf-8",
    )
    res = bc.run_manifest_migration(
        store=InMemoryCouchDBSourceStore(),
        manifest=bc.load_target_manifest(conflict_m),
        roots=roots,
        batch_id="pre-blk",
        strict_put_if_absent=True,
        ledger_out=tmp_path / "pre-blk.jsonl",
    )
    assert res["status"] == "error"
    assert res["stopped_reason"] == "pre_classification_blocked"
    assert res["docs_written"] == 0


def test_rollback_fence_downstream_races_and_strict_created_only(tmp_path, monkeypatch):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path, ("rb_f1", "rb_f2"))
    manifest = bc.load_target_manifest(manifest_path)
    paused_fence = {"acknowledged": True, "watch_policy": "paused", "ingress_overlap_checked": True}

    # Approval v2 rejects observe_bounded for rollback
    obs_app = _write_v2_approval(
        tmp_path / "rb-obs.json",
        operation=cli.MIGRATION_ROLLBACK_OPERATION,
        argv=["--rollback-ledger", "x"],
        manifest_sha256=dm.sha256_hash("ledger"),
        batch_id="rb1",
        watch_policy="observe_bounded",
    )
    with pytest.raises(ApprovalError, match="paused"):
        validate_transcript_migration_approval(
            obs_app,
            operation=cli.MIGRATION_ROLLBACK_OPERATION,
            command_argv=["--rollback-ledger", "x"],
            couchdb_url_fingerprint=dm.sha256_hash("http://127.0.0.1:15984"),
            couchdb_db="transcript_source",
            couchdb_db_instance_id="in-memory-0",
            target_manifest_sha256=dm.sha256_hash("ledger"),
            batch_id="rb1",
        )

    store = InMemoryCouchDBSourceStore()
    mig_ledger = tmp_path / "mig.jsonl"
    bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="mig-b1",
        strict_put_if_absent=True,
        ledger_out=mig_ledger,
    )

    # Live rollback is disabled in PR1 regardless of fence or ledger_out
    assert (
        bc.run_rollback_ledger(
            store=store,
            ledger_path=mig_ledger,
            dry_run=False,
            ledger_out=tmp_path / "x.jsonl",
            concurrent_writer_control=paused_fence,
        )["error_class"]
        == "rollback_live_disabled_in_pr1"
    )

    # Dry-run rollback enforces max_sessions / max_docs budget upfront
    over_sess = bc.run_rollback_ledger(
        store=store,
        ledger_path=mig_ledger,
        dry_run=True,
        max_sessions=1,
    )
    assert over_sess["stopped_reason"] == "rollback_max_sessions_exceeded"
    over_docs = bc.run_rollback_ledger(
        store=store,
        ledger_path=mig_ledger,
        dry_run=True,
        max_docs=2,
    )
    assert over_docs["stopped_reason"] == "rollback_max_docs_exceeded"

    # Store-level atomic delete_if_revision(require_no_downstream_refs=True) & dry-run block 4 ref families
    sid1 = entries[0]["session_id_hash"]
    for ref_kind, doc_factory in (
        (
            "active_pointer",
            lambda s: {
                "_id": dm.active_source_revision_pointer_doc_id(s),
                "doc_type": dm.SourceDocType.ACTIVE_SOURCE_REVISION,
                "session_id_hash": s,
                "active_revision_id": "rev-race",
            },
        ),
        (
            "projection",
            lambda s: {
                "_id": dm.projection_state_doc_id(s),
                "doc_type": dm.SourceDocType.PROJECTION_STATE,
                "session_id_hash": s,
            },
        ),
        (
            "retention",
            lambda s: {
                "_id": dm.retention_manifest_doc_id(s),
                "doc_type": dm.SourceDocType.RETENTION_MANIFEST,
                "session_id_hash": s,
            },
        ),
        (
            "tool_evidence",
            lambda s: {
                "_id": f"tool_evidence_bundle:{s}:0",
                "doc_type": dm.SourceDocType.TOOL_EVIDENCE_BUNDLE,
                "session_id_hash": s,
                "content_hash": dm.sha256_hash("ev"),
            },
        ),
    ):
        race_store = InMemoryCouchDBSourceStore()
        race_ledger = tmp_path / f"race-{ref_kind}.jsonl"
        one_m_path, one_roots, one_entries = _build_codex_manifest(tmp_path / f"dir_{ref_kind}", ("rc1",))
        one_m = bc.load_target_manifest(one_m_path)
        one_sid = one_entries[0]["session_id_hash"]
        bc.run_manifest_migration(
            store=race_store,
            manifest=one_m,
            roots=one_roots,
            batch_id="race-mig",
            strict_put_if_absent=True,
            ledger_out=race_ledger,
        )
        race_doc = doc_factory(one_sid)
        sess_doc_id = dm.session_doc_id(one_sid)
        sess_rev = race_store.get(sess_doc_id)["_rev"]
        race_store._docs[race_doc["_id"]] = dict(race_doc, _rev="1-race")
        with pytest.raises(SourceStoreConflict, match="downstream reference"):
            race_store.delete_if_revision(
                sess_doc_id,
                expected_rev=sess_rev,
                require_no_downstream_refs=True,
            )
        assert race_store.get(sess_doc_id) is not None
        dry_race_res = bc.run_rollback_ledger(
            store=race_store,
            ledger_path=race_ledger,
            dry_run=True,
        )
        assert dry_race_res["docs_deleted"] == 0
        assert dry_race_res["would_delete_docs"] == 0
        assert dry_race_res["blocked_reasons"] == {"rollback_blocked_downstream_ref": 1}

    # Updated doc (non-strict overwrite) cannot be rolled back; live CLI requires --strict-put-if-absent
    no_strict_exit = cli.main(
        [
            "--target-manifest",
            str(manifest_path),
            "--source-root",
            f"codex={roots['codex']}",
            "--batch-id",
            "no-strict",
            "--ledger-out",
            str(tmp_path / "ns.jsonl"),
        ]
    )
    assert no_strict_exit == 2

    upd_store = InMemoryCouchDBSourceStore()
    existing_sess = dm.build_transcript_session_document(
        session=TranscriptSession(
            session_id_hash=sid1,
            provider="codex",
            project="other",
            started_at="2026-06-17T01:00:00Z",
        )
    )
    upd_store.put(existing_sess)
    upd_res = import_historical_source(
        locator=cli.build_source_locator("codex", roots["codex"] / "rb_f1.jsonl"),
        store=upd_store,
        strict_put_if_absent=False,
        track_write_outcomes=True,
    )
    assert upd_res.status == ImportStatus.IMPORTED
    assert any(kind == "updated" for _, _, _, kind in upd_res.written_records)

    upd_ledger = tmp_path / "upd-ledger.jsonl"
    bc.append_ledger_entry(
        upd_ledger,
        bc._ledger_entry(
            mode="migration",
            batch_id="upd-b1",
            entry_seq=1,
            provider="codex",
            session_id_hash=sid1,
            status="imported_verified",
            created_docs=[{"doc_id": d, "doc_type": t, "created_rev": r, "mutation_kind": k} for d, t, r, k in upd_res.written_records if k == "created"],
            updated_docs=[{"doc_id": d, "doc_type": t, "created_rev": r, "mutation_kind": k} for d, t, r, k in upd_res.written_records if k != "created"],
            manifest_sha256=manifest.manifest_sha256,
            db_fingerprint=bc._db_fingerprint_from_store(upd_store),
            strict_put_if_absent=False,
            event="session_summary",
        ),
    )
    blk_upd = bc.run_rollback_ledger(
        store=upd_store,
        ledger_path=upd_ledger,
        dry_run=True,
    )
    assert blk_upd["docs_deleted"] == 0
    assert blk_upd["would_delete_docs"] == 0
    assert blk_upd["blocked_reasons"] == {"rollback_blocked_non_created_mutation": 1}


def test_write_outcome_uncertain_ledger_durability_and_resume_identity(tmp_path, monkeypatch):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path, ("u1", "u2"))
    manifest = bc.load_target_manifest(manifest_path)

    # 1. Server commits 1st PUT then drops response -> WRITE_OUTCOME_UNCERTAIN + intent recorded + blocks resume
    inner = InMemoryCouchDBSourceStore()

    class _DropFirstPutResponseStore:
        def __init__(self, wrapped):
            self._wrapped = wrapped

        def __getattr__(self, name):
            return getattr(self._wrapped, name)

        def put_if_absent(self, document):
            self._wrapped.put_if_absent(document)  # committed on server!
            raise CouchDBError("response dropped after commit", status_code=504)

    drop_store = _DropFirstPutResponseStore(inner)
    u_ledger = tmp_path / "uncertain-ledger.jsonl"
    u_res = bc.run_manifest_migration(
        store=drop_store,
        manifest=manifest,
        roots=roots,
        batch_id="u-b1",
        strict_put_if_absent=True,
        ledger_out=u_ledger,
    )
    assert u_res["status"] == "error"
    assert u_res["uncertain_writes"] == 1
    assert u_res["http_5xx"] == 1
    assert u_res["stopped_reason"] == "write_outcome_uncertain"
    rows = bc.load_ledger_entries(u_ledger)
    assert any(r.get("status") == "write_intent" and r.get("doc_id") == dm.session_doc_id(entries[0]["session_id_hash"]) for r in rows)
    assert any(r.get("status") == ImportStatus.WRITE_OUTCOME_UNCERTAIN for r in rows)
    with pytest.raises(ValueError, match="resume_blocked_unresolved_partial_or_conflict"):
        bc.select_manifest_entries(
            manifest,
            resume_ledger_path=u_ledger,
            expected_db_fingerprint=bc._db_fingerprint_from_store(inner),
        )

    # 2. SourceRevisionResolutionError after write attempt returns WRITE_OUTCOME_UNCERTAIN
    incomplete_ptr_store = InMemoryCouchDBSourceStore()
    orig_get = incomplete_ptr_store.get

    def _corrupt_pointer_after_first_put(doc_id):
        if incomplete_ptr_store.find_by_session(session_id_hash=entries[0]["session_id_hash"]) and doc_id.startswith("active_source_revision:"):
            return {"_id": doc_id, "doc_type": dm.SourceDocType.ACTIVE_SOURCE_REVISION}  # missing active_manifest_id
        return orig_get(doc_id)

    monkeypatch.setattr(incomplete_ptr_store, "get", _corrupt_pointer_after_first_put)
    res_ptr_err = import_historical_source(
        locator=cli.build_source_locator("codex", roots["codex"] / "u1.jsonl"),
        store=incomplete_ptr_store,
        strict_put_if_absent=True,
    )
    assert res_ptr_err.status == ImportStatus.WRITE_OUTCOME_UNCERTAIN
    assert res_ptr_err.write_started is True
    monkeypatch.undo()

    # 3. Ledger fsync failure aborts BEFORE any PUT is issued
    fsync_store = InMemoryCouchDBSourceStore()
    calls = {"put": 0}
    orig_put_absent = fsync_store.put_if_absent

    def _count_put(doc):
        calls["put"] += 1
        return orig_put_absent(doc)

    monkeypatch.setattr(fsync_store, "put_if_absent", _count_put)
    fsync_ledger = tmp_path / "fsync-fail.jsonl"

    def _fail_ledger_append(_self, _record):
        raise bc.LedgerWriteError("ledger_append_failed")

    monkeypatch.setattr(
        bc.ExclusiveLedgerHandle, "_write_record_bytes", _fail_ledger_append
    )
    fsync_res = bc.run_manifest_migration(
        store=fsync_store,
        manifest=manifest,
        roots=roots,
        batch_id="fsync-fail",
        strict_put_if_absent=True,
        ledger_out=fsync_ledger,
    )
    monkeypatch.undo()
    assert fsync_res["stopped_reason"] == "ledger_append_failed"
    assert calls["put"] == 0

    # 4. Mode-scoped & identity-bound resume + resolved_by_rollback + partial_rollback recovery
    good_store = InMemoryCouchDBSourceStore(db_name="transcript_source", instance_start_time="inst-1")
    mixed_ledger = tmp_path / "mixed.jsonl"
    # Simulate partial write on u1, then dry_run/validate/classify error rows appended (must NOT clear/block!)
    bc.run_manifest_migration(
        store=good_store,
        manifest=manifest,
        roots=roots,
        batch_id="m-b1",
        offset=0,
        batch_size=1,
        strict_put_if_absent=True,
        ledger_out=mixed_ledger,
    )
    # Wrong DB / wrong manifest rejected on resume
    with pytest.raises(ValueError, match="resume_ledger_db_mismatch"):
        bc.select_manifest_entries(
            manifest,
            resume_ledger_path=mixed_ledger,
            expected_db_fingerprint={"db_name": "other_db", "url_fingerprint": "x", "db_instance_id": "inst-1"},
        )
    other_m_path, _, _ = _build_codex_manifest(tmp_path / "other_m", ("u1",))
    with pytest.raises(ValueError, match="resume_ledger_manifest_mismatch"):
        bc.select_manifest_entries(bc.load_target_manifest(other_m_path), resume_ledger_path=mixed_ledger)

    # Append validate_only error row & classify error row (must NOT block resume!)
    bc.append_ledger_entry(
        mixed_ledger,
        bc._ledger_entry(
            mode="validate_only",
            batch_id="",
            entry_seq=2,
            provider="codex",
            session_id_hash=entries[1]["session_id_hash"],
            status="error",
            error_class="transient_validate_err",
            dry_run=True,
        ),
    )
    selected_ok, meta_ok = bc.select_manifest_entries(
        manifest,
        resume_ledger_path=mixed_ledger,
        expected_db_fingerprint=bc._db_fingerprint_from_store(good_store),
    )
    assert meta_ok["skipped_already_imported"] == 1 and len(selected_ok) == 1

    # Simulated prior partial_rollback + existing tombstone -> dry-run plans remaining 2 docs cleanly;
    # resolved_by_rollback allows resume while partial_rollback / rollback_doc_deleted block resume.
    u1_sid = entries[0]["session_id_hash"]
    cov_id = dm.coverage_manifest_doc_id(u1_sid)
    good_store.delete(cov_id)
    partial_ledger = tmp_path / "partial-rb.jsonl"
    partial_ledger.write_text(mixed_ledger.read_text(encoding="utf-8"), encoding="utf-8")
    bc.append_ledger_entry(
        partial_ledger,
        bc._ledger_entry(
            mode="rollback",
            batch_id="rb-part",
            entry_seq=1,
            provider="codex",
            session_id_hash=u1_sid,
            status="rollback_doc_deleted",
            doc_id=cov_id,
            doc_type=dm.SourceDocType.COVERAGE_MANIFEST,
            rev="1-tomb",
            manifest_sha256=manifest.manifest_sha256,
            db_fingerprint=bc._db_fingerprint_from_store(good_store),
            event="rollback_doc_deleted",
        ),
    )
    bc.append_ledger_entry(
        partial_ledger,
        bc._ledger_entry(
            mode="rollback",
            batch_id="rb-part",
            entry_seq=1,
            provider="codex",
            session_id_hash=u1_sid,
            status="partial_rollback",
            deleted_doc_ids=[cov_id],
            remaining_doc_ids=[dm.session_doc_id(u1_sid)],
            manifest_sha256=manifest.manifest_sha256,
            db_fingerprint=bc._db_fingerprint_from_store(good_store),
            event="rollback_session_summary",
        ),
    )
    part_dry = bc.run_rollback_ledger(store=good_store, ledger_path=partial_ledger, dry_run=True)
    assert part_dry["status"] == "ok"
    assert part_dry["docs_already_deleted"] == 1
    assert part_dry["would_delete_docs"] == 2
    with pytest.raises(ValueError, match="resume_blocked_unresolved_partial_or_conflict"):
        bc.select_manifest_entries(
            manifest,
            resume_ledger_path=partial_ledger,
            expected_db_fingerprint=bc._db_fingerprint_from_store(good_store),
        )

    bc.append_ledger_entry(
        partial_ledger,
        bc._ledger_entry(
            mode="rollback",
            batch_id="rb-part",
            entry_seq=1,
            provider="codex",
            session_id_hash=u1_sid,
            status="resolved_by_rollback",
            deleted_doc_ids=[cov_id, dm.session_doc_id(u1_sid)],
            manifest_sha256=manifest.manifest_sha256,
            db_fingerprint=bc._db_fingerprint_from_store(good_store),
            event="rollback_session_summary",
        ),
    )
    resumed_after_rb, meta_after_rb = bc.select_manifest_entries(
        manifest,
        resume_ledger_path=partial_ledger,
        expected_db_fingerprint=bc._db_fingerprint_from_store(good_store),
    )
    assert len(resumed_after_rb) == 2
    assert meta_after_rb["skipped_already_imported"] == 0


def test_per_put_rate_limit_intra_deadline_cli_errors_and_successor_revisions(tmp_path):
    # 1. Per-PUT rate limiting inside a SINGLE multi-chunk session
    big_root = tmp_path / "big_codex"
    big_file = big_root / "big1.jsonl"
    big_text = " ".join(f"word{i}" for i in range(4500))  # produces multiple chunks
    _write_codex_jsonl(big_file, "big-01", user_text=big_text)
    big_sid = dm.build_session_id_hash("codex", "big-01")
    big_entry = {
        "entry_seq": 1,
        "provider": "codex",
        "session_id_hash": big_sid,
        "canonical_locator_hash": dm.sha256_hash(str(big_file)),
        "pre_classification": "NEW",
        "source_files": [
            {
                "root_alias": "codex",
                "relative_path": "big1.jsonl",
                "format": "jsonl",
                "compression": "none",
                "byte_size": int(big_file.stat().st_size),
                "mtime_ns": int(big_file.stat().st_mtime_ns),
                "raw_sha256": bc.compute_file_sha256(big_file),
            }
        ],
    }
    big_m_path = tmp_path / "big-m.json"
    big_m_path.write_text(
        json.dumps(
            bc.build_target_manifest_payload(
                provider="codex",
                wave="big",
                root_aliases=["codex"],
                entries=[big_entry],
                created_at_utc="2026-06-17T00:00:00Z",
            )
        ),
        encoding="utf-8",
    )
    big_m = bc.load_target_manifest(big_m_path)
    sleeps: list[float] = []
    now = [0.0]

    def _mono():
        now[0] += 0.005
        return now[0]

    def _sleep(sec):
        sleeps.append(sec)
        now[0] += sec

    big_store = InMemoryCouchDBSourceStore()
    big_res = bc.run_manifest_migration(
        store=big_store,
        manifest=big_m,
        roots={"codex": big_root},
        batch_id="big-rate",
        max_writes_per_sec=10.0,
        strict_put_if_absent=True,
        ledger_out=tmp_path / "big-ledger.jsonl",
        sleep_fn=_sleep,
        monotonic_fn=_mono,
    )
    assert big_res["status"] == "ok"
    assert big_res["docs_written"] >= 4
    assert len(sleeps) == big_res["docs_written"] - 1

    # 2. Intra-session deadline aborts BEFORE 1st write cleanly, OR MID-session leaving partial_write_aborted
    dl0_now = [0.0]

    def _dl0_mono():
        dl0_now[0] += 0.4
        return dl0_now[0]

    dl0_store = InMemoryCouchDBSourceStore()
    dl0_res = bc.run_manifest_migration(
        store=dl0_store,
        manifest=big_m,
        roots={"codex": big_root},
        batch_id="big-dl0",
        timeout_seconds=1.0,
        strict_put_if_absent=True,
        ledger_out=tmp_path / "dl0-ledger.jsonl",
        monotonic_fn=_dl0_mono,
    )
    assert dl0_res["status"] == "error"
    assert dl0_res["docs_written"] == 0
    assert dl0_res["stopped_reason"] == "timeout_seconds_exceeded"
    dl0_selected, dl0_meta = bc.select_manifest_entries(
        big_m,
        resume_ledger_path=tmp_path / "dl0-ledger.jsonl",
        expected_db_fingerprint=bc._db_fingerprint_from_store(dl0_store),
    )
    assert len(dl0_selected) == 1
    assert dl0_meta["skipped_already_imported"] == 0

    dl_now = [0.0]

    def _dl_mono():
        dl_now[0] += 0.15
        return dl_now[0]

    dl_store = InMemoryCouchDBSourceStore()
    dl_res = bc.run_manifest_migration(
        store=dl_store,
        manifest=big_m,
        roots={"codex": big_root},
        batch_id="big-dl",
        timeout_seconds=0.8,
        strict_put_if_absent=True,
        ledger_out=tmp_path / "dl-ledger.jsonl",
        monotonic_fn=_dl_mono,
    )
    assert dl_res["status"] == "error"
    assert dl_res["docs_written"] >= 1
    assert dl_res["partial_write_aborted"] == 1
    assert dl_res["stopped_reason"] == "partial_write_aborted"

    # 3. Conflicting CLI flags (--stop-on-error + --max-errors 2 -> exit 2) and non-1 max-errors working
    conflict_exit = cli.main(["--stop-on-error", "--max-errors", "2", "--dry-run"])
    assert conflict_exit == 2

    m2_path, m2_roots, m2_entries = _build_codex_manifest(tmp_path / "m2", ("e1", "e2", "e3"))
    (m2_roots["codex"] / "e1.jsonl").write_text("tampered1\n", encoding="utf-8")
    (m2_roots["codex"] / "e2.jsonl").write_text("tampered2\n", encoding="utf-8")
    m2 = bc.load_target_manifest(m2_path)
    err_cap_res = bc.run_manifest_migration(
        store=InMemoryCouchDBSourceStore(),
        manifest=m2,
        roots=m2_roots,
        batch_id="err-cap",
        strict_put_if_absent=True,
        stop_on_error=False,
        max_errors=2,
        ledger_out=tmp_path / "err-cap.jsonl",
    )
    assert err_cap_res["errors"] == 2
    assert err_cap_res["processed"] == 2
    assert err_cap_res["stopped_reason"] == "error_threshold_reached"

    # 4. Successor reconcile writes captured in written_revisions + written_records (OMP #1)
    succ_store = InMemoryCouchDBSourceStore()
    orig_file = m2_roots["codex"] / "e3.jsonl"
    # Seed initial revision + publish pointer AFTER first origin PUT via store wrapper
    first_res = import_historical_source(
        locator=cli.build_source_locator("codex", orig_file),
        store=succ_store,
    )
    assert first_res.status == ImportStatus.IMPORTED

    class _RacePublishStore:
        def __init__(self, wrapped, sid):
            self._wrapped = wrapped
            self._sid = sid
            self._armed = True

        def __getattr__(self, name):
            return getattr(self._wrapped, name)

        def put(self, document):
            res = self._wrapped.put(document)
            if self._armed and document.get("doc_type") == dm.SourceDocType.TRANSCRIPT_SESSION:
                self._armed = False
                activate_source_revision(store=self._wrapped, session_id_hash=self._sid)
            return res

    race_pub_store = _RacePublishStore(succ_store, m2_entries[2]["session_id_hash"])
    _write_codex_jsonl(orig_file, "e3", user_text="Updated turn text for successor")
    succ_res = import_historical_source(
        locator=cli.build_source_locator("codex", orig_file),
        store=race_pub_store,
    )
    assert succ_res.status == ImportStatus.IMPORTED
    assert "successor_activated" in succ_res.notes
    written_types = {doc_type for _, doc_type, _ in succ_res.written_revisions}
    assert dm.SourceDocType.ACTIVE_SOURCE_REVISION in written_types
    assert dm.SourceDocType.SOURCE_REVISION_MANIFEST in written_types
    assert dm.SourceDocType.SOURCE_REVISION_MEMBER in written_types
    assert dm.SourceDocType.COVERAGE_MANIFEST in written_types


def test_cli_rollback_approval_limit_wrong_db_resume_tombstone_gen_and_http_ref_guard(
    tmp_path, monkeypatch
):
    # 1. CLI --rollback-ledger dry-run rejects ledger exceeding approved limits.max_docs (exit 1);
    # live CLI --rollback-ledger exits 2 (rollback_live_disabled_in_pr1)
    manifest_path, roots, entries = _build_codex_manifest(tmp_path, ("c1",))
    manifest = bc.load_target_manifest(manifest_path)
    store1 = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-a",
        base_url="http://127.0.0.1:15984",
    )
    mig_ledger = tmp_path / "mig-c1.jsonl"
    bc.run_manifest_migration(
        store=store1,
        manifest=manifest,
        roots=roots,
        batch_id="c1-b1",
        strict_put_if_absent=True,
        ledger_out=mig_ledger,
    )
    assert bc.inspect_rollback_ledger_counts(mig_ledger) == {"sessions": 1, "docs": 3}

    monkeypatch.setattr(cli, "build_store_from_env", lambda **_kwargs: store1)
    monkeypatch.setenv("COUCHDB_URL", "http://127.0.0.1:15984")
    monkeypatch.setenv("COUCHDB_DB", "transcript_source")

    rb_over_app = tmp_path / "rb-over.json"
    rb_over_argv = [
        "--rollback-ledger",
        str(mig_ledger),
        "--dry-run",
        "--batch-id",
        "rb-over-1",
        "--approval",
        str(rb_over_app),
    ]
    _write_v2_approval(
        rb_over_app,
        operation=cli.MIGRATION_ROLLBACK_OPERATION,
        argv=rb_over_argv,
        instance_start_time="inst-a",
        manifest_sha256=bc.compute_file_sha256(mig_ledger),
        batch_id="rb-over-1",
        max_docs=2,  # ledger has 3 docs
    )
    assert cli.main(rb_over_argv) == 1
    assert store1.get(dm.session_doc_id(entries[0]["session_id_hash"])) is not None
    assert cli.main(["--rollback-ledger", str(mig_ledger), "--ledger-out", str(tmp_path / "live-rb.jsonl")]) == 2

    # 2. CLI --target-manifest --resume-from-ledger rejects ledger from a different DB instance (exit 2)
    store2 = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-other",
        base_url="http://127.0.0.1:15984",
    )
    monkeypatch.setattr(cli, "build_store_from_env", lambda **_kwargs: store2)
    m2_path, m2_roots, _ = _build_codex_manifest(tmp_path / "m2", ("c2",))
    res_app = tmp_path / "res-other.json"
    res_argv = [
        "--target-manifest",
        str(manifest_path),
        "--source-root",
        f"codex={roots['codex']}",
        "--batch-id",
        "c1-b1",
        "--strict-put-if-absent",
        "--resume-from-ledger",
        str(mig_ledger),
        "--ledger-out",
        str(tmp_path / "res-other-out.jsonl"),
        "--approval",
        str(res_app),
    ]
    _write_v2_approval(
        res_app,
        argv=res_argv,
        instance_start_time="inst-other",
        manifest_sha256=manifest.manifest_sha256,
        batch_id="c1-b1",
    )
    assert cli.main(res_argv) == 2

    # 3. Modified-then-deleted tombstone (gen == created_gen + 2) blocks dry-run rollback as rev_moved
    tomb_store = InMemoryCouchDBSourceStore()
    tomb_ledger = tmp_path / "tomb-mig.jsonl"
    bc.run_manifest_migration(
        store=tomb_store,
        manifest=manifest,
        roots=roots,
        batch_id="tomb-b1",
        strict_put_if_absent=True,
        ledger_out=tomb_ledger,
    )
    cov_doc = tomb_store.get(dm.coverage_manifest_doc_id(entries[0]["session_id_hash"]))
    cov_doc["modified_by_other"] = True
    tomb_store.put(cov_doc)  # rev -> 2-...
    tomb_store.delete(cov_doc["_id"])  # tombstone rev -> 3-deleted (created_gen=1, deleted_gen=3)
    tomb_rb = bc.run_rollback_ledger(
        store=tomb_store,
        ledger_path=tomb_ledger,
        dry_run=True,
    )
    assert tomb_rb["blocked_reasons"] == {"rollback_blocked_rev_moved": 1}
    assert tomb_rb["docs_deleted"] == 0

    # 4. CouchDBHttpSourceStore delete_if_revision(..., require_no_downstream_refs=True) blocks on ref
    fake = _FakeCouchTransport(db_name="transcript_source", start_time="1700000999")
    http_store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984",
        db="transcript_source",
        transport=fake,
    )
    sid_h, sess_h, _, _ = _make_session_docs("codex", "http-ref-guard")
    sess_rev = http_store.put_if_absent(sess_h).rev
    http_store.put_if_absent(
        {
            "_id": dm.retention_manifest_doc_id(sid_h),
            "doc_type": dm.SourceDocType.RETENTION_MANIFEST,
            "session_id_hash": sid_h,
        }
    )
    with pytest.raises(SourceStoreConflict, match="downstream reference"):
        http_store.delete_if_revision(
            sess_h["_id"],
            expected_rev=sess_rev,
            require_no_downstream_refs=True,
        )
    assert http_store.get(sess_h["_id"]) is not None


# --- 10. Round-3 Terra + OMP Final Blocker & Major Regressions ---


def test_round3_terra_live_rollback_disabled_and_single_snapshot_dry_run(
    tmp_path, monkeypatch, capsys
):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path, ("snap1", "snap2"))
    manifest = bc.load_target_manifest(manifest_path)
    store = InMemoryCouchDBSourceStore()
    ledger_path = tmp_path / "snap-ledger.jsonl"
    bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="snap-mig",
        strict_put_if_absent=True,
        ledger_out=ledger_path,
    )

    # 1. Live CLI --rollback-ledger disabled in PR1 (exit 2)
    capsys.readouterr()
    live_exit = cli.main(
        [
            "--rollback-ledger",
            str(ledger_path),
            "--ledger-out",
            str(tmp_path / "rb-live-out.jsonl"),
        ]
    )
    live_out = json.loads(capsys.readouterr().out)
    assert live_exit == 2
    assert live_out["error_class"] == "rollback_live_disabled_in_pr1"
    assert live_out["mutation_performed"] is False

    # 2. Single-open snapshot in dry-run CLI: swap file on disk right after snapshot read;
    # approval & planning still use exact initial snapshot opened once.
    monkeypatch.setenv("COUCHDB_URL", "http://127.0.0.1:15984")
    monkeypatch.setenv("COUCHDB_DB", "transcript_source")
    orig_snap = bc.read_verified_ledger_snapshot(ledger_path)
    app_path = tmp_path / "dry-rb-app.json"
    dry_argv = [
        "--rollback-ledger",
        str(ledger_path),
        "--dry-run",
        "--batch-id",
        "rb-dry-snap",
        "--approval",
        str(app_path),
    ]
    _write_v2_approval(
        app_path,
        operation=cli.MIGRATION_ROLLBACK_OPERATION,
        argv=dry_argv,
        instance_start_time="any",
        manifest_sha256=orig_snap.sha256,
        batch_id="rb-dry-snap",
    )

    open_count = [0]
    orig_snapshot_fn = bc.read_verified_ledger_snapshot

    def _spy_single_snapshot(path):
        open_count[0] += 1
        snap = orig_snapshot_fn(path)
        if Path(path) == ledger_path:
            ledger_path.write_text('{"corrupt_swapped": true\n', encoding="utf-8")
        return snap

    monkeypatch.setattr(cli, "read_verified_ledger_snapshot", _spy_single_snapshot)
    monkeypatch.setattr(bc, "read_verified_ledger_snapshot", _spy_single_snapshot)
    capsys.readouterr()
    dry_exit = cli.main(dry_argv)
    dry_out = json.loads(capsys.readouterr().out)
    monkeypatch.undo()

    assert dry_exit == 0
    assert open_count[0] == 1
    assert dry_out["ledger_sha256"] == orig_snap.sha256
    assert dry_out["ledger_target_sessions"] == 2
    assert dry_out["ledger_target_docs"] == 6
    assert dry_out["would_delete_docs"] == 0  # offline InMemoryStore is empty -> already missing
    assert dry_out["docs_already_missing"] == 6
    assert dry_out["store_mode"] == "offline_empty_in_memory"
    assert dry_out["live_db_inspected"] is False
    assert "empty_in_memory_store" in dry_out["missing_status_note"]
    assert dry_out["mutation_performed"] is False

    # Passing pre-captured snapshot directly does zero filesystem re-opens & validates sha256 mismatch
    mismatch_res = bc.run_rollback_ledger(
        store=store,
        ledger_snapshot=orig_snap,
        expected_ledger_sha256=dm.sha256_hash("wrong"),
        dry_run=True,
    )
    assert mismatch_res["error_class"] == "rollback_ledger_sha256_mismatch"

    # Symlinked ledger path rejected by single-open O_NOFOLLOW
    sym_ledger = tmp_path / "sym-ledger.jsonl"
    real_ledger = tmp_path / "real-ledger.jsonl"
    real_ledger.write_text(orig_snap.raw_bytes.decode("utf-8"), encoding="utf-8")
    sym_ledger.symlink_to(real_ledger)
    with pytest.raises(ValueError, match="ledger_symlink_rejected"):
        bc.read_verified_ledger_snapshot(sym_ledger)


def test_round3_terra_shared_max_docs_budget_and_resume_allowlist(tmp_path):
    # 1. Shared max_docs budget enforced BEFORE every PUT including successor reconcile writes
    manifest_path, roots, entries = _build_codex_manifest(tmp_path / "budget", ("mb1",))
    manifest = bc.load_target_manifest(manifest_path)
    sid = entries[0]["session_id_hash"]
    planned_mb1 = plan_historical_source(
        locator=cli.build_source_locator("codex", roots["codex"] / "mb1.jsonl")
    )
    inner_store = InMemoryCouchDBSourceStore()
    prior_chunk = dm.build_conversation_chunk_document(
        chunk=TranscriptChunk.from_text(
            chunk_id="chunk_prior",
            session_id_hash=sid,
            provider="codex",
            project=planned_mb1.resolution.project,
            turn_start_index=0,
            turn_end_index=1,
            text="prior chunk body for concurrent revision",
        )
    )
    inner_store.put(prior_chunk)

    class _ConcurrentPointerStore:
        def __init__(self, wrapped):
            self._wrapped = wrapped
            self._armed = True
            self.writes_received = 0

        def __getattr__(self, name):
            return getattr(self._wrapped, name)

        def put_if_absent(self, document):
            self.writes_received += 1
            res = self._wrapped.put_if_absent(document)
            if self._armed and document.get("doc_type") == dm.SourceDocType.TRANSCRIPT_SESSION:
                self._armed = False
                activate_source_revision(
                    store=self._wrapped,
                    session_id_hash=sid,
                    source_document_ids=[dm.session_doc_id(sid), prior_chunk["_id"]],
                )
            return res

    budget_store = _ConcurrentPointerStore(inner_store)
    budget_ledger = tmp_path / "shared-budget.jsonl"
    # Upfront plan counts 3 docs (<= 4), so migration starts. Successor reconcile adds
    # member/member/manifest/... pushing total > 4 -> stops BEFORE 5th actual PUT.
    budget_res = bc.run_manifest_migration(
        store=budget_store,
        manifest=manifest,
        roots=roots,
        batch_id="shared-budget-b1",
        strict_put_if_absent=True,
        max_docs=4,
        ledger_out=budget_ledger,
    )
    assert budget_res["status"] == "error"
    assert budget_res["docs_written"] == 4
    assert budget_store.writes_received == 4
    assert budget_res["partial_write_aborted"] == 1
    assert budget_res["stopped_reason"] == "max_docs_reached"
    with pytest.raises(ValueError, match="resume_blocked_unresolved_partial_or_conflict"):
        bc.select_manifest_entries(
            manifest,
            resume_ledger_path=budget_ledger,
            expected_db_fingerprint=bc._db_fingerprint_from_store(inner_store),
        )

    # 2. Resume allowlist fails closed on unknown statuses, readback variants, and rollback_doc_deleted
    m2_path, m2_roots, m2_entries = _build_codex_manifest(tmp_path / "allow", ("al1",))
    m2 = bc.load_target_manifest(m2_path)
    al_store = InMemoryCouchDBSourceStore()
    al_fp = bc._db_fingerprint_from_store(al_store)
    for bad_mode, bad_status in (
        ("migration", "unknown_future_state"),
        ("migration", ""),
        ("migration", "readback_verification_failed:http_503"),
        ("migration", "couchdb_http_503"),
        ("migration", "readback_couchdb_error"),
        ("rollback", "rollback_doc_deleted"),
        ("resolve_uncertain", "blocked_uncertain_present"),
    ):
        bad_ledger = tmp_path / f"bad-{bad_mode}-{len(bad_status)}.jsonl"
        bc.append_ledger_entry(
            bad_ledger,
            bc._ledger_entry(
                mode=bad_mode,
                batch_id="b1",
                entry_seq=1,
                provider="codex",
                session_id_hash=m2_entries[0]["session_id_hash"],
                status=bad_status,
                manifest_sha256=m2.manifest_sha256,
                db_fingerprint=al_fp,
            ),
        )
        with pytest.raises(ValueError, match="resume_blocked_unresolved_partial_or_conflict"):
            bc.select_manifest_entries(m2, resume_ledger_path=bad_ledger, expected_db_fingerprint=al_fp)

    # Readback CouchDB 503 during live migration produces blocking row and blocks resume
    class _FailReadbackStore:
        def __init__(self, wrapped):
            self._wrapped = wrapped
            self._fail_next_status = False

        def __getattr__(self, name):
            return getattr(self._wrapped, name)

        def put_if_absent(self, document):
            res = self._wrapped.put_if_absent(document)
            if document.get("doc_type") == dm.SourceDocType.COVERAGE_MANIFEST:
                self._fail_next_status = True
            return res

        def get_many_status(self, doc_ids, **kwargs):
            if self._fail_next_status:
                raise CouchDBError("readback 503", status_code=503)
            return self._wrapped.get_many_status(doc_ids, **kwargs)

    rb503_ledger = tmp_path / "rb503.jsonl"
    rb503_res = bc.run_manifest_migration(
        store=_FailReadbackStore(InMemoryCouchDBSourceStore()),
        manifest=m2,
        roots=m2_roots,
        batch_id="rb503-b1",
        strict_put_if_absent=True,
        ledger_out=rb503_ledger,
    )
    assert rb503_res["stopped_reason"] == "readback_verification_failed"
    with pytest.raises(ValueError, match="resume_blocked_unresolved_partial_or_conflict"):
        bc.select_manifest_entries(m2, resume_ledger_path=rb503_ledger)


def test_round3_terra_root_symlink_race_and_live_new_only(tmp_path, monkeypatch):
    # 1. Root symlink rejected WITHOUT relying on Path.is_symlink()
    outside = tmp_path / "outside_root"
    outside.mkdir()
    outside_src = outside / "sroot.jsonl"
    _write_codex_jsonl(outside_src, "sroot")
    sym_root = tmp_path / "sym_root"
    sym_root.symlink_to(outside)
    m_sym_p = tmp_path / "m-sym-root.json"
    st = outside_src.stat()
    m_sym_p.write_text(
        json.dumps(
            bc.build_target_manifest_payload(
                provider="codex",
                wave="symroot",
                root_aliases=["codex"],
                entries=[
                    {
                        "entry_seq": 1,
                        "provider": "codex",
                        "session_id_hash": dm.build_session_id_hash("codex", "sroot"),
                        "canonical_locator_hash": dm.sha256_hash("sroot"),
                        "pre_classification": "NEW",
                        "source_files": [
                            {
                                "root_alias": "codex",
                                "relative_path": "sroot.jsonl",
                                "format": "jsonl",
                                "compression": "none",
                                "byte_size": int(st.st_size),
                                "mtime_ns": int(st.st_mtime_ns),
                                "raw_sha256": bc.compute_file_sha256(outside_src),
                            }
                        ],
                    }
                ],
                created_at_utc="2026-06-17T00:00:00Z",
            )
        ),
        encoding="utf-8",
    )
    m_sym = bc.load_target_manifest(m_sym_p)
    monkeypatch.setattr(Path, "is_symlink", lambda _self: False)
    with pytest.raises(ValueError, match="manifest_source_symlink_rejected"):
        bc.read_verified_manifest_source(m_sym.entries[0], {"codex": sym_root})
    monkeypatch.undo()

    # Ancestor symlink before root rejected too
    anc_sym = tmp_path / "anc_sym"
    real_parent = tmp_path / "real_parent"
    (real_parent / "inner").mkdir(parents=True)
    anc_sym.symlink_to(real_parent)
    with pytest.raises(ValueError, match="manifest_source_symlink_rejected"):
        bc.read_verified_manifest_source(m_sym.entries[0], {"codex": anc_sym / "inner"})

    # Mid-traversal swap race replacing root dir right as os.open walks into it
    swap_parent = tmp_path / "swap_parent"
    swap_parent.mkdir()
    target_root = swap_parent / "codex_swap"
    target_root.mkdir()
    _write_codex_jsonl(target_root / "sroot.jsonl", "sroot")
    orig_os_open = os.open

    def _swap_root_during_open(path, flags, mode=0o777, *, dir_fd=None):
        if path == "codex_swap" and dir_fd is not None:
            for item in target_root.iterdir():
                item.unlink()
            target_root.rmdir()
            target_root.symlink_to(outside)
        return (
            orig_os_open(path, flags, mode, dir_fd=dir_fd)
            if dir_fd is not None
            else orig_os_open(path, flags, mode)
        )

    monkeypatch.setattr(os, "open", _swap_root_during_open)
    with pytest.raises(ValueError, match="manifest_source_symlink_rejected"):
        bc.read_verified_manifest_source(m_sym.entries[0], {"codex": target_root})
    monkeypatch.undo()

    # 2. Live migration requires pre_classification == "NEW" (UNCLASSIFIED blocked with non-blocking precheck_blocked)
    unclass_path, u_roots, _ = _build_codex_manifest(
        tmp_path / "unclass", ("u1",), pre_classification="UNCLASSIFIED"
    )
    unclass_m = bc.load_target_manifest(unclass_path)
    # Dry-run permits UNCLASSIFIED
    dry_u = bc.run_manifest_migration(
        store=InMemoryCouchDBSourceStore(),
        manifest=unclass_m,
        roots=u_roots,
        batch_id="u-dry",
        dry_run=True,
    )
    assert dry_u["status"] == "ok"

    # Live rejects UNCLASSIFIED before any PUT, recording status="precheck_blocked" (non-blocking for resume)
    live_u_ledger = tmp_path / "u-live.jsonl"
    live_u_store = InMemoryCouchDBSourceStore()
    live_u = bc.run_manifest_migration(
        store=live_u_store,
        manifest=unclass_m,
        roots=u_roots,
        batch_id="u-live",
        strict_put_if_absent=True,
        ledger_out=live_u_ledger,
    )
    assert live_u["status"] == "error"
    assert live_u["stopped_reason"] == "pre_classification_blocked"
    assert live_u["docs_written"] == 0
    rows = bc.load_ledger_entries(live_u_ledger)
    assert rows[-1]["status"] == "precheck_blocked"
    assert rows[-1]["failed_stage"] == "precheck"
    selected_after, meta_after = bc.select_manifest_entries(
        unclass_m,
        resume_ledger_path=live_u_ledger,
        expected_db_fingerprint=bc._db_fingerprint_from_store(live_u_store),
    )
    assert len(selected_after) == 1
    assert meta_after["skipped_already_imported"] == 0


def test_round3_omp_rate_cap_resolve_uncertain_root_aliases_and_plan_oserror(
    tmp_path, monkeypatch, capsys
):
    # 1. Rate cap 0 / negative / NaN / inf rejected in approval, CLI (exit 2), limiter, and migration
    manifest_path, roots, entries = _build_codex_manifest(tmp_path / "omp", ("o1", "o2"))
    manifest = bc.load_target_manifest(manifest_path)
    app_p = _write_v2_approval(
        tmp_path / "rate-app.json",
        argv=["--target-manifest", "x"],
        manifest_sha256=manifest.manifest_sha256,
        batch_id="b1",
        max_writes_per_sec=5.0,
    )
    for bad_rate in (0, 0.0, -2.5, float("nan"), float("inf"), True):
        with pytest.raises(ApprovalError):
            validate_transcript_migration_approval(
                app_p,
                operation=cli.MIGRATION_CLI_OPERATION,
                command_argv=["--target-manifest", "x"],
                couchdb_url_fingerprint=dm.sha256_hash("http://127.0.0.1:15984"),
                couchdb_db="transcript_source",
                couchdb_db_instance_id="in-memory-0",
                target_manifest_sha256=manifest.manifest_sha256,
                batch_id="b1",
                requested_writes_per_sec=bad_rate,
            )
        with pytest.raises(ValueError, match="invalid_max_writes_per_sec"):
            bc._WriteRateLimiter(bad_rate)
        assert bc.run_manifest_migration(
            store=InMemoryCouchDBSourceStore(),
            manifest=manifest,
            roots=roots,
            batch_id="bad-r",
            strict_put_if_absent=True,
            ledger_out=tmp_path / "no.jsonl",
            max_writes_per_sec=bad_rate,
        )["error_class"] == "invalid_max_writes_per_sec"

    for cli_bad_rate in ("0", "-1", "nan", "inf"):
        capsys.readouterr()
        assert cli.main(["--max-writes-per-sec", cli_bad_rate, "--dry-run"]) == 2
        assert json.loads(capsys.readouterr().out)["error_class"] == "invalid_max_writes_per_sec"

    # 2. --resolve-uncertain: read-only get_many_status resolves absent OR keeps present blocked
    class _WriteRefusingReadOnlyStore:
        def __init__(self, wrapped):
            self._wrapped = wrapped

        def get_db_identity(self):
            return self._wrapped.get_db_identity()

        def get_many_status(self, doc_ids, **kwargs):
            return self._wrapped.get_many_status(doc_ids, **kwargs)

        def put(self, *args, **kwargs):
            raise AssertionError("DB write forbidden in --resolve-uncertain")

        def put_if_absent(self, *args, **kwargs):
            raise AssertionError("DB write forbidden in --resolve-uncertain")

        def delete_if_revision(self, *args, **kwargs):
            raise AssertionError("DB delete forbidden in --resolve-uncertain")

    # (a) 1st PUT timed out BEFORE reaching DB -> diagnostic records uncertain_absent_observed
    # AND NEVER unblocks resume (delayed PUT may still be in flight).
    inner_absent = InMemoryCouchDBSourceStore(db_name="transcript_source", instance_start_time="inst-u")

    class _FailBeforeCommitStore:
        def __init__(self, wrapped):
            self._wrapped = wrapped

        def __getattr__(self, name):
            return getattr(self._wrapped, name)

        def put_if_absent(self, _doc):
            raise CouchDBError("gateway timeout before commit", status_code=504)

    u_abs_ledger = tmp_path / "u-abs.jsonl"
    bc.run_manifest_migration(
        store=_FailBeforeCommitStore(inner_absent),
        manifest=manifest,
        roots=roots,
        batch_id="u-abs",
        strict_put_if_absent=True,
        ledger_out=u_abs_ledger,
    )
    with pytest.raises(ValueError, match="resume_blocked_unresolved_partial_or_conflict"):
        bc.select_manifest_entries(manifest, resume_ledger_path=u_abs_ledger)

    monkeypatch.setattr(
        cli, "build_store_from_env", lambda **_kwargs: _WriteRefusingReadOnlyStore(inner_absent)
    )
    capsys.readouterr()
    u_abs_before = u_abs_ledger.read_bytes()
    rc_abs = cli.main(["--resolve-uncertain", "--ledger-out", str(u_abs_ledger)])
    res_abs = json.loads(capsys.readouterr().out)
    assert rc_abs == 0
    assert res_abs["diagnostic_only"] is True
    assert res_abs["unblocks_resume"] is False
    assert res_abs["sessions_absent_observed"] == 1
    assert res_abs["sessions_present_blocked"] == 0
    assert res_abs["mutation_performed"] is False
    assert res_abs["ledger_mutated"] is False
    assert u_abs_ledger.read_bytes() == u_abs_before
    with pytest.raises(ValueError, match="resume_blocked_unresolved_partial_or_conflict"):
        bc.select_manifest_entries(
            manifest,
            resume_ledger_path=u_abs_ledger,
            expected_db_fingerprint=bc._db_fingerprint_from_store(inner_absent),
        )

    # (b) 1st PUT committed THEN dropped response -> DB has doc -> uncertain_present_blocked keeps blocking
    inner_present = InMemoryCouchDBSourceStore(db_name="transcript_source", instance_start_time="inst-p")

    class _CommitThenDropStore:
        def __init__(self, wrapped):
            self._wrapped = wrapped

        def __getattr__(self, name):
            return getattr(self._wrapped, name)

        def put_if_absent(self, document):
            self._wrapped.put_if_absent(document)
            raise CouchDBError("dropped response after commit", status_code=504)

    u_pres_ledger = tmp_path / "u-pres.jsonl"
    bc.run_manifest_migration(
        store=_CommitThenDropStore(inner_present),
        manifest=manifest,
        roots=roots,
        batch_id="u-pres",
        strict_put_if_absent=True,
        ledger_out=u_pres_ledger,
    )
    monkeypatch.setattr(
        cli, "build_store_from_env", lambda **_kwargs: _WriteRefusingReadOnlyStore(inner_present)
    )
    capsys.readouterr()
    u_pres_before = u_pres_ledger.read_bytes()
    rc_pres = cli.main(["--resolve-uncertain", "--ledger-out", str(u_pres_ledger)])
    res_pres = json.loads(capsys.readouterr().out)
    monkeypatch.undo()
    assert rc_pres == 1
    assert res_pres["diagnostic_only"] is True
    assert res_pres["unblocks_resume"] is False
    assert res_pres["sessions_present_blocked"] == 1
    assert res_pres["ledger_mutated"] is False
    assert u_pres_ledger.read_bytes() == u_pres_before
    with pytest.raises(ValueError, match="resume_blocked_unresolved_partial_or_conflict"):
        bc.select_manifest_entries(
            manifest,
            resume_ledger_path=u_pres_ledger,
            expected_db_fingerprint=bc._db_fingerprint_from_store(inner_present),
        )

    # 3. root_aliases builder/loader contract aligned (O5)
    for bad_aliases in ([], {}, [""], ["  "], [123]):
        with pytest.raises(ValueError, match="invalid_root_aliases"):
            bc.build_target_manifest_payload(
                provider="codex",
                wave="empty-aliases",
                root_aliases=bad_aliases,
                entries=[],
                created_at_utc="2026-06-17T00:00:00Z",
            )

    # 4. Planning-stage OSError is contained per item, recorded in ledger, and fails closed on resume (O6)
    real_tempdir = tempfile.TemporaryDirectory
    temp_calls = [0]

    def _fail_first_tempdir(*args, **kwargs):
        temp_calls[0] += 1
        if temp_calls[0] == 1:
            raise OSError("ephemeral planner temp dir unavailable")
        return real_tempdir(*args, **kwargs)

    monkeypatch.setattr(tempfile, "TemporaryDirectory", _fail_first_tempdir)
    oserr_ledger = tmp_path / "plan-oserr.jsonl"
    oserr_store = InMemoryCouchDBSourceStore()
    oserr_res = bc.run_manifest_migration(
        store=oserr_store,
        manifest=manifest,
        roots=roots,
        batch_id="oserr-b1",
        strict_put_if_absent=True,
        stop_on_error=False,
        max_errors=2,
        ledger_out=oserr_ledger,
    )
    monkeypatch.undo()
    assert oserr_res["processed"] == 2
    assert oserr_res["errors"] == 1
    assert oserr_res["imported"] == 1
    oserr_rows = bc.load_ledger_entries(oserr_ledger)
    assert oserr_rows[0]["status"] == "error"
    assert oserr_rows[0]["failed_stage"] == "plan"
    assert oserr_rows[0]["error_class"] == "plan_os_error:OSError"
    with pytest.raises(ValueError, match="resume_blocked_unresolved_partial_or_conflict"):
        bc.select_manifest_entries(manifest, resume_ledger_path=oserr_ledger)


# --- 11. Round-4 Terra 3rd Review Fixes ---


def test_round4_terra_resolve_uncertain_diagnostic_only_and_delayed_put(tmp_path):
    # Delayed PUT: client timed out BEFORE PUT reached DB, operator runs --resolve-uncertain
    # observing missing, THEN delayed PUT lands later -> resume must NEVER be unblocked!
    manifest_path, roots, entries = _build_codex_manifest(tmp_path, ("delay1",))
    manifest = bc.load_target_manifest(manifest_path)
    store = InMemoryCouchDBSourceStore(db_name="transcript_source", instance_start_time="inst-delay")
    delayed_docs: list[dict] = []

    class _DelayedPutStore:
        def __init__(self, wrapped):
            self._wrapped = wrapped

        def __getattr__(self, name):
            return getattr(self._wrapped, name)

        def put_if_absent(self, document):
            delayed_docs.append(dict(document))
            raise CouchDBError("client timeout while PUT still in flight on server", status_code=504)

    ledger = tmp_path / "delayed-ledger.jsonl"
    res = bc.run_manifest_migration(
        store=_DelayedPutStore(store),
        manifest=manifest,
        roots=roots,
        batch_id="delay-b1",
        strict_put_if_absent=True,
        ledger_out=ledger,
    )
    assert res["stopped_reason"] == "write_outcome_uncertain"

    # Point-in-time check before delayed PUT finishes -> absent observed (still BLOCKED, output-only)
    ledger_before_diag = ledger.read_bytes()
    diag1 = bc.run_resolve_uncertain(
        store=store,
        ledger_path=ledger,
        batch_id="delay-b1",
    )
    assert diag1["diagnostic_only"] is True
    assert diag1["unblocks_resume"] is False
    assert diag1["sessions_absent_observed"] == 1
    assert ledger.read_bytes() == ledger_before_diag
    assert diag1["ledger_mutated"] is False
    with pytest.raises(ValueError, match="resume_blocked_unresolved_partial_or_conflict"):
        bc.select_manifest_entries(
            manifest,
            resume_ledger_path=ledger,
            expected_db_fingerprint=bc._db_fingerprint_from_store(store),
            expected_batch_id="delay-b1",
        )

    # Delayed PUT commits asynchronously to CouchDB
    assert len(delayed_docs) == 1
    store.put_if_absent(delayed_docs[0])

    # Subsequent diagnostic inspection observes present -> present blocked (output-only)
    diag2 = bc.run_resolve_uncertain(
        store=store,
        ledger_path=ledger,
        batch_id="delay-b1",
    )
    assert diag2["status"] == "error"
    assert diag2["sessions_present_blocked"] == 1
    assert ledger.read_bytes() == ledger_before_diag
    assert diag2["ledger_mutated"] is False
    with pytest.raises(ValueError, match="resume_blocked_unresolved_partial_or_conflict"):
        bc.select_manifest_entries(
            manifest,
            resume_ledger_path=ledger,
            expected_db_fingerprint=bc._db_fingerprint_from_store(store),
            expected_batch_id="delay-b1",
        )

    # Even a legacy/crafted resolved_uncertain_absent row cannot unblock resume
    legacy_ledger = tmp_path / "legacy-crafted.jsonl"
    bc.append_ledger_entry(
        legacy_ledger,
        bc._ledger_entry(
            mode="resolve_uncertain",
            batch_id="delay-b1",
            entry_seq=1,
            provider="codex",
            session_id_hash=entries[0]["session_id_hash"],
            status="resolved_uncertain_absent",
            manifest_sha256=manifest.manifest_sha256,
            db_fingerprint=bc._db_fingerprint_from_store(store),
        ),
    )
    with pytest.raises(ValueError, match="resume_blocked_unresolved_partial_or_conflict"):
        bc.select_manifest_entries(manifest, resume_ledger_path=legacy_ledger)


def test_round4_terra_strict_all_docs_validation_in_store_classify_and_resolve(tmp_path):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path, ("strict1",))
    manifest = bc.load_target_manifest(manifest_path)
    sid = entries[0]["session_id_hash"]
    req_ids = [
        dm.session_doc_id(sid),
        dm.coverage_manifest_doc_id(sid),
        dm.active_source_revision_pointer_doc_id(sid),
        dm.projection_state_doc_id(sid),
    ]

    bad_payloads = [
        "not_a_dict",
        {"rows": "not_a_list"},
        {"rows": ["bad_row"]},
        {"rows": [{"key": "", "error": "not_found"}]},
        {"rows": [{"key": req_ids[0], "error": "not_found"}]},  # omits remaining requested keys
        {
            "rows": [
                {"key": req_ids[0], "error": "not_found"},
                {"key": req_ids[0], "error": "not_found"},
                {"key": req_ids[1], "error": "not_found"},
                {"key": req_ids[2], "error": "not_found"},
                {"key": req_ids[3], "error": "not_found"},
            ]
        },  # duplicate key
        {
            "rows": [
                *[{"key": k, "error": "not_found"} for k in req_ids],
                {"key": "unexpected:key", "error": "not_found"},
            ]
        },  # unexpected key
        {"rows": [{"key": k, "error": "forbidden"} for k in req_ids]},  # non-not_found error
        {
            "rows": [
                {"id": "wrong_id", "key": req_ids[0], "value": {"rev": "1-a"}},
                *[{"key": k, "error": "not_found"} for k in req_ids[1:]],
            ]
        },  # id != key
        {
            "rows": [
                {"id": req_ids[0], "key": req_ids[0], "value": {"rev": ""}},
                *[{"key": k, "error": "not_found"} for k in req_ids[1:]],
            ]
        },  # empty rev
        {
            "rows": [
                {"id": req_ids[0], "key": req_ids[0], "value": {"rev": "1-a", "deleted": "yes"}},
                *[{"key": k, "error": "not_found"} for k in req_ids[1:]],
            ]
        },  # non-bool deleted
    ]

    for bad_payload in bad_payloads:
        def _bad_transport(method, url, _headers, _body, **_kwargs):
            parsed = urlparse(url)
            parts = [p for p in parsed.path.split("/") if p]
            if method == "GET" and len(parts) == 1:
                return _FakeHttpResponse(
                    200,
                    json.dumps({"db_name": "transcript_source", "instance_start_time": "t1", "update_seq": "1", "doc_count": 0}).encode(),
                    {"content-type": "application/json"},
                )
            if method == "POST" and parts[1:] == ["_all_docs"]:
                return _FakeHttpResponse(
                    200,
                    json.dumps(bad_payload).encode(),
                    {"content-type": "application/json"},
                )
            return _FakeHttpResponse(500, b"{}", {"content-type": "application/json"})

        http_store = CouchDBHttpSourceStore(
            base_url="http://couch.test:5984",
            db="transcript_source",
            transport=_bad_transport,
        )
        with pytest.raises(CouchDBError):
            http_store.get_many_status(req_ids)

    # Both classify and resolve-uncertain fail closed on omitted _all_docs keys
    def _omitted_all_docs_transport(method, url, _headers, body, **_kwargs):
        parsed = urlparse(url)
        parts = [p for p in parsed.path.split("/") if p]
        if method == "GET" and len(parts) == 1:
            return _FakeHttpResponse(
                200,
                json.dumps({"db_name": "transcript_source", "instance_start_time": "t1", "update_seq": "1", "doc_count": 0}).encode(),
                {"content-type": "application/json"},
            )
        if method == "POST" and parts[1:] == ["_all_docs"]:
            keys = json.loads(body.decode("utf-8")).get("keys") or []
            return _FakeHttpResponse(
                200,
                json.dumps({"rows": [{"key": keys[0], "error": "not_found"}] if len(keys) > 1 else []}).encode(),
                {"content-type": "application/json"},
            )
        return _FakeHttpResponse(500, b"{}", {"content-type": "application/json"})

    bad_http_store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984",
        db="transcript_source",
        transport=_omitted_all_docs_transport,
    )
    with pytest.raises(CouchDBError):
        bc.run_classify_targets(store=bad_http_store, manifest=manifest, roots=roots)

    u_ledger = tmp_path / "strict-u.jsonl"
    bc.append_ledger_entry(
        u_ledger,
        bc._ledger_entry(
            mode="migration",
            batch_id="s-b1",
            entry_seq=1,
            provider="codex",
            session_id_hash=sid,
            status="write_intent",
            attempted_doc_ids=[dm.session_doc_id(sid)],
            manifest_sha256=manifest.manifest_sha256,
            db_fingerprint=bc._db_fingerprint_from_store(bad_http_store),
            event="session_write_intent",
        ),
    )
    diag_err = bc.run_resolve_uncertain(store=bad_http_store, ledger_path=u_ledger)
    assert diag_err["status"] == "error"
    assert diag_err["errors"] == 1
    assert diag_err["sessions_absent_observed"] == 0
    assert not any(r.get("status") == "uncertain_absent_observed" for r in bc.load_ledger_entries(u_ledger))


def test_round4_terra_resume_single_snapshot_max_sessions_and_batch_binding(
    tmp_path, monkeypatch, capsys
):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path, ("rbs1", "rbs2", "rbs3"))
    manifest = bc.load_target_manifest(manifest_path)
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-r4",
        base_url="http://127.0.0.1:15984",
    )
    ledger_path = tmp_path / "rbs-ledger.jsonl"
    first_incomplete = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="batch-alpha",
        max_chunks_per_batch=2,
        strict_put_if_absent=True,
        ledger_out=ledger_path,
    )
    assert first_incomplete["errors"] == 0
    assert first_incomplete["stopped_reason"] == "max_chunks_per_batch_reached"
    assert first_incomplete["imported"] == 2
    assert _journal_last_state(ledger_path) == "run_started"

    monkeypatch.setattr(cli, "build_store_from_env", lambda **_kwargs: store)
    monkeypatch.setenv("COUCHDB_URL", "http://127.0.0.1:15984")
    monkeypatch.setenv("COUCHDB_DB", "transcript_source")

    # 1. Batch mismatch rejected on CLI resume AND direct selection (other batch rows cannot influence selection)
    wrong_batch_app = tmp_path / "wrong-batch-app.json"
    wrong_batch_argv = [
        "--target-manifest",
        str(manifest_path),
        "--source-root",
        f"codex={roots['codex']}",
        "--batch-id",
        "batch-beta",
        "--strict-put-if-absent",
        "--resume-from-ledger",
        str(ledger_path),
        "--ledger-out",
        str(ledger_path),
        "--approval",
        str(wrong_batch_app),
    ]
    _write_v2_approval(
        wrong_batch_app,
        argv=wrong_batch_argv,
        instance_start_time=str(store.get_db_identity()["db_instance_id"]),
        manifest_sha256=manifest.manifest_sha256,
        batch_id="batch-beta",
        max_sessions=3,
    )
    capsys.readouterr()
    assert cli.main(wrong_batch_argv) == 2
    assert json.loads(capsys.readouterr().out)["error_class"] == "resume_ledger_batch_id_mismatch"
    assert store.get(dm.session_doc_id(entries[2]["session_id_hash"])) is None

    # 2. Direct execution boundary enforces max_sessions
    over_sess = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="batch-alpha",
        offset=0,
        batch_size=2,
        max_sessions=1,
        strict_put_if_absent=True,
        ledger_out=tmp_path / "over-sess.jsonl",
    )
    assert over_sess["error_class"] == "max_sessions_exceeded"
    assert over_sess["docs_written"] == 0

    # 3. Single resume snapshot in CLI: same-path resume reuses locked handle snapshot without reopening!
    app_ok = tmp_path / "ok-batch-app.json"
    ok_argv = [
        "--target-manifest",
        str(manifest_path),
        "--source-root",
        f"codex={roots['codex']}",
        "--batch-id",
        "batch-alpha",
        "--strict-put-if-absent",
        "--resume-from-ledger",
        str(ledger_path),
        "--ledger-out",
        str(ledger_path),
        "--approval",
        str(app_ok),
    ]
    _write_v2_approval(
        app_ok,
        argv=ok_argv,
        instance_start_time=str(store.get_db_identity()["db_instance_id"]),
        manifest_sha256=manifest.manifest_sha256,
        batch_id="batch-alpha",
        max_sessions=1,
    )

    handle_opens = [0]
    resume_opens = [0]
    orig_open_handle = cli.open_exclusive_ledger_handle
    orig_snap = cli.read_verified_ledger_snapshot

    def _spy_open_handle(path, **kwargs):
        handle = orig_open_handle(path, **kwargs)
        if Path(path) == ledger_path:
            handle_opens[0] += 1
            # Truncate in-place (same inode) right after lock/snapshot capture:
            # without reusing the locked handle snapshot, re-reading would see 0 skipped -> 3 sessions > max_sessions=1!
            ledger_path.write_text("", encoding="utf-8")
        return handle

    def _spy_resume_snap(path):
        resume_opens[0] += 1
        return orig_snap(path)

    monkeypatch.setattr(cli, "open_exclusive_ledger_handle", _spy_open_handle)
    monkeypatch.setattr(cli, "read_verified_ledger_snapshot", _spy_resume_snap)
    monkeypatch.setattr(bc, "read_verified_ledger_snapshot", _spy_resume_snap)
    capsys.readouterr()
    ok_exit = cli.main(ok_argv)
    ok_out = json.loads(capsys.readouterr().out)
    monkeypatch.undo()

    assert ok_exit == 0
    assert handle_opens[0] == 1
    assert resume_opens[0] == 0
    assert ok_out["skipped_already_imported"] == 2
    assert ok_out["selected"] == 1
    assert ok_out["imported"] == 1
    assert store.get(dm.session_doc_id(entries[2]["session_id_hash"])) is not None


# --- 12. Round-5 Terra 4th Review Fixes ---


def test_round5_terra_sticky_unresolved_ledger_cannot_be_masked_by_later_rows(tmp_path):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path, ("r5s1", "r5s2"))
    manifest = bc.load_target_manifest(manifest_path)
    sid1 = entries[0]["session_id_hash"]
    sid2 = entries[1]["session_id_hash"]
    doc1 = dm.session_doc_id(sid1)

    # 1a. write_intent followed by retryable statuses (skipped_timeout_before_write,
    # skipped_max_docs_before_write, precheck_blocked) stays permanently blocked
    for masking_status in (
        "skipped_timeout_before_write",
        "skipped_max_docs_before_write",
        "precheck_blocked",
    ):
        store_1a = InMemoryCouchDBSourceStore(db_name="transcript_source", instance_start_time="inst-r5")
        fp_1a = bc._db_fingerprint_from_store(store_1a)
        ledger_1a = tmp_path / f"mask-{masking_status}.jsonl"
        bc.append_ledger_entry(
            ledger_1a,
            bc._ledger_entry(
                mode="migration",
                batch_id="b-mask",
                entry_seq=1,
                provider="codex",
                session_id_hash=sid1,
                status="write_intent",
                attempted_doc_ids=[doc1],
                manifest_sha256=manifest.manifest_sha256,
                db_fingerprint=fp_1a,
                event="session_write_intent",
            ),
        )
        bc.append_ledger_entry(
            ledger_1a,
            bc._ledger_entry(
                mode="migration",
                batch_id="b-mask",
                entry_seq=1,
                provider="codex",
                session_id_hash=sid1,
                status="write_intent",
                attempted_doc_ids=[doc1],
                doc_id=doc1,
                doc_type=dm.SourceDocType.TRANSCRIPT_SESSION,
                manifest_sha256=manifest.manifest_sha256,
                db_fingerprint=fp_1a,
                event="write_intent",
            ),
        )
        bc.append_ledger_entry(
            ledger_1a,
            bc._ledger_entry(
                mode="migration",
                batch_id="b-mask",
                entry_seq=1,
                provider="codex",
                session_id_hash=sid1,
                status=masking_status,
                manifest_sha256=manifest.manifest_sha256,
                db_fingerprint=fp_1a,
                event="session_summary",
            ),
        )
        with pytest.raises(ValueError, match="resume_blocked_unresolved_partial_or_conflict"):
            bc.select_manifest_entries(
                manifest,
                resume_ledger_path=ledger_1a,
                expected_db_fingerprint=fp_1a,
                expected_batch_id="b-mask",
            )
        if masking_status == "skipped_timeout_before_write":
            diag = bc.run_resolve_uncertain(
                store=store_1a,
                ledger_path=ledger_1a,
                batch_id="b-mask",
            )
            assert diag["sessions_inspected"] == 1
            assert diag["sessions_absent_observed"] == 1

    # 1b. Real WRITE_OUTCOME_UNCERTAIN followed by skipped_timeout_before_write,
    # imported_verified, or resolved_by_rollback still stays blocked (sticky taint)
    inner_u = InMemoryCouchDBSourceStore(db_name="transcript_source", instance_start_time="inst-u")

    class _DropPutStore:
        def __init__(self, wrapped):
            self._wrapped = wrapped

        def __getattr__(self, name):
            return getattr(self._wrapped, name)

        def put_if_absent(self, _doc):
            raise CouchDBError("gateway timeout", status_code=504)

    fp_u = bc._db_fingerprint_from_store(inner_u)
    u_ledger = tmp_path / "u-sticky.jsonl"
    u_res = bc.run_manifest_migration(
        store=_DropPutStore(inner_u),
        manifest=manifest,
        roots=roots,
        batch_id="u-b1",
        strict_put_if_absent=True,
        ledger_out=u_ledger,
    )
    assert u_res["stopped_reason"] == "write_outcome_uncertain"

    for trailing_mode, trailing_status in (
        ("migration", "skipped_timeout_before_write"),
        ("migration", "imported_verified"),
        ("rollback", "resolved_by_rollback"),
    ):
        cand_ledger = tmp_path / f"u-trail-{trailing_status}.jsonl"
        cand_ledger.write_text(u_ledger.read_text(encoding="utf-8"), encoding="utf-8")
        bc.append_ledger_entry(
            cand_ledger,
            bc._ledger_entry(
                mode=trailing_mode,
                batch_id="u-b1",
                entry_seq=1,
                provider="codex",
                session_id_hash=sid1,
                status=trailing_status,
                manifest_sha256=manifest.manifest_sha256,
                db_fingerprint=fp_u,
                event="session_summary" if trailing_mode == "migration" else "rollback_session_summary",
            ),
        )
        with pytest.raises(ValueError, match="resume_blocked_unresolved_partial_or_conflict"):
            bc.select_manifest_entries(
                manifest,
                resume_ledger_path=cand_ledger,
                expected_db_fingerprint=fp_u,
                expected_batch_id="u-b1",
            )

    # 1c. PARTIAL_WRITE_ABORTED followed by skipped_timeout_before_write or imported_verified stays blocked
    for pwa_trailing in ("skipped_timeout_before_write", "imported_verified"):
        pwa_ledger = tmp_path / f"pwa-trail-{pwa_trailing}.jsonl"
        bc.append_ledger_entry(
            pwa_ledger,
            bc._ledger_entry(
                mode="migration",
                batch_id="pwa-b1",
                entry_seq=1,
                provider="codex",
                session_id_hash=sid2,
                status=ImportStatus.PARTIAL_WRITE_ABORTED,
                manifest_sha256=manifest.manifest_sha256,
                db_fingerprint=fp_u,
                event="session_summary",
            ),
        )
        bc.append_ledger_entry(
            pwa_ledger,
            bc._ledger_entry(
                mode="migration",
                batch_id="pwa-b1",
                entry_seq=1,
                provider="codex",
                session_id_hash=sid2,
                status=pwa_trailing,
                manifest_sha256=manifest.manifest_sha256,
                db_fingerprint=fp_u,
                event="session_summary",
            ),
        )
        with pytest.raises(ValueError, match="resume_blocked_unresolved_partial_or_conflict"):
            bc.select_manifest_entries(
                manifest,
                resume_ledger_path=pwa_ledger,
                expected_db_fingerprint=fp_u,
                expected_batch_id="pwa-b1",
            )

    # 1d. Abandoned write_intent followed by a full second clean attempt still stays blocked
    crashed_then_ok = tmp_path / "crashed-then-ok.jsonl"
    bc.append_ledger_entry(
        crashed_then_ok,
        bc._ledger_entry(
            mode="migration",
            batch_id="crash-b1",
            entry_seq=1,
            provider="codex",
            session_id_hash=sid1,
            status="write_intent",
            manifest_sha256=manifest.manifest_sha256,
            db_fingerprint=fp_u,
            event="session_write_intent",
        ),
    )
    bc.append_ledger_entry(
        crashed_then_ok,
        bc._ledger_entry(
            mode="migration",
            batch_id="crash-b1",
            entry_seq=1,
            provider="codex",
            session_id_hash=sid1,
            status="write_intent",
            doc_id=doc1,
            doc_type=dm.SourceDocType.TRANSCRIPT_SESSION,
            manifest_sha256=manifest.manifest_sha256,
            db_fingerprint=fp_u,
            event="write_intent",
        ),
    )
    bc.append_ledger_entry(
        crashed_then_ok,
        bc._ledger_entry(
            mode="migration",
            batch_id="crash-b1",
            entry_seq=1,
            provider="codex",
            session_id_hash=sid1,
            status="write_intent",
            manifest_sha256=manifest.manifest_sha256,
            db_fingerprint=fp_u,
            event="session_write_intent",
        ),
    )
    bc.append_ledger_entry(
        crashed_then_ok,
        bc._ledger_entry(
            mode="migration",
            batch_id="crash-b1",
            entry_seq=1,
            provider="codex",
            session_id_hash=sid1,
            status="write_confirmed",
            doc_id=doc1,
            doc_type=dm.SourceDocType.TRANSCRIPT_SESSION,
            rev="1-done01",
            mutation_kind="created",
            manifest_sha256=manifest.manifest_sha256,
            db_fingerprint=fp_u,
            event="write_confirmed",
        ),
    )
    bc.append_ledger_entry(
        crashed_then_ok,
        bc._ledger_entry(
            mode="migration",
            batch_id="crash-b1",
            entry_seq=1,
            provider="codex",
            session_id_hash=sid1,
            status="imported_verified",
            manifest_sha256=manifest.manifest_sha256,
            db_fingerprint=fp_u,
            event="session_summary",
        ),
    )
    with pytest.raises(ValueError, match="resume_blocked_unresolved_partial_or_conflict"):
        bc.select_manifest_entries(
            manifest,
            resume_ledger_path=crashed_then_ok,
            expected_db_fingerprint=fp_u,
            expected_batch_id="crash-b1",
        )

    # 1e. Pre-write timeout (no PUT attempted) emits zero write_intent rows and resumes cleanly
    dl_now = [0.0]

    def _dl_mono():
        dl_now[0] += 0.4
        return dl_now[0]

    pre_dl_ledger = tmp_path / "pre-dl.jsonl"
    pre_dl_store = InMemoryCouchDBSourceStore()
    pre_dl = bc.run_manifest_migration(
        store=pre_dl_store,
        manifest=manifest,
        roots=roots,
        batch_id="pre-dl",
        timeout_seconds=0.5,
        strict_put_if_absent=True,
        ledger_out=pre_dl_ledger,
        monotonic_fn=_dl_mono,
    )
    assert pre_dl["stopped_reason"] == "timeout_seconds_exceeded"
    assert pre_dl["docs_written"] == 0
    pre_dl_rows = bc.load_ledger_entries(pre_dl_ledger)
    assert not any(r.get("status") == "write_intent" for r in pre_dl_rows)
    assert any(r.get("status") == "skipped_timeout_before_write" for r in pre_dl_rows)
    resumed_pre, _ = bc.select_manifest_entries(
        manifest,
        resume_ledger_path=pre_dl_ledger,
        expected_db_fingerprint=bc._db_fingerprint_from_store(pre_dl_store),
        expected_batch_id="pre-dl",
    )
    assert len(resumed_pre) == 2


def test_round5_terra_live_append_prescans_existing_ledger_out_fail_closed(
    tmp_path, monkeypatch, capsys
):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path, ("lps1", "lps2"))
    manifest = bc.load_target_manifest(manifest_path)
    sid1 = entries[0]["session_id_hash"]
    doc1 = dm.session_doc_id(sid1)

    for variant in ("direct_uncertain", "masked_write_intent"):
        store = InMemoryCouchDBSourceStore(
            db_name="transcript_source",
            instance_start_time="inst-lps",
            base_url="http://127.0.0.1:15984",
        )
        put_calls = [0]
        orig_put_absent = store.put_if_absent

        def _counting_put_absent(document):
            put_calls[0] += 1
            return orig_put_absent(document)

        store.put_if_absent = _counting_put_absent  # type: ignore[method-assign]
        fp = bc._db_fingerprint_from_store(store)
        existing_ledger = tmp_path / f"existing-{variant}.jsonl"
        if variant == "direct_uncertain":
            bc.append_ledger_entry(
                existing_ledger,
                bc._ledger_entry(
                    mode="migration",
                    batch_id="old-batch",
                    entry_seq=1,
                    provider="codex",
                    session_id_hash=sid1,
                    status=ImportStatus.WRITE_OUTCOME_UNCERTAIN,
                    manifest_sha256=manifest.manifest_sha256,
                    db_fingerprint=fp,
                    event="session_summary",
                ),
            )
        else:
            bc.append_ledger_entry(
                existing_ledger,
                bc._ledger_entry(
                    mode="migration",
                    batch_id="old-batch",
                    entry_seq=1,
                    provider="codex",
                    session_id_hash=sid1,
                    status="write_intent",
                    doc_id=doc1,
                    doc_type=dm.SourceDocType.TRANSCRIPT_SESSION,
                    manifest_sha256=manifest.manifest_sha256,
                    db_fingerprint=fp,
                    event="write_intent",
                ),
            )
            bc.append_ledger_entry(
                existing_ledger,
                bc._ledger_entry(
                    mode="migration",
                    batch_id="old-batch",
                    entry_seq=1,
                    provider="codex",
                    session_id_hash=sid1,
                    status="skipped_timeout_before_write",
                    manifest_sha256=manifest.manifest_sha256,
                    db_fingerprint=fp,
                    event="session_summary",
                ),
            )

        # Direct run_manifest_migration WITHOUT resume_from_ledger fails closed with 0 writes
        direct_res = bc.run_manifest_migration(
            store=store,
            manifest=manifest,
            roots=roots,
            batch_id="brand-new-batch",
            strict_put_if_absent=True,
            ledger_out=existing_ledger,
        )
        assert direct_res["status"] == "error"
        assert direct_res["error_class"] == "ledger_already_exists"
        assert direct_res["docs_written"] == 0
        assert direct_res["mutation_performed"] is False
        assert put_calls[0] == 0

        # Live CLI WITHOUT --resume-from-ledger fails closed (exit 2, 0 DB writes, no network/approval call)
        monkeypatch.setattr(cli, "build_store_from_env", lambda **_kwargs: (_ for _ in ()).throw(AssertionError("should fail closed before store")))
        app_path = tmp_path / f"app-{variant}.json"
        live_argv = [
            "--target-manifest",
            str(manifest_path),
            "--source-root",
            f"codex={roots['codex']}",
            "--batch-id",
            "brand-new-batch",
            "--strict-put-if-absent",
            "--ledger-out",
            str(existing_ledger),
            "--approval",
            str(app_path),
        ]
        _write_v2_approval(
            app_path,
            argv=live_argv,
            instance_start_time="inst-lps",
            manifest_sha256=manifest.manifest_sha256,
            batch_id="brand-new-batch",
        )
        capsys.readouterr()
        exit_code = cli.main(live_argv)
        out = json.loads(capsys.readouterr().out)
        monkeypatch.undo()
        assert exit_code == 2
        assert out["error_class"] == "ledger_already_exists"
        assert out["mutation_performed"] is False
        assert out["network_used"] is False
        assert put_calls[0] == 0

    # Corrupt JSON or symlink existing ledger_out also fails closed with 0 writes
    corrupt_ledger = tmp_path / "corrupt-out.jsonl"
    corrupt_ledger.write_text("{not-json\n", encoding="utf-8")
    corrupt_store = InMemoryCouchDBSourceStore()
    corrupt_res = bc.run_manifest_migration(
        store=corrupt_store,
        manifest=manifest,
        roots=roots,
        batch_id="corrupt-b",
        strict_put_if_absent=True,
        ledger_out=corrupt_ledger,
    )
    assert corrupt_res["error_class"] == "ledger_already_exists"
    assert corrupt_res["docs_written"] == 0

    clean_target = tmp_path / "clean-target.jsonl"
    clean_target.write_text("", encoding="utf-8")
    sym_ledger = tmp_path / "sym-out.jsonl"
    os.symlink(clean_target, sym_ledger)
    sym_res = bc.run_manifest_migration(
        store=InMemoryCouchDBSourceStore(),
        manifest=manifest,
        roots=roots,
        batch_id="sym-b",
        strict_put_if_absent=True,
        ledger_out=sym_ledger,
    )
    assert sym_res["error_class"] == "ledger_symlink_rejected"
    assert sym_res["docs_written"] == 0

    # Clean existing ledger_out (session 1 cleanly imported_verified) allows live append for session 2
    clean_store = InMemoryCouchDBSourceStore(db_name="transcript_source", instance_start_time="inst-clean")
    clean_ledger = tmp_path / "clean-append.jsonl"
    first_ok = bc.run_manifest_migration(
        store=clean_store,
        manifest=manifest,
        roots=roots,
        batch_id="clean-b1",
        offset=0,
        batch_size=1,
        strict_put_if_absent=True,
        ledger_out=clean_ledger,
    )
    assert first_ok["status"] == "ok" and first_ok["imported"] == 1
    # Each live batch uses a fresh ledger under the retention model
    clean_ledger2 = tmp_path / "clean-append-2.jsonl"
    second_ok = bc.run_manifest_migration(
        store=clean_store,
        manifest=manifest,
        roots=roots,
        batch_id="clean-b2",
        offset=1,
        batch_size=1,
        strict_put_if_absent=True,
        ledger_out=clean_ledger2,
    )
    assert second_ok["status"] == "ok" and second_ok["imported"] == 1


def test_round5_terra_get_many_status_rejects_invalid_non_empty_rev_format():
    req_ids = ["transcript_session:r5check"]
    invalid_revs = (
        "not-a-rev",
        "abc",
        "1-",
        "-abc",
        "1-bad_rev",
        "1-a-b",
        "1-abc\n",
        " 1-abc",
        "\u0661-abc",
    )

    for bad_rev in invalid_revs:
        for deleted_flag in (False, True):
            value_obj = {"rev": bad_rev, "deleted": True} if deleted_flag else {"rev": bad_rev}
            bad_payload = {"rows": [{"id": req_ids[0], "key": req_ids[0], "value": value_obj}]}

            def _bad_rev_transport(method, url, _headers, _body, **_kwargs):
                parsed = urlparse(url)
                parts = [p for p in parsed.path.split("/") if p]
                if method == "GET" and len(parts) == 1:
                    return _FakeHttpResponse(
                        200,
                        json.dumps({"db_name": "transcript_source", "instance_start_time": "t1", "update_seq": "1", "doc_count": 0}).encode(),
                        {"content-type": "application/json"},
                    )
                if method == "POST" and parts[1:] == ["_all_docs"]:
                    return _FakeHttpResponse(
                        200,
                        json.dumps(bad_payload).encode(),
                        {"content-type": "application/json"},
                    )
                return _FakeHttpResponse(500, b"{}", {"content-type": "application/json"})

            http_store = CouchDBHttpSourceStore(
                base_url="http://couch.test:5984",
                db="transcript_source",
                transport=_bad_rev_transport,
            )
            with pytest.raises(CouchDBError):
                http_store.get_many_status(req_ids)

            class _BadDictStatusStore:
                def get_many_status(self, doc_ids, **_kwargs):
                    return {
                        doc_ids[0]: {
                            "status": "deleted" if deleted_flag else "present",
                            "rev": bad_rev,
                        }
                    }

            with pytest.raises(CouchDBError):
                bc._strict_get_many_status(_BadDictStatusStore(), req_ids)

    class _MissingWithRevStore:
        def get_many_status(self, doc_ids, **_kwargs):
            return {doc_ids[0]: {"status": "missing", "rev": "1-unexpected"}}

    with pytest.raises(CouchDBError):
        bc._strict_get_many_status(_MissingWithRevStore(), req_ids)

    for valid_rev in ("1-a", "2-abc123XYZ", "12-deleted0001"):
        def _good_rev_transport(method, url, _headers, _body, **_kwargs):
            parsed = urlparse(url)
            parts = [p for p in parsed.path.split("/") if p]
            if method == "GET" and len(parts) == 1:
                return _FakeHttpResponse(
                    200,
                    json.dumps({"db_name": "transcript_source", "instance_start_time": "t1", "update_seq": "1", "doc_count": 0}).encode(),
                    {"content-type": "application/json"},
                )
            if method == "POST" and parts[1:] == ["_all_docs"]:
                return _FakeHttpResponse(
                    200,
                    json.dumps({"rows": [{"id": req_ids[0], "key": req_ids[0], "value": {"rev": valid_rev}}]}).encode(),
                    {"content-type": "application/json"},
                )
            return _FakeHttpResponse(500, b"{}", {"content-type": "application/json"})

        ok_http_store = CouchDBHttpSourceStore(
            base_url="http://couch.test:5984",
            db="transcript_source",
            transport=_good_rev_transport,
        )
        got = bc._strict_get_many_status(ok_http_store, req_ids)
        assert got == {req_ids[0]: {"status": "present", "rev": valid_rev}}


# --- 13. Round-6 Terra 5th Review Fixes ---


def test_round6_terra_exclusive_ledger_lock_blocks_concurrent_runs(
    tmp_path, monkeypatch, capsys
):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path, ("lk1",))
    manifest = bc.load_target_manifest(manifest_path)
    ledger_path = tmp_path / "locked-ledger.jsonl"

    inner1 = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-lock",
        base_url="http://127.0.0.1:15984",
    )
    store2 = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-lock",
        base_url="http://127.0.0.1:15984",
    )
    app_concurrent = tmp_path / "app-concurrent.json"
    concurrent_argv = [
        "--target-manifest",
        str(manifest_path),
        "--source-root",
        f"codex={roots['codex']}",
        "--batch-id",
        "lock-b2",
        "--strict-put-if-absent",
        "--ledger-out",
        str(ledger_path),
        "--resume-from-ledger",
        str(ledger_path),
        "--approval",
        str(app_concurrent),
    ]
    _write_v2_approval(
        app_concurrent,
        argv=concurrent_argv,
        instance_start_time="inst-lock",
        manifest_sha256=manifest.manifest_sha256,
        batch_id="lock-b2",
    )

    observed: dict[str, object] = {}
    orig_put_absent = inner1.put_if_absent

    class _ConcurrentTriggerStore:
        def __init__(self, wrapped):
            self._wrapped = wrapped

        def __getattr__(self, name):
            return getattr(self._wrapped, name)

        def put_if_absent(self, document):
            if "cli_exit" not in observed:
                class _NeverWriteStore:
                    def __getattr__(self, name):
                        return getattr(store2, name)

                    def put_if_absent(self, _doc):
                        raise AssertionError("concurrent locked run must not write")

                monkeypatch.setattr(
                    cli, "build_store_from_env", lambda **_kwargs: _NeverWriteStore()
                )
                capsys.readouterr()
                observed["cli_exit"] = cli.main(concurrent_argv)
                observed["cli_out"] = json.loads(capsys.readouterr().out)
                observed["direct_res"] = bc.run_manifest_migration(
                    store=_NeverWriteStore(),
                    manifest=manifest,
                    roots=roots,
                    batch_id="lock-b3",
                    strict_put_if_absent=True,
                    resume_from_ledger=ledger_path,
                    ledger_out=ledger_path,
                )
            return orig_put_absent(document)

    res1 = bc.run_manifest_migration(
        store=_ConcurrentTriggerStore(inner1),
        manifest=manifest,
        roots=roots,
        batch_id="lock-b1",
        strict_put_if_absent=True,
        ledger_out=ledger_path,
    )
    monkeypatch.undo()

    assert res1["status"] == "ok"
    assert res1["imported"] == 1
    assert observed["cli_exit"] == 2
    cli_out = observed["cli_out"]
    assert isinstance(cli_out, dict)
    assert cli_out["error_class"] == "ledger_out_locked"
    assert cli_out["mutation_performed"] is False
    assert cli_out["network_used"] is False
    direct_res = observed["direct_res"]
    assert isinstance(direct_res, dict)
    assert direct_res["status"] == "error"
    assert direct_res["error_class"] == "ledger_out_locked"
    assert direct_res["docs_written"] == 0
    assert store2.get(dm.session_doc_id(entries[0]["session_id_hash"])) is None

    # After run #1 exits cleanly the journal is run_completed; reopening is rejected.
    with pytest.raises(ValueError, match="ledger_already_completed"):
        bc.open_exclusive_ledger_handle(ledger_path, allow_existing=True)




def test_round6_terra_put_if_absent_duplicate_race_confirmed_and_classified_as_conflict(
    tmp_path,
):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path, ("dup1",))
    manifest = bc.load_target_manifest(manifest_path)
    sid1 = entries[0]["session_id_hash"]
    doc1 = dm.session_doc_id(sid1)

    inner = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-dup",
    )

    class _DuplicateRaceStore:
        def __init__(self, wrapped):
            self._wrapped = wrapped

        def __getattr__(self, name):
            return getattr(self._wrapped, name)

        def put_if_absent(self, document):
            return StoredRevision(
                doc_id=str(document["_id"]),
                rev="1-raced0001",
                outcome="duplicate",
            )

    dup_ledger = tmp_path / "dup-race.jsonl"
    res = bc.run_manifest_migration(
        store=_DuplicateRaceStore(inner),
        manifest=manifest,
        roots=roots,
        batch_id="dup-b1",
        max_conflicts=1,
        strict_put_if_absent=True,
        ledger_out=dup_ledger,
    )
    assert res["status"] == "error"
    assert res["conflicts"] == 1
    assert res["uncertain_writes"] == 0
    assert res["partial_write_aborted"] == 0
    assert res["docs_written"] == 0
    assert res["stopped_reason"] == "conflict_threshold_reached"

    rows = bc.load_ledger_entries(dup_ledger)
    dup_rows = [r for r in rows if r.get("event") == "write_confirmed_duplicate"]
    assert len(dup_rows) == 1
    assert dup_rows[0]["status"] == "write_confirmed_duplicate"
    assert dup_rows[0]["mutation_kind"] == "duplicate"
    assert dup_rows[0]["doc_id"] == doc1
    assert dup_rows[0]["rev"] == "1-raced0001"
    assert dup_rows[0]["created_docs"] == []
    assert dup_rows[0]["updated_docs"] == []

    summaries = [r for r in rows if r.get("event") == "session_summary"]
    assert len(summaries) == 1
    assert summaries[0]["status"] == "conflict"
    assert summaries[0]["error_class"] == "duplicate_race_detected"
    assert summaries[0]["created_docs"] == []
    assert summaries[0]["updated_docs"] == []

    snap = bc.read_verified_ledger_snapshot(dup_ledger)
    states, unresolved, conflict_ids, _verified = bc._analyze_ledger_sessions(
        snap, enforce_identity=False
    )
    st = states[sid1]
    assert st.tainted_unresolved is False
    assert st.open_write_attempt is False
    assert st.saw_uncertain_signal is False
    assert st.conflict_blocked is True
    assert unresolved == []
    assert conflict_ids == [sid1]

    # Not treated as uncertain by resolve-uncertain diagnostic
    diag = bc.run_resolve_uncertain(
        store=inner,
        ledger_path=dup_ledger,
        batch_id="dup-b1",
    )
    assert diag["sessions_inspected"] == 0

    # Resume classifies this deterministically as explicit conflict, not uncertain
    with pytest.raises(ValueError, match="^resume_blocked_conflict$"):
        bc.select_manifest_entries(
            manifest,
            resume_ledger_path=dup_ledger,
            expected_db_fingerprint=bc._db_fingerprint_from_store(inner),
            expected_batch_id="dup-b1",
        )

    # Dry-run rollback never treats confirmed duplicate as a created document to delete
    rb_dry = bc.run_rollback_ledger(store=inner, ledger_path=dup_ledger, dry_run=True)
    assert rb_dry["status"] == "ok"
    assert rb_dry["would_delete_docs"] == 0


# --- 14. Round-7 Terra 6th Review Fixes ---


def test_round7_pre_put_swap_is_zero_writes(tmp_path, monkeypatch):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path / "pre", ("pre1",))
    os.chmod(tmp_path / "pre", 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    sid = entries[0]["session_id_hash"]
    ledger = tmp_path / "pre" / "ledger.jsonl"
    swap_source = tmp_path / "pre" / "swap.jsonl"
    swap_source.write_text("", encoding="utf-8")
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-pre",
        base_url="http://127.0.0.1:15984",
    )
    writes = [0]
    orig_put = store.put_if_absent
    monkeypatch.setattr(store, "put_if_absent", lambda doc: (writes.__setitem__(0, writes[0] + 1), orig_put(doc))[1])

    orig_append = bc.ExclusiveLedgerHandle.append_entry
    swapped = {"done": False}

    def _append_then_swap(self, record):
        orig_append(self, record)
        if record.get("event") == "write_intent" and not swapped["done"]:
            os.replace(swap_source, ledger)
            swapped["done"] = True

    monkeypatch.setattr(bc.ExclusiveLedgerHandle, "append_entry", _append_then_swap)
    res = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="pre-b1",
        strict_put_if_absent=True,
        ledger_out=ledger,
    )
    monkeypatch.undo()
    assert swapped["done"] is True
    assert res["status"] == "error"
    assert res["error_class"] == "ledger_out_replaced"
    assert res["docs_written"] == 0
    assert writes[0] == 0
    assert store.get(dm.session_doc_id(sid)) is None


def test_round7_post_put_swap_records_uncertain_on_anchor(tmp_path, monkeypatch):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path / "post", ("post1",))
    os.chmod(tmp_path / "post", 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    sid = entries[0]["session_id_hash"]
    ledger = tmp_path / "post" / "ledger.jsonl"
    anchor = tmp_path / "post" / f".{ledger.name}.anchor"
    replacement = tmp_path / "post" / "ledger.new.jsonl"
    replacement.write_text("", encoding="utf-8")
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-post",
        base_url="http://127.0.0.1:15984",
    )
    orig_append = bc.ExclusiveLedgerHandle.append_entry
    swapped = {"done": False}

    def _append_then_swap_after_confirmed(self, record):
        orig_append(self, record)
        if record.get("status") == "write_confirmed" and not swapped["done"]:
            os.replace(replacement, ledger)
            swapped["done"] = True

    monkeypatch.setattr(bc.ExclusiveLedgerHandle, "append_entry", _append_then_swap_after_confirmed)
    res = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="post-b1",
        strict_put_if_absent=True,
        ledger_out=ledger,
    )
    monkeypatch.undo()
    assert swapped["done"] is True
    assert res["status"] == "error"
    assert res["stopped_reason"] == "write_outcome_uncertain"
    assert res["docs_written"] == 1
    assert res["imported"] == 0
    assert res["uncertain_writes"] == 1
    assert anchor.is_file()
    anchor_rows = bc.load_ledger_entries(anchor)
    assert anchor_rows[-1]["status"] == "write_outcome_uncertain"
    assert anchor_rows[-1]["event"] == "write_confirmed_after_ledger_replace"
    assert anchor_rows[-1]["doc_id"] == dm.session_doc_id(sid)
    assert not any(
        row.get("status") == "write_outcome_uncertain"
        for row in bc.load_ledger_entries(ledger)
    )
    rerun = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="post-b2",
        strict_put_if_absent=True,
        ledger_out=ledger,
    )
    assert rerun["error_class"] == "ledger_already_exists"


def test_round7_ledger_parent_dir_security_rejects_insecure_and_foreign_owner(
    tmp_path, monkeypatch
):
    manifest_path, roots, _entries = _build_codex_manifest(tmp_path / "sec", ("sec1",))
    os.chmod(tmp_path / "sec", 0o700)
    manifest = bc.load_target_manifest(manifest_path)

    insecure_dir = tmp_path / "sec" / "insecure"
    insecure_dir.mkdir()
    os.chmod(insecure_dir, 0o755)
    insecure_store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-sec",
        base_url="http://127.0.0.1:15984",
    )
    writes = [0]
    orig_put = insecure_store.put_if_absent

    def _count_put(doc):
        writes[0] += 1
        return orig_put(doc)

    monkeypatch.setattr(insecure_store, "put_if_absent", _count_put)
    res_insecure = bc.run_manifest_migration(
        store=insecure_store,
        manifest=manifest,
        roots=roots,
        batch_id="sec-b1",
        strict_put_if_absent=True,
        ledger_out=insecure_dir / "ledger.jsonl",
    )
    assert res_insecure["status"] == "error"
    assert res_insecure["error_class"] == "ledger_dir_insecure"
    assert res_insecure["docs_written"] == 0
    assert writes[0] == 0

    owner_store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-sec",
        base_url="http://127.0.0.1:15984",
    )
    with monkeypatch.context() as m:
        foreign_euid = os.geteuid() + 1
        m.setattr(bc.os, "geteuid", lambda: foreign_euid)
        res_owner = bc.run_manifest_migration(
            store=owner_store,
            manifest=manifest,
            roots=roots,
            batch_id="sec-b2",
            strict_put_if_absent=True,
            ledger_out=tmp_path / "sec" / "owner-ledger.jsonl",
        )
    assert res_owner["status"] == "error"
    assert res_owner["error_class"] == "ledger_dir_insecure"
    assert res_owner["docs_written"] == 0
    assert owner_store.get(dm.session_doc_id(_entries[0]["session_id_hash"])) is None


def test_round7_resolve_uncertain_is_output_only(tmp_path):
    manifest_path, _roots, entries = _build_codex_manifest(tmp_path / "diag", ("diag1",))
    manifest = bc.load_target_manifest(manifest_path)
    sid = entries[0]["session_id_hash"]
    ledger = tmp_path / "diag" / "diagnostic-ledger.jsonl"
    bc.append_ledger_entry(
        ledger,
        bc._ledger_entry(
            mode="migration",
            batch_id="diag-b1",
            entry_seq=1,
            provider="codex",
            session_id_hash=sid,
            status="write_intent",
            attempted_doc_ids=[dm.session_doc_id(sid)],
            manifest_sha256=manifest.manifest_sha256,
            event="session_write_intent",
        ),
    )
    before = ledger.read_bytes()
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-diag",
        base_url="http://127.0.0.1:15984",
    )
    report = bc.run_resolve_uncertain(store=store, ledger_path=ledger, batch_id="diag-b1")
    assert report["diagnostic_only"] is True
    assert report["ledger_mutated"] is False
    assert report["mutation_performed"] is False
    assert report["sessions_absent_observed"] == 1
    assert ledger.read_bytes() == before


def test_round7b_validate_and_classify_are_output_only(tmp_path):
    manifest_path, roots, _entries = _build_codex_manifest(tmp_path / "vc", ("vc1",))
    os.chmod(tmp_path / "vc", 0o700)
    ledger = tmp_path / "vc" / "existing-ledger.jsonl"
    ledger.write_bytes(b'{"sentinel":true}\n')
    before = ledger.read_bytes()

    r_validate = cli.main(
        [
            "--validate-only",
            "--target-manifest",
            str(manifest_path),
            "--source-root",
            f"codex={roots['codex']}",
            "--ledger-out",
            str(ledger),
        ]
    )
    assert r_validate == 2
    assert ledger.read_bytes() == before

    r_validate_ok = cli.main(
        [
            "--validate-only",
            "--target-manifest",
            str(manifest_path),
            "--source-root",
            f"codex={roots['codex']}",
        ]
    )
    assert r_validate_ok == 0
    assert ledger.read_bytes() == before

    r_classify = cli.main(
        [
            "--classify-targets",
            "--dry-run",
            "--target-manifest",
            str(manifest_path),
            "--source-root",
            f"codex={roots['codex']}",
            "--ledger-out",
            str(ledger),
        ]
    )
    assert r_classify == 2
    assert ledger.read_bytes() == before

    r_classify_ok = cli.main(
        [
            "--classify-targets",
            "--dry-run",
            "--target-manifest",
            str(manifest_path),
            "--source-root",
            f"codex={roots['codex']}",
        ]
    )
    assert r_classify_ok == 0
    assert ledger.read_bytes() == before

    clean_ledger = tmp_path / "vc" / "clean-ledger.jsonl"
    clean_anchor = tmp_path / "vc" / f".{clean_ledger.name}.anchor"
    state_dir = _BACKFILL_STATE_DIR
    clean_fence = state_dir / bc._fence_name_for_ledger(clean_ledger)
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-vc",
        base_url="http://127.0.0.1:15984",
    )
    manifest = bc.load_target_manifest(manifest_path)
    res = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="vc-b1",
        strict_put_if_absent=True,
        ledger_out=clean_ledger,
    )
    assert res["status"] == "ok"
    assert res["imported"] == 1
    assert res["cleanup_required"] is False
    assert res["retention_required"] is True
    assert res["retained_artifacts"] == ["ledger", "fence", "anchor", "journal"]
    assert clean_anchor.exists()
    assert clean_fence.exists()
    assert _journal_last_state(clean_ledger) == "run_completed"

    reuse = bc.run_manifest_migration(
        store=InMemoryCouchDBSourceStore(
            db_name="transcript_source",
            instance_start_time="inst-vc",
            base_url="http://127.0.0.1:15984",
        ),
        manifest=manifest,
        roots=roots,
        batch_id="vc-b2",
        strict_put_if_absent=True,
        ledger_out=clean_ledger,
    )
    assert reuse["error_class"] == "ledger_already_exists"
    completed = bc.run_manifest_migration(
        store=InMemoryCouchDBSourceStore(
            db_name="transcript_source",
            instance_start_time="inst-vc",
            base_url="http://127.0.0.1:15984",
        ),
        manifest=manifest,
        roots=roots,
        batch_id="vc-b2",
        strict_put_if_absent=True,
        resume_from_ledger=clean_ledger,
        ledger_out=clean_ledger,
    )
    assert completed["error_class"] == "ledger_already_completed"










def test_round9_fence_path_overlap_is_rejected_both_directions(tmp_path):
    manifest_path, roots, _entries = _build_codex_manifest(tmp_path / "ovl", ("ovl1",))
    os.chmod(tmp_path / "ovl", 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    fake_home = Path(bc.pwd.getpwuid(os.geteuid()).pw_dir)

    store_a = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-ovl",
        base_url="http://127.0.0.1:15984",
    )
    fence_root_inside_ledger_parent = bc.run_manifest_migration(
        store=store_a,
        manifest=manifest,
        roots=roots,
        batch_id="ovl-a",
        strict_put_if_absent=True,
        ledger_out=fake_home / "top-level-ledger.jsonl",
    )
    assert fence_root_inside_ledger_parent["error_class"] == "ledger_fence_path_overlap"
    assert fence_root_inside_ledger_parent["docs_written"] == 0

    store_b = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-ovl",
        base_url="http://127.0.0.1:15984",
    )
    inner_ledger = fake_home / ".local" / "state" / "neuron-backfill" / "inner" / "ledger.jsonl"
    ledger_parent_inside_fence_root = bc.run_manifest_migration(
        store=store_b,
        manifest=manifest,
        roots=roots,
        batch_id="ovl-b",
        strict_put_if_absent=True,
        ledger_out=inner_ledger,
    )
    assert (
        ledger_parent_inside_fence_root["error_class"] == "ledger_fence_path_overlap"
    )
    assert ledger_parent_inside_fence_root["docs_written"] == 0
    assert store_b.get(dm.session_doc_id(_entries[0]["session_id_hash"])) is None


def test_round9_fence_key_canonicalizes_var_alias():
    if os.path.realpath("/var") != os.path.realpath("/private/var"):
        pytest.skip("no /var alias on this platform")
    var_key = bc._fence_name_for_ledger(Path("/var/tmp/r9-alias-ledger.jsonl"))
    private_key = bc._fence_name_for_ledger(
        Path("/private/var/tmp/r9-alias-ledger.jsonl")
    )
    assert var_key == private_key


def test_round9_fence_dir_replacement_is_detected(tmp_path, monkeypatch):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path / "frep", ("frep1",))
    os.chmod(tmp_path / "frep", 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    ledger_dir = tmp_path / "frep" / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger = ledger_dir / "ledger.jsonl"
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-frep",
        base_url="http://127.0.0.1:15984",
    )
    writes = [0]
    orig_put = store.put_if_absent

    def _count_put(doc):
        writes[0] += 1
        return orig_put(doc)

    store.put_if_absent = _count_put
    original_chain = bc._open_fence_root_chain
    swapped = {"done": False}

    def _chain_then_swap(fence_root):
        fds, paths = original_chain(fence_root)
        if not swapped["done"]:
            moved = fence_root.with_name(fence_root.name + ".moved")
            os.rename(fence_root, moved)
            fence_root.mkdir(mode=0o700)
            os.chmod(fence_root, 0o700)
            swapped["done"] = True
        return fds, paths

    monkeypatch.setattr(bc, "_open_fence_root_chain", _chain_then_swap)
    res = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="frep-b1",
        strict_put_if_absent=True,
        ledger_out=ledger,
    )
    monkeypatch.undo()
    assert swapped["done"] is True
    assert res["status"] == "error"
    assert res["error_class"] == "ledger_fence_dir_replaced"
    assert res["docs_written"] == 0
    assert writes[0] == 0
    assert store.get(dm.session_doc_id(entries[0]["session_id_hash"])) is None


def _swap_fence_root_once(swapped: dict[str, bool]) -> None:
    root = _BACKFILL_STATE_DIR
    if swapped["done"] or root is None:
        return
    moved = root.with_name(root.name + ".moved")
    os.rename(root, moved)
    root.mkdir(mode=0o700)
    os.chmod(root, 0o700)
    swapped["done"] = True


def test_round10_fence_chain_replaced_before_put_is_zero_writes(tmp_path, monkeypatch):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path / "pre10", ("pre10",))
    os.chmod(tmp_path / "pre10", 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    ledger_dir = tmp_path / "pre10" / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger = ledger_dir / "ledger.jsonl"
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-pre10",
        base_url="http://127.0.0.1:15984",
    )
    writes = [0]
    orig_put = store.put_if_absent

    def _count_put(doc):
        writes[0] += 1
        return orig_put(doc)

    store.put_if_absent = _count_put
    original_append = bc.ExclusiveLedgerHandle.append_entry
    swapped = {"done": False}

    def _append_then_swap(self, record):
        original_append(self, record)
        if record.get("event") == "write_intent":
            _swap_fence_root_once(swapped)

    monkeypatch.setattr(bc.ExclusiveLedgerHandle, "append_entry", _append_then_swap)
    res = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="pre10-b1",
        strict_put_if_absent=True,
        ledger_out=ledger,
    )
    monkeypatch.undo()
    assert swapped["done"] is True
    assert res["status"] == "error"
    assert res["error_class"] == "ledger_fence_dir_replaced"
    assert res["docs_written"] == 0
    assert writes[0] == 0
    assert store.get(dm.session_doc_id(entries[0]["session_id_hash"])) is None


def test_round10_fence_chain_replaced_after_put_records_uncertain(tmp_path, monkeypatch):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path / "post10", ("post10",))
    os.chmod(tmp_path / "post10", 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    sid = entries[0]["session_id_hash"]
    ledger_dir = tmp_path / "post10" / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger = ledger_dir / "ledger.jsonl"
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-post10",
        base_url="http://127.0.0.1:15984",
    )
    original_append = bc.ExclusiveLedgerHandle.append_entry
    swapped = {"done": False}

    def _append_then_swap(self, record):
        original_append(self, record)
        if record.get("status") == "write_confirmed":
            _swap_fence_root_once(swapped)

    monkeypatch.setattr(bc.ExclusiveLedgerHandle, "append_entry", _append_then_swap)
    res = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="post10-b1",
        strict_put_if_absent=True,
        ledger_out=ledger,
    )
    monkeypatch.undo()
    assert swapped["done"] is True
    assert res["status"] == "error"
    assert res["stopped_reason"] == "write_outcome_uncertain"
    assert res["uncertain_writes"] == 1
    assert res["docs_written"] == 1
    assert res["imported"] == 0
    anchor = ledger_dir / f".{ledger.name}.anchor"
    rows = bc.load_ledger_entries(anchor)
    assert rows[-1]["status"] == "write_outcome_uncertain"
    assert rows[-1]["error_class"] == "ledger_fence_dir_replaced_after_write"
    assert rows[-1]["doc_id"] == dm.session_doc_id(sid)


def test_round10_fence_dir_creation_fsync_failure_per_layer(tmp_path, monkeypatch):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path / "fsd", ("fsd1",))
    os.chmod(tmp_path / "fsd", 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    real_fsync = os.fsync

    for fail_on in (1, 2, 3):
        home = tmp_path / f"home-{fail_on}"
        home.mkdir()
        os.chmod(home, 0o700)
        ledger_dir = tmp_path / f"ledgerdir-{fail_on}"
        ledger_dir.mkdir()
        os.chmod(ledger_dir, 0o700)
        ledger = ledger_dir / "ledger.jsonl"
        store = InMemoryCouchDBSourceStore(
            db_name="transcript_source",
            instance_start_time="inst-fsd",
            base_url="http://127.0.0.1:15984",
        )
        writes = [0]
        orig_put = store.put_if_absent

        def _count_put(doc):
            writes[0] += 1
            return orig_put(doc)

        store.put_if_absent = _count_put
        dir_fsync_calls = [0]

        def _fail_layer_fsync(fd, _fail_on=fail_on, _count=dir_fsync_calls):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                _count[0] += 1
                if _count[0] == _fail_on:
                    raise OSError("synthetic fence dir fsync failure")
            return real_fsync(fd)

        with monkeypatch.context() as m:
            m.setattr(
                bc.pwd,
                "getpwuid",
                lambda _uid, _home=home: SimpleNamespace(pw_dir=str(_home)),
            )
            m.setattr(bc.os, "fsync", _fail_layer_fsync)
            res = bc.run_manifest_migration(
                store=store,
                manifest=manifest,
                roots=roots,
                batch_id=f"fsd-b{fail_on}",
                strict_put_if_absent=True,
                ledger_out=ledger,
            )
        assert res["status"] == "error"
        assert res["error_class"] == "ledger_fence_dir_durability_failed"
        assert res["docs_written"] == 0
        assert writes[0] == 0
        assert store.get(dm.session_doc_id(entries[0]["session_id_hash"])) is None


def _replace_fence_file(ledger: Path) -> None:
    fence = _BACKFILL_STATE_DIR / bc._fence_name_for_ledger(ledger)
    try:
        fence.unlink()
    except FileNotFoundError:
        pass
    fence.write_text("replaced", encoding="utf-8")
    os.chmod(fence, 0o600)


def test_round11_retry_after_mkdir_fsync_failure_succeeds(tmp_path, monkeypatch):
    manifest_path, roots, _entries = _build_codex_manifest(tmp_path / "retry", ("retry1",))
    os.chmod(tmp_path / "retry", 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    home = tmp_path / "retry-home"
    home.mkdir()
    os.chmod(home, 0o700)
    ledger_dir = tmp_path / "retry" / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger = ledger_dir / "ledger.jsonl"
    real_fsync = os.fsync

    def _make_store():
        return InMemoryCouchDBSourceStore(
            db_name="transcript_source",
            instance_start_time="inst-retry",
            base_url="http://127.0.0.1:15984",
        )

    dir_fsync_calls = [0]

    def _fail_second_dir_fsync(fd):
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            dir_fsync_calls[0] += 1
            if dir_fsync_calls[0] == 2:
                raise OSError("synthetic existing-chain fsync failure")
        return real_fsync(fd)

    with monkeypatch.context() as m:
        m.setattr(bc.pwd, "getpwuid", lambda _uid: SimpleNamespace(pw_dir=str(home)))
        m.setattr(bc.os, "fsync", _fail_second_dir_fsync)
        first = bc.run_manifest_migration(
            store=_make_store(),
            manifest=manifest,
            roots=roots,
            batch_id="retry-b1",
            strict_put_if_absent=True,
            ledger_out=ledger,
        )
    assert first["status"] == "error"
    assert first["error_class"] == "ledger_fence_dir_durability_failed"
    assert first["docs_written"] == 0

    with monkeypatch.context() as m:
        m.setattr(bc.pwd, "getpwuid", lambda _uid: SimpleNamespace(pw_dir=str(home)))
        second = bc.run_manifest_migration(
            store=_make_store(),
            manifest=manifest,
            roots=roots,
            batch_id="retry-b2",
            strict_put_if_absent=True,
            ledger_out=ledger_dir / "ledger-retry.jsonl",
        )
    assert second["status"] == "ok"
    assert second["imported"] == 1
    fence_root = home / ".local" / "state" / "neuron-backfill"
    retry_ledger = ledger_dir / "ledger-retry.jsonl"
    assert (fence_root / bc._fence_name_for_ledger(retry_ledger)).exists()
    assert (ledger_dir / f".{retry_ledger.name}.anchor").exists()


def test_round11_existing_chain_parent_fsync_failure_aborts(tmp_path, monkeypatch):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path / "exfs", ("exfs1",))
    os.chmod(tmp_path / "exfs", 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    home = tmp_path / "exfs-home"
    home.mkdir()
    os.chmod(home, 0o700)
    (home / ".local").mkdir()
    os.chmod(home / ".local", 0o700)
    (home / ".local" / "state").mkdir()
    os.chmod(home / ".local" / "state", 0o700)
    chain_root = home / ".local" / "state" / "neuron-backfill"
    chain_root.mkdir()
    os.chmod(chain_root, 0o700)
    ledger_dir = tmp_path / "exfs" / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger = ledger_dir / "ledger.jsonl"
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-exfs",
        base_url="http://127.0.0.1:15984",
    )
    writes = [0]
    orig_put = store.put_if_absent

    def _count_put(doc):
        writes[0] += 1
        return orig_put(doc)

    store.put_if_absent = _count_put
    real_fsync = os.fsync

    def _fail_first_dir_fsync(fd):
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            raise OSError("synthetic existing chain fsync failure")
        return real_fsync(fd)

    with monkeypatch.context() as m:
        m.setattr(bc.pwd, "getpwuid", lambda _uid: SimpleNamespace(pw_dir=str(home)))
        m.setattr(bc.os, "fsync", _fail_first_dir_fsync)
        res = bc.run_manifest_migration(
            store=store,
            manifest=manifest,
            roots=roots,
            batch_id="exfs-b1",
            strict_put_if_absent=True,
            ledger_out=ledger,
        )
    assert res["status"] == "error"
    assert res["error_class"] == "ledger_fence_dir_durability_failed"
    assert res["docs_written"] == 0
    assert writes[0] == 0
    assert not (chain_root / bc._fence_name_for_ledger(ledger)).exists()


def test_round11_fence_file_replaced_before_put_is_zero_writes(tmp_path, monkeypatch):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path / "fpre", ("fpre1",))
    os.chmod(tmp_path / "fpre", 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    ledger_dir = tmp_path / "fpre" / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger = ledger_dir / "ledger.jsonl"
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-fpre",
        base_url="http://127.0.0.1:15984",
    )
    writes = [0]
    orig_put = store.put_if_absent

    def _count_put(doc):
        writes[0] += 1
        return orig_put(doc)

    store.put_if_absent = _count_put
    original_append = bc.ExclusiveLedgerHandle.append_entry
    swapped = {"done": False}

    def _append_then_replace(self, record):
        original_append(self, record)
        if record.get("event") == "write_intent" and not swapped["done"]:
            _replace_fence_file(ledger)
            swapped["done"] = True

    monkeypatch.setattr(bc.ExclusiveLedgerHandle, "append_entry", _append_then_replace)
    res = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="fpre-b1",
        strict_put_if_absent=True,
        ledger_out=ledger,
    )
    monkeypatch.undo()
    assert swapped["done"] is True
    assert res["status"] == "error"
    assert res["error_class"] == "ledger_fence_file_replaced"
    assert res["docs_written"] == 0
    assert writes[0] == 0
    assert store.get(dm.session_doc_id(entries[0]["session_id_hash"])) is None


def test_round11_fence_file_replaced_after_put_records_uncertain(tmp_path, monkeypatch):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path / "fpost", ("fpost1",))
    os.chmod(tmp_path / "fpost", 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    ledger_dir = tmp_path / "fpost" / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger = ledger_dir / "ledger.jsonl"
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-fpost",
        base_url="http://127.0.0.1:15984",
    )
    original_append = bc.ExclusiveLedgerHandle.append_entry
    swapped = {"done": False}

    def _append_then_replace(self, record):
        original_append(self, record)
        if record.get("status") == "write_confirmed" and not swapped["done"]:
            _replace_fence_file(ledger)
            swapped["done"] = True

    monkeypatch.setattr(bc.ExclusiveLedgerHandle, "append_entry", _append_then_replace)
    res = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="fpost-b1",
        strict_put_if_absent=True,
        ledger_out=ledger,
    )
    monkeypatch.undo()
    assert swapped["done"] is True
    assert res["status"] == "error"
    assert res["stopped_reason"] == "write_outcome_uncertain"
    assert res["uncertain_writes"] == 1
    assert res["docs_written"] == 1
    assert res["imported"] == 0
    anchor = ledger_dir / f".{ledger.name}.anchor"
    rows = bc.load_ledger_entries(anchor)
    assert rows[-1]["status"] == "write_outcome_uncertain"
    assert rows[-1]["error_class"] == "ledger_fence_file_replaced_after_write"
    assert rows[-1]["doc_id"] == dm.session_doc_id(entries[0]["session_id_hash"])


def test_round11_fence_file_and_ledger_parent_replacement_after_put_is_uncertain(
    tmp_path, monkeypatch
):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path / "combo", ("combo1",))
    os.chmod(tmp_path / "combo", 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    ledger_dir = tmp_path / "combo" / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    moved_dir = tmp_path / "combo" / "ledgerdir.moved"
    ledger = ledger_dir / "ledger.jsonl"
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-combo",
        base_url="http://127.0.0.1:15984",
    )
    original_append = bc.ExclusiveLedgerHandle.append_entry
    swapped = {"done": False}

    def _append_then_replace_both(self, record):
        original_append(self, record)
        if record.get("status") == "write_confirmed" and not swapped["done"]:
            _replace_fence_file(ledger)
            os.rename(ledger_dir, moved_dir)
            ledger_dir.mkdir()
            os.chmod(ledger_dir, 0o700)
            swapped["done"] = True

    monkeypatch.setattr(bc.ExclusiveLedgerHandle, "append_entry", _append_then_replace_both)
    res = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="combo-b1",
        strict_put_if_absent=True,
        ledger_out=ledger,
    )
    monkeypatch.undo()
    assert swapped["done"] is True
    assert res["status"] == "error"
    assert res["stopped_reason"] == "write_outcome_uncertain"
    assert res["uncertain_writes"] == 1
    assert res["imported"] == 0
    anchor = moved_dir / f".{ledger.name}.anchor"
    rows = bc.load_ledger_entries(anchor)
    assert rows[-1]["status"] == "write_outcome_uncertain"
    assert rows[-1]["error_class"] in {
        "ledger_out_replaced_after_write",
        "ledger_fence_file_replaced_after_write",
    }
    assert rows[-1]["doc_id"] == dm.session_doc_id(entries[0]["session_id_hash"])








def _journal_last_state(ledger: Path) -> str | None:
    fence = bc._fence_name_for_ledger(ledger)
    path = _BACKFILL_STATE_DIR / f"{fence}.journal"
    if not path.exists():
        return None
    last: str | None = None
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            last = json.loads(line).get("state", last)
    return last


def test_retention_model_resume_after_failure_and_fresh_ledger(tmp_path):
    manifest_path, roots, _entries = _build_codex_manifest(tmp_path / "ret", ("ret1",))
    os.chmod(tmp_path / "ret", 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    ledger_dir = tmp_path / "ret" / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger = ledger_dir / "ledger.jsonl"
    clock = [0.0]

    def _mono():
        clock[0] += 1.0
        return clock[0]

    first = bc.run_manifest_migration(
        store=InMemoryCouchDBSourceStore(
            db_name="transcript_source",
            instance_start_time="inst-ret",
            base_url="http://127.0.0.1:15984",
        ),
        manifest=manifest,
        roots=roots,
        batch_id="ret-b1",
        strict_put_if_absent=True,
        timeout_seconds=0.05,
        ledger_out=ledger,
        monotonic_fn=_mono,
    )
    assert first["status"] == "error"
    assert first["docs_written"] == 0
    fence_name = bc._fence_name_for_ledger(ledger)
    assert ledger.exists()
    assert (ledger_dir / f".{ledger.name}.anchor").exists()
    assert (_BACKFILL_STATE_DIR / fence_name).exists()
    assert (_BACKFILL_STATE_DIR / f"{fence_name}.journal").exists()

    resumed = bc.run_manifest_migration(
        store=InMemoryCouchDBSourceStore(
            db_name="transcript_source",
            instance_start_time="inst-ret",
            base_url="http://127.0.0.1:15984",
        ),
        manifest=manifest,
        roots=roots,
        batch_id="ret-b1",
        strict_put_if_absent=True,
        resume_from_ledger=ledger,
        ledger_out=ledger,
    )
    assert resumed["status"] == "ok"
    assert resumed["imported"] == 1
    assert resumed["retention_required"] is True
    assert _journal_last_state(ledger) == "run_completed"

    blocked = bc.run_manifest_migration(
        store=InMemoryCouchDBSourceStore(
            db_name="transcript_source",
            instance_start_time="inst-ret",
            base_url="http://127.0.0.1:15984",
        ),
        manifest=manifest,
        roots=roots,
        batch_id="ret-b2",
        strict_put_if_absent=True,
        ledger_out=ledger,
    )
    assert blocked["error_class"] == "ledger_already_exists"

    completed = bc.run_manifest_migration(
        store=InMemoryCouchDBSourceStore(
            db_name="transcript_source",
            instance_start_time="inst-ret",
            base_url="http://127.0.0.1:15984",
        ),
        manifest=manifest,
        roots=roots,
        batch_id="ret-b1",
        strict_put_if_absent=True,
        resume_from_ledger=ledger,
        ledger_out=ledger,
    )
    assert completed["error_class"] == "ledger_already_completed"

    fresh = bc.run_manifest_migration(
        store=InMemoryCouchDBSourceStore(
            db_name="transcript_source",
            instance_start_time="inst-ret",
            base_url="http://127.0.0.1:15984",
        ),
        manifest=manifest,
        roots=roots,
        batch_id="ret-b2",
        strict_put_if_absent=True,
        ledger_out=ledger_dir / "ledger-next.jsonl",
    )
    assert fresh["status"] == "ok"
    assert fresh["imported"] == 1


def test_round14_journal_creation_dir_fsync_failure_aborts_before_writes(
    tmp_path, monkeypatch
):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path / "c14d", ("c14d",))
    os.chmod(tmp_path / "c14d", 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    ledger_dir = tmp_path / "c14d" / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger = ledger_dir / "ledger.jsonl"
    fence_name = bc._fence_name_for_ledger(ledger)
    journal_path = _BACKFILL_STATE_DIR / f"{fence_name}.journal"
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-c14d",
        base_url="http://127.0.0.1:15984",
    )
    writes = [0]
    orig_put = store.put_if_absent

    def _count_put(doc):
        writes[0] += 1
        return orig_put(doc)

    store.put_if_absent = _count_put
    real_fsync = os.fsync

    def _fail_root_fsync_after_journal(fd):
        if stat.S_ISDIR(os.fstat(fd).st_mode) and journal_path.exists():
            raise OSError("synthetic journal dir fsync failure")
        return real_fsync(fd)

    monkeypatch.setattr(bc.os, "fsync", _fail_root_fsync_after_journal)
    res = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="c14d-b1",
        strict_put_if_absent=True,
        ledger_out=ledger,
    )
    monkeypatch.undo()
    assert res["status"] == "error"
    assert res["error_class"] == "ledger_journal_dir_durability_failed"
    assert res["docs_written"] == 0
    assert writes[0] == 0
    assert store.get(dm.session_doc_id(entries[0]["session_id_hash"])) is None


def _ensure_fence_root_dirs() -> None:
    home = Path(bc.pwd.getpwuid(os.geteuid()).pw_dir)
    for path in (home / ".local", home / ".local" / "state", _BACKFILL_STATE_DIR):
        path.mkdir(exist_ok=True)
        os.chmod(path, 0o700)


@pytest.mark.parametrize(
    "payload,expected_code",
    [
        (
            b'{"state":"run_started","recorded_at_utc":"2026-01-01T00:00:00Z","pid":1}\n'
            b'{"state":"run_',
            "ledger_journal_corrupt",
        ),
        (
            b'{"state":"run_started","recorded_at_utc":"2026-01-01T00:00:00Z","pid":1}\n'
            b"\n",
            "ledger_journal_corrupt",
        ),
        (
            b'{"state":"bogus","recorded_at_utc":"2026-01-01T00:00:00Z","pid":1}\n',
            "ledger_journal_corrupt",
        ),
        (
            b'{"state":"run_started","pid":1}\n',
            "ledger_journal_corrupt",
        ),
        (
            b'{"state":"run_started","recorded_at_utc":"2026-01-01T00:00:00Z","pid":1}',
            "ledger_journal_corrupt",
        ),
        (
            b'{"state":[],"recorded_at_utc":"2026-01-01T00:00:00Z","pid":1}\n',
            "ledger_journal_corrupt",
        ),
        (b"x" * (4 * 1024 * 1024 + 1), "ledger_journal_too_large"),
    ],
)
def test_round15_journal_strict_parser_fails_closed(
    tmp_path, monkeypatch, payload, expected_code
):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path / "j15", ("j15",))
    os.chmod(tmp_path / "j15", 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    ledger_dir = tmp_path / "j15" / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger = ledger_dir / "ledger.jsonl"
    _ensure_fence_root_dirs()
    journal = _BACKFILL_STATE_DIR / f"{bc._fence_name_for_ledger(ledger)}.journal"
    journal.write_bytes(payload)
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-j15",
        base_url="http://127.0.0.1:15984",
    )
    writes = [0]
    orig_put = store.put_if_absent

    def _count_put(doc):
        writes[0] += 1
        return orig_put(doc)

    store.put_if_absent = _count_put
    res = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="j15-b1",
        strict_put_if_absent=True,
        ledger_out=ledger,
    )
    assert res["status"] == "error"
    assert res["error_class"] == expected_code
    assert res["docs_written"] == 0
    assert writes[0] == 0
    assert store.get(dm.session_doc_id(entries[0]["session_id_hash"])) is None
    assert journal.read_bytes() == payload



def test_round16_concurrent_resolve_uncertain_readonly_and_live_flock_blocking(tmp_path):
    manifest_path, roots, _entries = _build_codex_manifest(tmp_path / "conc", ("conc1",))
    os.chmod(tmp_path / "conc", 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    ledger_dir = tmp_path / "conc" / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger = ledger_dir / "ledger.jsonl"
    anchor = ledger_dir / f".{ledger.name}.anchor"
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-conc",
        base_url="http://127.0.0.1:15984",
    )

    class _FailPutStore:
        def __init__(self, wrapped):
            self._wrapped = wrapped

        def __getattr__(self, name):
            return getattr(self._wrapped, name)

        def put_if_absent(self, document):
            raise CouchDBError("synthetic network drop", status_code=503)

    first = bc.run_manifest_migration(
        store=_FailPutStore(store),
        manifest=manifest,
        roots=roots,
        batch_id="conc-b1",
        strict_put_if_absent=True,
        ledger_out=ledger,
    )
    assert first["status"] == "error"
    assert first["docs_written"] == 0

    handle = bc.open_exclusive_ledger_handle(ledger, allow_existing=True)
    try:
        before_ledger = ledger.read_bytes()
        before_anchor = anchor.read_bytes()
        diag = bc.run_resolve_uncertain(
            store=store,
            ledger_path=ledger,
            batch_id="conc-b1",
        )
        assert diag["ledger_mutated"] is False
        assert diag["sessions_inspected"] == 1
        assert ledger.read_bytes() == before_ledger
        assert anchor.read_bytes() == before_anchor

        with pytest.raises(bc.LedgerWriteError, match="ledger_out_locked"):
            bc.append_ledger_entry(ledger, {"status": "tamper"})

        locked_res = bc.run_manifest_migration(
            store=store,
            manifest=manifest,
            roots=roots,
            batch_id="conc-b1",
            strict_put_if_absent=True,
            resume_from_ledger=ledger,
            ledger_out=ledger,
        )
        assert locked_res["status"] == "error"
        assert locked_res["error_class"] == "ledger_out_locked"
        assert locked_res["docs_written"] == 0
        assert ledger.read_bytes() == before_ledger
    finally:
        handle.close()


def test_round16_post_put_swap_before_session_summary_records_uncertain_not_imported(
    tmp_path,
    monkeypatch,
):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path / "sumswap", ("sum1",))
    os.chmod(tmp_path / "sumswap", 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    ledger_dir = tmp_path / "sumswap" / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger = ledger_dir / "ledger.jsonl"
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-sum",
        base_url="http://127.0.0.1:15984",
    )
    original_append = bc.ExclusiveLedgerHandle.append_entry
    swapped = {"done": False}

    def _swap_before_summary(self, record):
        if record.get("event") == "session_summary" and not swapped["done"]:
            ledger.unlink()
            ledger.write_text("", encoding="utf-8")
            swapped["done"] = True
        return original_append(self, record)

    monkeypatch.setattr(bc.ExclusiveLedgerHandle, "append_entry", _swap_before_summary)
    res = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="sum-b1",
        strict_put_if_absent=True,
        ledger_out=ledger,
    )
    monkeypatch.undo()
    assert swapped["done"] is True
    assert res["status"] == "error"
    assert res["stopped_reason"] == "write_outcome_uncertain"
    assert res["uncertain_writes"] == 1
    assert res["imported"] == 0
    assert res["errors"] == 1
    assert res["docs_written"] >= 1
    anchor = ledger_dir / f".{ledger.name}.anchor"
    rows = bc.load_ledger_entries(anchor)
    assert rows[-1]["status"] == "write_outcome_uncertain"
    assert rows[-1]["event"] == "session_summary_after_ledger_replace"
    assert rows[-1]["error_class"] == "ledger_out_replaced"

    # Duplicate PUT race after an earlier created PUT must also record write_outcome_uncertain on replace.
    dup_root = tmp_path / "dupswap"
    dup_manifest_path, dup_roots, _dup_entries = _build_codex_manifest(dup_root, ("dupswap1",))
    os.chmod(dup_root, 0o700)
    dup_manifest = bc.load_target_manifest(dup_manifest_path)
    dup_dir = dup_root / "ledgerdir"
    dup_dir.mkdir()
    os.chmod(dup_dir, 0o700)
    dup_ledger = dup_dir / "ledger.jsonl"
    inner_dup_store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-dupswap",
        base_url="http://127.0.0.1:15984",
    )

    class _SecondPutDuplicateStore:
        def __init__(self, wrapped):
            self._wrapped = wrapped
            self.calls = 0

        def __getattr__(self, name):
            return getattr(self._wrapped, name)

        def put_if_absent(self, document):
            self.calls += 1
            if self.calls == 1:
                return self._wrapped.put_if_absent(document)
            return StoredRevision(
                doc_id=str(document["_id"]),
                rev="1-dup001",
                outcome="duplicate",
            )

    dup_swapped = {"done": False}

    def _swap_on_duplicate(self, record):
        if record.get("event") == "write_confirmed_duplicate" and not dup_swapped["done"]:
            dup_ledger.unlink()
            dup_ledger.write_text("", encoding="utf-8")
            dup_swapped["done"] = True
        return original_append(self, record)

    monkeypatch.setattr(bc.ExclusiveLedgerHandle, "append_entry", _swap_on_duplicate)
    dup_res = bc.run_manifest_migration(
        store=_SecondPutDuplicateStore(inner_dup_store),
        manifest=dup_manifest,
        roots=dup_roots,
        batch_id="dupswap-b1",
        max_conflicts=1,
        strict_put_if_absent=True,
        ledger_out=dup_ledger,
    )
    monkeypatch.undo()
    assert dup_swapped["done"] is True
    assert dup_res["status"] == "error"
    assert dup_res["stopped_reason"] == "write_outcome_uncertain"
    assert dup_res["uncertain_writes"] == 1
    assert dup_res["imported"] == 0
    assert dup_res["docs_written"] == 1
    dup_anchor = dup_dir / f".{dup_ledger.name}.anchor"
    dup_rows = bc.load_ledger_entries(dup_anchor)
    assert dup_rows[-1]["status"] == "write_outcome_uncertain"
    assert dup_rows[-1]["error_class"] == "ledger_out_replaced"


def test_round16_mid_run_parent_chmod_rejected_as_ledger_dir_insecure(tmp_path, monkeypatch):
    manifest_path, roots, entries = _build_codex_manifest(tmp_path / "midchmod", ("midchmod1",))
    os.chmod(tmp_path / "midchmod", 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    ledger_dir = tmp_path / "midchmod" / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger = ledger_dir / "ledger.jsonl"
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-midchmod",
        base_url="http://127.0.0.1:15984",
    )
    writes = [0]
    orig_put = store.put_if_absent

    def _count_put(doc):
        writes[0] += 1
        return orig_put(doc)

    store.put_if_absent = _count_put
    original_append = bc.ExclusiveLedgerHandle.append_entry
    changed = {"done": False}

    def _chmod_after_intent(self, record):
        original_append(self, record)
        if record.get("event") == "write_intent" and not changed["done"]:
            os.chmod(ledger_dir, 0o755)
            changed["done"] = True

    monkeypatch.setattr(bc.ExclusiveLedgerHandle, "append_entry", _chmod_after_intent)
    try:
        res = bc.run_manifest_migration(
            store=store,
            manifest=manifest,
            roots=roots,
            batch_id="midchmod-b1",
            strict_put_if_absent=True,
            ledger_out=ledger,
        )
    finally:
        os.chmod(ledger_dir, 0o700)
    monkeypatch.undo()
    assert changed["done"] is True
    assert res["status"] == "error"
    assert res["error_class"] == "ledger_dir_insecure"
    assert res["docs_written"] == 0
    assert writes[0] == 0
    assert store.get(dm.session_doc_id(entries[0]["session_id_hash"])) is None


def test_round16_fence_v2_run_id_resume_identity_and_early_retained_artifacts(tmp_path):
    # (a) Pre-existing fence blocks open_exclusive_ledger_handle before creating an orphan .anchor.
    _ensure_fence_root_dirs()
    pre_root = tmp_path / "prefence"
    pre_root.mkdir()
    os.chmod(pre_root, 0o700)
    pre_dir = pre_root / "ledgerdir"
    pre_dir.mkdir()
    os.chmod(pre_dir, 0o700)
    pre_ledger = pre_dir / "ledger.jsonl"
    pre_anchor = pre_dir / f".{pre_ledger.name}.anchor"
    assert _BACKFILL_STATE_DIR is not None
    pre_fence = _BACKFILL_STATE_DIR / bc._fence_name_for_ledger(pre_ledger)
    pre_fence.write_text('{"schema_version":"stale"}\n', encoding="utf-8")
    os.chmod(pre_fence, 0o600)
    with pytest.raises(ValueError, match="ledger_fence_exists"):
        bc.open_exclusive_ledger_handle(pre_ledger)
    assert not pre_anchor.exists()

    # (b) Normal run records fence-v2 metadata + run_id, and inode replacement on resume fails closed.
    manifest_path, roots, _entries = _build_codex_manifest(tmp_path / "fv2", ("fv2-1",))
    os.chmod(tmp_path / "fv2", 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    ledger_dir = tmp_path / "fv2" / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger = ledger_dir / "ledger.jsonl"
    anchor = ledger_dir / f".{ledger.name}.anchor"
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-fv2",
        base_url="http://127.0.0.1:15984",
    )
    ok = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="fv2-b1",
        strict_put_if_absent=True,
        ledger_out=ledger,
    )
    assert ok["status"] == "ok"
    assert ok["imported"] == 1

    fence_path = _BACKFILL_STATE_DIR / bc._fence_name_for_ledger(ledger)
    fence_meta = json.loads(fence_path.read_text(encoding="utf-8"))
    st_ledger = os.lstat(ledger)
    st_parent = os.stat(ledger_dir)
    st_anchor = os.lstat(anchor)
    assert fence_meta["schema_version"] == bc._FENCE_SCHEMA_VERSION
    assert fence_meta["canonical_ledger_path_hash"] == f"sha256:{fence_meta['ledger_path_sha256']}"
    assert isinstance(fence_meta["created_at_utc"], str) and fence_meta["created_at_utc"].endswith("Z")
    assert isinstance(fence_meta["run_id"], str) and len(fence_meta["run_id"]) >= 16
    assert fence_meta["ledger_dev"] == st_ledger.st_dev
    assert fence_meta["ledger_ino"] == st_ledger.st_ino
    assert fence_meta["parent_dev"] == st_parent.st_dev
    assert fence_meta["parent_ino"] == st_parent.st_ino
    assert fence_meta["anchor_dev"] == st_anchor.st_dev
    assert fence_meta["anchor_ino"] == st_anchor.st_ino

    with pytest.raises(ValueError, match="ledger_already_completed"):
        bc.open_exclusive_ledger_handle(ledger, allow_existing=True)

    # Genuinely incomplete timed-out ledger rejects both single-ledger and forged-anchor swaps.
    inc_ledger = ledger_dir / "inc-ledger.jsonl"
    inc_anchor = ledger_dir / f".{inc_ledger.name}.anchor"
    clock = [0.0]

    def _mono():
        clock[0] += 1.0
        return clock[0]

    inc_res = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="fv2-inc",
        strict_put_if_absent=True,
        timeout_seconds=0.05,
        ledger_out=inc_ledger,
        monotonic_fn=_mono,
    )
    assert inc_res["status"] == "error"
    assert inc_res["docs_written"] == 0

    inc_ledger.unlink()
    inc_ledger.write_text("", encoding="utf-8")
    os.chmod(inc_ledger, 0o600)
    with pytest.raises(ValueError, match="ledger_resume_identity_mismatch"):
        bc.open_exclusive_ledger_handle(inc_ledger, allow_existing=True)

    inc_anchor.unlink()
    os.link(inc_ledger, inc_anchor)
    with pytest.raises(ValueError, match="ledger_resume_identity_mismatch"):
        bc.open_exclusive_ledger_handle(inc_ledger, allow_existing=True)

    # (c) Early error report still includes retained_artifacts metadata.
    bad_dir = tmp_path / "fv2" / "bad0755"
    bad_dir.mkdir()
    os.chmod(bad_dir, 0o755)
    early_res = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="fv2-early",
        strict_put_if_absent=True,
        ledger_out=bad_dir / "ledger.jsonl",
    )
    assert early_res["status"] == "error"
    assert early_res["error_class"] == "ledger_dir_insecure"
    assert isinstance(early_res.get("retained_artifacts"), list)
    assert isinstance(ok.get("retained_artifacts"), list)
    assert len(ok["retained_artifacts"]) >= 1



def test_round17_resume_rejects_parent_rename_recreated_dir_empty_ledger_and_new_anchor(
    tmp_path,
):
    root_dir = tmp_path / "r17parent"
    manifest_path, roots, entries = _build_codex_manifest(root_dir, ("r17p1",))
    os.chmod(root_dir, 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    ledger_dir = root_dir / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger = ledger_dir / "ledger.jsonl"

    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-r17parent",
        base_url="http://127.0.0.1:15984",
    )
    writes = [0]
    orig_put = store.put_if_absent

    def _count_put(doc):
        writes[0] += 1
        return orig_put(doc)

    store.put_if_absent = _count_put
    clock = [0.0]

    def _mono():
        clock[0] += 1.0
        return clock[0]

    first = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="r17p-b1",
        strict_put_if_absent=True,
        timeout_seconds=0.05,
        ledger_out=ledger,
        monotonic_fn=_mono,
    )
    assert first["status"] == "error"
    assert first["docs_written"] == 0
    assert writes[0] == 0
    assert first["retention_required"] is True
    assert first["retained_artifacts"] == ["ledger", "fence", "anchor", "journal"]

    renamed_dir = root_dir / "ledgerdir_old"
    ledger_dir.rename(renamed_dir)
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger.write_text("", encoding="utf-8")
    os.chmod(ledger, 0o600)
    os.link(ledger, ledger_dir / f".{ledger.name}.anchor")

    resumed = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="r17p-b1",
        strict_put_if_absent=True,
        resume_from_ledger=ledger,
        ledger_out=ledger,
    )
    assert resumed["status"] == "error"
    assert resumed["error_class"] == "ledger_resume_identity_mismatch"
    assert resumed["docs_written"] == 0
    assert writes[0] == 0
    assert store.get(dm.session_doc_id(entries[0]["session_id_hash"])) is None


def test_round17_resume_rejects_ledger_swap_single_and_forged_anchor_zero_writes(tmp_path):
    root_dir = tmp_path / "r17swap"
    manifest_path, roots, entries = _build_codex_manifest(root_dir, ("r17s1",))
    os.chmod(root_dir, 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    ledger_dir = root_dir / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger = ledger_dir / "ledger.jsonl"
    anchor = ledger_dir / f".{ledger.name}.anchor"

    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-r17swap",
        base_url="http://127.0.0.1:15984",
    )
    writes = [0]
    orig_put = store.put_if_absent

    def _count_put(doc):
        writes[0] += 1
        return orig_put(doc)

    store.put_if_absent = _count_put
    clock = [0.0]

    def _mono():
        clock[0] += 1.0
        return clock[0]

    first = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="r17s-b1",
        strict_put_if_absent=True,
        timeout_seconds=0.05,
        ledger_out=ledger,
        monotonic_fn=_mono,
    )
    assert first["status"] == "error"
    assert writes[0] == 0

    # (a) Swap ledger.jsonl only while original .anchor remains untouched.
    ledger.unlink()
    ledger.write_text("", encoding="utf-8")
    os.chmod(ledger, 0o600)
    single_swap = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="r17s-b1",
        strict_put_if_absent=True,
        resume_from_ledger=ledger,
        ledger_out=ledger,
    )
    assert single_swap["status"] == "error"
    assert single_swap["error_class"] == "ledger_resume_identity_mismatch"
    assert single_swap["docs_written"] == 0
    assert writes[0] == 0

    # (b) Forged .anchor hardlinked to the swapped ledger also fails identity mismatch.
    anchor.unlink()
    os.link(ledger, anchor)
    forged_anchor = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="r17s-b1",
        strict_put_if_absent=True,
        resume_from_ledger=ledger,
        ledger_out=ledger,
    )
    assert forged_anchor["status"] == "error"
    assert forged_anchor["error_class"] == "ledger_resume_identity_mismatch"
    assert forged_anchor["docs_written"] == 0
    assert writes[0] == 0

    # (c) Symlink .anchor is rejected specifically as ledger_anchor_replaced.
    anchor.unlink()
    anchor.symlink_to(ledger)
    sym_anchor = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="r17s-b1",
        strict_put_if_absent=True,
        resume_from_ledger=ledger,
        ledger_out=ledger,
    )
    assert sym_anchor["status"] == "error"
    assert sym_anchor["error_class"] == "ledger_anchor_replaced"
    assert sym_anchor["docs_written"] == 0
    assert writes[0] == 0
    assert store.get(dm.session_doc_id(entries[0]["session_id_hash"])) is None


def test_round17_resume_rejects_journal_run_id_tampering_and_corrupt_fence_metadata(
    tmp_path,
):
    root_dir = tmp_path / "r17tamper"
    manifest_path, roots, entries = _build_codex_manifest(root_dir, ("r17t1",))
    os.chmod(root_dir, 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    ledger_dir = root_dir / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger = ledger_dir / "ledger.jsonl"

    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-r17tamper",
        base_url="http://127.0.0.1:15984",
    )
    writes = [0]
    orig_put = store.put_if_absent

    def _count_put(doc):
        writes[0] += 1
        return orig_put(doc)

    store.put_if_absent = _count_put
    clock = [0.0]

    def _mono():
        clock[0] += 1.0
        return clock[0]

    first = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="r17t-b1",
        strict_put_if_absent=True,
        timeout_seconds=0.05,
        ledger_out=ledger,
        monotonic_fn=_mono,
    )
    assert first["status"] == "error"
    assert writes[0] == 0

    assert _BACKFILL_STATE_DIR is not None
    fence_name = bc._fence_name_for_ledger(ledger)
    fence_path = _BACKFILL_STATE_DIR / fence_name
    journal_path = _BACKFILL_STATE_DIR / f"{fence_name}.journal"
    orig_fence_text = fence_path.read_text(encoding="utf-8")
    fence_meta = json.loads(orig_fence_text)
    orig_journal_bytes = journal_path.read_bytes()

    # (a) Single-line journal run_id tampering fails closed with 0 writes.
    tampered_line = (
        json.dumps(
            {
                "state": "run_started",
                "run_id": "tampered-run-id",
                "recorded_at_utc": "2026-01-01T00:00:00Z",
                "pid": 1,
            },
            sort_keys=True,
        )
        + "\n"
    )
    journal_path.write_text(tampered_line, encoding="utf-8")
    res_single = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="r17t-b1",
        strict_put_if_absent=True,
        resume_from_ledger=ledger,
        ledger_out=ledger,
    )
    assert res_single["status"] == "error"
    assert res_single["error_class"] == "ledger_resume_identity_mismatch"
    assert res_single["docs_written"] == 0
    assert writes[0] == 0

    # (b) Multi-line journal with tampered earlier line and matching last line still fails closed.
    genuine_line = (
        json.dumps(
            {
                "state": "run_started",
                "run_id": fence_meta["run_id"],
                "recorded_at_utc": "2026-01-01T00:00:01Z",
                "pid": 1,
            },
            sort_keys=True,
        )
        + "\n"
    )
    journal_path.write_text(tampered_line + genuine_line, encoding="utf-8")
    res_multi = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="r17t-b1",
        strict_put_if_absent=True,
        resume_from_ledger=ledger,
        ledger_out=ledger,
    )
    assert res_multi["status"] == "error"
    assert res_multi["error_class"] == "ledger_journal_corrupt"
    assert res_multi["docs_written"] == 0
    assert writes[0] == 0

    # (c) Restore valid journal and verify strict fence metadata parser rejects malformed payloads.
    journal_path.write_bytes(orig_journal_bytes)
    bad_extra = dict(fence_meta, unexpected="extra")
    bad_missing = {k: v for k, v in fence_meta.items() if k != "canonical_ledger_path_hash"}
    bad_utc = dict(fence_meta, created_at_utc="not-a-utc-timestamp")
    bad_pid = dict(fence_meta, pid=True)
    bad_hash = dict(fence_meta, canonical_ledger_path_hash="sha256:" + ("0" * 64))

    for bad_payload in (
        json.dumps(bad_extra).encode("utf-8"),
        json.dumps(bad_missing).encode("utf-8"),
        json.dumps(bad_utc).encode("utf-8"),
        json.dumps(bad_pid).encode("utf-8"),
        json.dumps(bad_hash).encode("utf-8"),
        b'{"schema_version":',
    ):
        fence_path.write_bytes(bad_payload)
        res_fence = bc.run_manifest_migration(
            store=store,
            manifest=manifest,
            roots=roots,
            batch_id="r17t-b1",
            strict_put_if_absent=True,
            resume_from_ledger=ledger,
            ledger_out=ledger,
        )
        assert res_fence["status"] == "error"
        assert res_fence["error_class"] == "ledger_resume_identity_mismatch"
        assert res_fence["docs_written"] == 0
        assert writes[0] == 0

    assert store.get(dm.session_doc_id(entries[0]["session_id_hash"])) is None


def test_round17_startup_failure_reports_retention_required_and_actual_artifacts(
    tmp_path, monkeypatch, capsys
):
    real_fsync = os.fsync

    def _run_fsync_failure_case(name: str, when_fn):
        case_root = tmp_path / name
        manifest_path, roots, _entries = _build_codex_manifest(case_root, (name,))
        os.chmod(case_root, 0o700)
        manifest = bc.load_target_manifest(manifest_path)
        case_home = case_root / "home"
        case_home.mkdir()
        os.chmod(case_home, 0o700)
        ledger_dir = case_root / "ledgerdir"
        ledger_dir.mkdir()
        os.chmod(ledger_dir, 0o700)
        ledger = ledger_dir / "ledger.jsonl"
        anchor = ledger_dir / f".{ledger.name}.anchor"
        state_dir = case_home / ".local" / "state" / "neuron-backfill"
        fence = state_dir / bc._fence_name_for_ledger(ledger)
        journal = state_dir / f"{bc._fence_name_for_ledger(ledger)}.journal"
        store = InMemoryCouchDBSourceStore(
            db_name="transcript_source",
            instance_start_time=f"inst-{name}",
            base_url="http://127.0.0.1:15984",
        )
        writes = [0]
        orig_put = store.put_if_absent

        def _count_put(doc):
            writes[0] += 1
            return orig_put(doc)

        store.put_if_absent = _count_put

        def _fail_dir_fsync(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode) and when_fn(ledger, anchor, fence, journal):
                raise OSError(f"synthetic fsync failure for {name}")
            return real_fsync(fd)

        with monkeypatch.context() as m:
            m.setattr(bc.pwd, "getpwuid", lambda _uid: SimpleNamespace(pw_dir=str(case_home)))
            m.setattr(bc.os, "fsync", _fail_dir_fsync)
            res = bc.run_manifest_migration(
                store=store,
                manifest=manifest,
                roots=roots,
                batch_id=f"{name}-b1",
                strict_put_if_absent=True,
                ledger_out=ledger,
            )
        return res, writes[0]

    # (a) Fail after ledger created only
    res_a, writes_a = _run_fsync_failure_case(
        "only_ledger",
        lambda ledger, anchor, fence, journal: ledger.exists() and not anchor.exists(),
    )
    assert res_a["error_class"] == "ledger_fence_dir_durability_failed"
    assert res_a["retention_required"] is True
    assert res_a["retained_artifacts"] == ["ledger"]
    assert writes_a == 0

    # (b) Fail after ledger + anchor created
    res_b, writes_b = _run_fsync_failure_case(
        "ledger_anchor",
        lambda ledger, anchor, fence, journal: anchor.exists() and not fence.exists(),
    )
    assert res_b["error_class"] == "ledger_anchor_durability_failed"
    assert res_b["retention_required"] is True
    assert res_b["retained_artifacts"] == ["ledger", "anchor"]
    assert writes_b == 0

    # (c) Fail after ledger + anchor + fence created
    res_c, writes_c = _run_fsync_failure_case(
        "ledger_fence_anchor",
        lambda ledger, anchor, fence, journal: fence.exists() and not journal.exists(),
    )
    assert res_c["error_class"] == "ledger_fence_durability_failed"
    assert res_c["retention_required"] is True
    assert res_c["retained_artifacts"] == ["ledger", "fence", "anchor"]
    assert writes_c == 0

    # (d) Fail after all 4 artifacts created
    res_d, writes_d = _run_fsync_failure_case(
        "all_four",
        lambda ledger, anchor, fence, journal: journal.exists(),
    )
    assert res_d["error_class"] == "ledger_journal_dir_durability_failed"
    assert res_d["retention_required"] is True
    assert res_d["retained_artifacts"] == ["ledger", "fence", "anchor", "journal"]
    assert writes_d == 0

    # (e) Early failure before any artifact is created reports retention_required=False
    none_root = tmp_path / "r17none"
    none_manifest_path, none_roots, _ = _build_codex_manifest(none_root, ("r17none",))
    os.chmod(none_root, 0o700)
    none_manifest = bc.load_target_manifest(none_manifest_path)
    insecure_dir = none_root / "insecure0755"
    insecure_dir.mkdir()
    os.chmod(insecure_dir, 0o755)
    none_store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-r17none",
        base_url="http://127.0.0.1:15984",
    )
    res_e = bc.run_manifest_migration(
        store=none_store,
        manifest=none_manifest,
        roots=none_roots,
        batch_id="r17none-b1",
        strict_put_if_absent=True,
        ledger_out=insecure_dir / "ledger.jsonl",
    )
    assert res_e["error_class"] == "ledger_dir_insecure"
    assert res_e["retention_required"] is False
    assert res_e["retained_artifacts"] == []

    # (f) CLI startup failure paths report cleanup_required=False, retention_required=True, and actual artifacts
    cli_root = tmp_path / "r17cli"
    cli_manifest_path, cli_roots, _ = _build_codex_manifest(cli_root, ("r17cli1",))
    os.chmod(cli_root, 0o700)
    cli_dir = cli_root / "ledgerdir"
    cli_dir.mkdir()
    os.chmod(cli_dir, 0o700)
    cli_ledger = cli_dir / "ledger.jsonl"
    missing_approval = cli_root / "missing-approval.json"
    capsys.readouterr()

    rc1 = cli.main(
        [
            "--target-manifest",
            str(cli_manifest_path),
            "--source-root",
            f"codex={cli_roots['codex']}",
            "--batch-id",
            "r17cli-b1",
            "--strict-put-if-absent",
            "--ledger-out",
            str(cli_ledger),
            "--approval",
            str(missing_approval),
        ]
    )
    assert rc1 == 1
    out1 = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert out1["cleanup_required"] is False
    assert out1["retention_required"] is True
    assert out1["retained_artifacts"] == ["ledger", "fence", "anchor", "journal"]

    cli_ledger.unlink()
    cli_ledger.write_text("", encoding="utf-8")
    os.chmod(cli_ledger, 0o600)
    rc2 = cli.main(
        [
            "--target-manifest",
            str(cli_manifest_path),
            "--source-root",
            f"codex={cli_roots['codex']}",
            "--batch-id",
            "r17cli-b1",
            "--strict-put-if-absent",
            "--resume-from-ledger",
            str(cli_ledger),
            "--ledger-out",
            str(cli_ledger),
            "--approval",
            str(missing_approval),
        ]
    )
    assert rc2 == 2
    out2 = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert out2["status"] == "error"
    assert out2["error_class"] == "ledger_resume_identity_mismatch"
    assert out2["cleanup_required"] is False
    assert out2["retention_required"] is True
    assert out2["retained_artifacts"] == ["ledger", "fence", "anchor", "journal"]



def test_round18_journal_strict_state_transitions_reject_post_completed_duplicates_and_earlier_run_id(
    tmp_path,
):
    root_dir = tmp_path / "r18journal"
    manifest_path, roots, entries = _build_codex_manifest(root_dir, ("r18j1",))
    os.chmod(root_dir, 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    ledger_dir = root_dir / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger = ledger_dir / "ledger.jsonl"
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-r18j",
        base_url="http://127.0.0.1:15984",
    )
    ok = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="r18j-b1",
        strict_put_if_absent=True,
        ledger_out=ledger,
    )
    assert ok["status"] == "ok"
    assert ok["imported"] == 1

    assert _BACKFILL_STATE_DIR is not None
    fence_name = bc._fence_name_for_ledger(ledger)
    fence_meta = json.loads((_BACKFILL_STATE_DIR / fence_name).read_text(encoding="utf-8"))
    real_run_id = fence_meta["run_id"]
    journal_path = _BACKFILL_STATE_DIR / f"{fence_name}.journal"
    lines = journal_path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2
    assert [json.loads(ln)["state"] for ln in lines] == ["run_started", "run_completed"]

    def _jline(state: str, rid: str, ts: str = "2026-01-01T00:00:00Z") -> str:
        return (
            json.dumps(
                {
                    "state": state,
                    "run_id": rid,
                    "recorded_at_utc": ts,
                    "pid": 1,
                },
                sort_keys=True,
            )
            + "\n"
        )

    writes = [0]
    orig_put = store.put_if_absent

    def _count_put(doc):
        writes[0] += 1
        return orig_put(doc)

    store.put_if_absent = _count_put

    invalid_journals = [
        # Appending run_started after run_completed must not bypass completion check.
        _jline("run_started", real_run_id)
        + _jline("run_completed", real_run_id)
        + _jline("run_started", real_run_id),
        # Duplicate run_completed.
        _jline("run_started", real_run_id)
        + _jline("run_completed", real_run_id)
        + _jline("run_completed", real_run_id),
        # Duplicate run_started.
        _jline("run_started", real_run_id) + _jline("run_started", real_run_id),
        # Earlier row run_id tampered while terminal row matches fence.
        _jline("run_started", "tampered-earlier-run-id")
        + _jline("run_completed", real_run_id),
        # Terminal state without initial run_started.
        _jline("run_completed", real_run_id),
        # Arbitrary JSON state row after run_completed.
        _jline("run_started", real_run_id)
        + _jline("run_completed", real_run_id)
        + _jline("arbitrary", real_run_id),
        # Arbitrary raw text row after run_completed.
        _jline("run_started", real_run_id)
        + _jline("run_completed", real_run_id)
        + "arbitrary-row\n",
        # Empty existing journal.
        "",
    ]

    for payload in invalid_journals:
        journal_path.write_text(payload, encoding="utf-8")
        res = bc.run_manifest_migration(
            store=store,
            manifest=manifest,
            roots=roots,
            batch_id="r18j-b1",
            strict_put_if_absent=True,
            resume_from_ledger=ledger,
            ledger_out=ledger,
        )
        assert res["status"] == "error"
        assert res["error_class"] == "ledger_journal_corrupt"
        assert res["docs_written"] == 0
        assert writes[0] == 0

    # Legitimate multi-resume flow maintains exact single run_started until clean completion.
    multi_root = tmp_path / "r18multi"
    multi_manifest_path, multi_roots, _multi_entries = _build_codex_manifest(
        multi_root, ("m1", "m2", "m3")
    )
    os.chmod(multi_root, 0o700)
    multi_manifest = bc.load_target_manifest(multi_manifest_path)
    multi_dir = multi_root / "ledgerdir"
    multi_dir.mkdir()
    os.chmod(multi_dir, 0o700)
    multi_ledger = multi_dir / "ledger.jsonl"
    multi_journal = _BACKFILL_STATE_DIR / f"{bc._fence_name_for_ledger(multi_ledger)}.journal"
    multi_store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-r18m",
        base_url="http://127.0.0.1:15984",
    )

    step1 = bc.run_manifest_migration(
        store=multi_store,
        manifest=multi_manifest,
        roots=multi_roots,
        batch_id="r18m-b1",
        max_chunks_per_batch=1,
        strict_put_if_absent=True,
        ledger_out=multi_ledger,
    )
    assert step1["errors"] == 0
    assert step1["imported"] == 1
    multi_fence_meta = json.loads(
        (_BACKFILL_STATE_DIR / bc._fence_name_for_ledger(multi_ledger)).read_text(
            encoding="utf-8"
        )
    )
    multi_run_id = multi_fence_meta["run_id"]
    dir_fd = os.open(_BACKFILL_STATE_DIR, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        assert bc._read_journal_state(dir_fd, multi_journal.name) == (
            ("run_started", multi_run_id),
        )

        step2 = bc.run_manifest_migration(
            store=multi_store,
            manifest=multi_manifest,
            roots=multi_roots,
            batch_id="r18m-b1",
            max_chunks_per_batch=1,
            strict_put_if_absent=True,
            resume_from_ledger=multi_ledger,
            ledger_out=multi_ledger,
        )
        assert step2["errors"] == 0
        assert step2["imported"] == 1
        assert bc._read_journal_state(dir_fd, multi_journal.name) == (
            ("run_started", multi_run_id),
        )

        step3 = bc.run_manifest_migration(
            store=multi_store,
            manifest=multi_manifest,
            roots=multi_roots,
            batch_id="r18m-b1",
            strict_put_if_absent=True,
            resume_from_ledger=multi_ledger,
            ledger_out=multi_ledger,
        )
        assert step3["status"] == "ok"
        assert step3["imported"] == 1
        assert bc._read_journal_state(dir_fd, multi_journal.name) == (
            ("run_started", multi_run_id),
            ("run_completed", multi_run_id),
        )
    finally:
        os.close(dir_fd)

    step4 = bc.run_manifest_migration(
        store=multi_store,
        manifest=multi_manifest,
        roots=multi_roots,
        batch_id="r18m-b1",
        strict_put_if_absent=True,
        resume_from_ledger=multi_ledger,
        ledger_out=multi_ledger,
    )
    assert step4["status"] == "error"
    assert step4["error_class"] == "ledger_already_completed"
    assert entries[0]["session_id_hash"]


def test_round18_cli_resume_uses_locked_handle_snapshot_across_temp_swap_and_restore(
    tmp_path, monkeypatch, capsys
):
    root_dir = tmp_path / "r18cli"
    manifest_path, roots, entries = _build_codex_manifest(root_dir, ("r18c1", "r18c2", "r18c3"))
    os.chmod(root_dir, 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    ledger_dir = root_dir / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger = ledger_dir / "ledger.jsonl"
    backup = root_dir / "ledger.backup"
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-r18cli",
        base_url="http://127.0.0.1:15984",
    )

    first = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="r18cli-b1",
        max_chunks_per_batch=2,
        strict_put_if_absent=True,
        ledger_out=ledger,
    )
    assert first["errors"] == 0
    assert first["imported"] == 2
    assert first["stopped_reason"] == "max_chunks_per_batch_reached"

    app_path = root_dir / "r18cli-app.json"
    argv = [
        "--target-manifest",
        str(manifest_path),
        "--source-root",
        f"codex={roots['codex']}",
        "--batch-id",
        "r18cli-b1",
        "--strict-put-if-absent",
        "--resume-from-ledger",
        str(ledger),
        "--ledger-out",
        str(ledger),
        "--approval",
        str(app_path),
    ]
    _write_v2_approval(
        app_path,
        argv=argv,
        instance_start_time=str(store.get_db_identity()["db_instance_id"]),
        manifest_sha256=manifest.manifest_sha256,
        batch_id="r18cli-b1",
        max_sessions=1,
    )

    monkeypatch.setenv("COUCHDB_URL", "http://127.0.0.1:15984")
    monkeypatch.setenv("COUCHDB_DB", "transcript_source")

    reopens = [0]
    swapped = {"done": False}
    restored = {"done": False}
    orig_open_handle = cli.open_exclusive_ledger_handle
    orig_read_snap = cli.read_verified_ledger_snapshot

    def _spy_read_snap(path):
        reopens[0] += 1
        return orig_read_snap(path)

    def _open_then_temp_swap(path, **kwargs):
        handle = orig_open_handle(path, **kwargs)
        if Path(path) == ledger and not swapped["done"]:
            os.replace(ledger, backup)
            ledger.write_text("", encoding="utf-8")
            os.chmod(ledger, 0o600)
            swapped["done"] = True
        return handle

    def _build_store_after_restore(**_kwargs):
        assert reopens[0] == 0
        if backup.exists() and not restored["done"]:
            os.replace(backup, ledger)
            restored["done"] = True
        return store

    with monkeypatch.context() as m:
        m.setattr(cli, "read_verified_ledger_snapshot", _spy_read_snap)
        m.setattr(bc, "read_verified_ledger_snapshot", _spy_read_snap)
        m.setattr(cli, "open_exclusive_ledger_handle", _open_then_temp_swap)
        m.setattr(cli, "build_store_from_env", _build_store_after_restore)
        capsys.readouterr()
        rc = cli.main(argv)
        out = json.loads(capsys.readouterr().out)

    assert swapped["done"] is True
    assert restored["done"] is True
    assert rc == 0
    assert reopens[0] == 0
    assert out["skipped_already_imported"] == 2
    assert out["selected"] == 1
    assert out["imported"] == 1
    assert store.get(dm.session_doc_id(entries[2]["session_id_hash"])) is not None

    # Unrestored swap before verify_path_identity() still fails closed with exit 2 and 0 new writes.
    unrest_root = tmp_path / "r18unrest"
    un_manifest_path, un_roots, un_entries = _build_codex_manifest(unrest_root, ("u1", "u2"))
    os.chmod(unrest_root, 0o700)
    un_manifest = bc.load_target_manifest(un_manifest_path)
    un_dir = unrest_root / "ledgerdir"
    un_dir.mkdir()
    os.chmod(un_dir, 0o700)
    un_ledger = un_dir / "ledger.jsonl"
    un_backup = unrest_root / "unledger.backup"
    un_store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-r18u",
        base_url="http://127.0.0.1:15984",
    )
    un_first = bc.run_manifest_migration(
        store=un_store,
        manifest=un_manifest,
        roots=un_roots,
        batch_id="r18u-b1",
        max_chunks_per_batch=1,
        strict_put_if_absent=True,
        ledger_out=un_ledger,
    )
    assert un_first["imported"] == 1

    un_app = unrest_root / "u-app.json"
    un_argv = [
        "--target-manifest",
        str(un_manifest_path),
        "--source-root",
        f"codex={un_roots['codex']}",
        "--batch-id",
        "r18u-b1",
        "--strict-put-if-absent",
        "--resume-from-ledger",
        str(un_ledger),
        "--ledger-out",
        str(un_ledger),
        "--approval",
        str(un_app),
    ]
    _write_v2_approval(
        un_app,
        argv=un_argv,
        instance_start_time=str(un_store.get_db_identity()["db_instance_id"]),
        manifest_sha256=un_manifest.manifest_sha256,
        batch_id="r18u-b1",
        max_sessions=1,
    )

    def _open_then_unrestored_swap(path, **kwargs):
        handle = orig_open_handle(path, **kwargs)
        if Path(path) == un_ledger:
            os.replace(un_ledger, un_backup)
            un_ledger.write_text("", encoding="utf-8")
            os.chmod(un_ledger, 0o600)
        return handle

    with monkeypatch.context() as m:
        m.setattr(cli, "open_exclusive_ledger_handle", _open_then_unrestored_swap)
        m.setattr(cli, "build_store_from_env", lambda **_kwargs: un_store)
        capsys.readouterr()
        un_rc = cli.main(un_argv)
        un_out = json.loads(capsys.readouterr().out)

    assert un_rc == 2
    assert un_out["error_class"] == "ledger_out_replaced"
    assert un_store.get(dm.session_doc_id(un_entries[1]["session_id_hash"])) is None

    # Restore original inode, then verify symlink --resume-from-ledger pointing to --ledger-out fails closed.
    os.replace(un_backup, un_ledger)
    sym_resume = unrest_root / "sym-resume.jsonl"
    sym_resume.symlink_to(un_ledger)
    sym_argv = [
        "--target-manifest",
        str(un_manifest_path),
        "--source-root",
        f"codex={un_roots['codex']}",
        "--batch-id",
        "r18u-b1",
        "--strict-put-if-absent",
        "--resume-from-ledger",
        str(sym_resume),
        "--ledger-out",
        str(un_ledger),
        "--approval",
        str(un_app),
    ]
    capsys.readouterr()
    sym_rc = cli.main(sym_argv)
    sym_out = json.loads(capsys.readouterr().out)
    assert sym_rc == 2
    assert sym_out["error_class"] == "ledger_symlink_rejected"
    assert un_store.get(dm.session_doc_id(un_entries[1]["session_id_hash"])) is None



def test_round19_design_a_live_resume_ledger_out_mismatch_zero_writes_and_zero_artifacts(
    tmp_path, monkeypatch, capsys
):
    root_dir = tmp_path / "r19mismatch"
    manifest_path, roots, entries = _build_codex_manifest(root_dir, ("r19m1", "r19m2"))
    os.chmod(root_dir, 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    ledger_dir = root_dir / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger_a = ledger_dir / "ledger-a.jsonl"
    ledger_b = root_dir / "uncreated_out_dir" / "ledger-b.jsonl"
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-r19m",
        base_url="http://127.0.0.1:15984",
    )

    step1 = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="r19m-b1",
        max_chunks_per_batch=1,
        strict_put_if_absent=True,
        ledger_out=ledger_a,
    )
    assert step1["errors"] == 0
    assert step1["imported"] == 1
    assert step1["stopped_reason"] == "max_chunks_per_batch_reached"

    writes = [0]
    orig_put = store.put_if_absent

    def _count_put(doc):
        writes[0] += 1
        return orig_put(doc)

    store.put_if_absent = _count_put

    # (a) Direct API rejects differing resume_from_ledger vs ledger_out with 0 writes & 0 new artifacts.
    res = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="r19m-b1",
        strict_put_if_absent=True,
        resume_from_ledger=ledger_a,
        ledger_out=ledger_b,
    )
    assert res["status"] == "error"
    assert res["error_class"] == "resume_ledger_out_mismatch"
    assert res["docs_written"] == 0
    assert writes[0] == 0
    assert res["retention_required"] is False
    assert res["retained_artifacts"] == []
    assert not ledger_b.exists()
    assert not ledger_b.parent.exists()
    assert _BACKFILL_STATE_DIR is not None
    assert not (_BACKFILL_STATE_DIR / bc._fence_name_for_ledger(ledger_b)).exists()
    assert store.get(dm.session_doc_id(entries[1]["session_id_hash"])) is None

    # (b) Live CLI rejects differing --resume-from-ledger vs --ledger-out before opening/creating ledger_b.
    app_path = root_dir / "r19m-app.json"
    argv = [
        "--target-manifest",
        str(manifest_path),
        "--source-root",
        f"codex={roots['codex']}",
        "--batch-id",
        "r19m-b1",
        "--strict-put-if-absent",
        "--resume-from-ledger",
        str(ledger_a),
        "--ledger-out",
        str(ledger_b),
        "--approval",
        str(app_path),
    ]
    _write_v2_approval(
        app_path,
        argv=argv,
        instance_start_time="inst-r19m",
        manifest_sha256=manifest.manifest_sha256,
        batch_id="r19m-b1",
        max_sessions=1,
    )
    monkeypatch.setenv("COUCHDB_URL", "http://127.0.0.1:15984")
    monkeypatch.setenv("COUCHDB_DB", "transcript_source")
    monkeypatch.setattr(cli, "build_store_from_env", lambda **_kwargs: store)
    capsys.readouterr()
    rc = cli.main(argv)
    out = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    monkeypatch.undo()

    assert rc == 2
    assert out["status"] == "error"
    assert out["error_class"] == "resume_ledger_out_mismatch"
    assert out["mutation_performed"] is False
    assert out["network_used"] is False
    assert out["retention_required"] is False
    assert out["retained_artifacts"] == []
    assert writes[0] == 0
    assert not ledger_b.exists()
    assert not ledger_b.parent.exists()
    assert store.get(dm.session_doc_id(entries[1]["session_id_hash"])) is None


def test_round19_design_a_live_resume_only_uses_same_ledger_and_preserves_completion_block(
    tmp_path, monkeypatch, capsys
):
    root_dir = tmp_path / "r19only"
    manifest_path, roots, _entries = _build_codex_manifest(root_dir, ("r19o1", "r19o2", "r19o3"))
    os.chmod(root_dir, 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    ledger_dir = root_dir / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger = ledger_dir / "ledger.jsonl"
    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-r19o",
        base_url="http://127.0.0.1:15984",
    )

    step1 = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="r19o-b1",
        max_chunks_per_batch=1,
        strict_put_if_absent=True,
        ledger_out=ledger,
    )
    assert step1["errors"] == 0
    assert step1["imported"] == 1

    assert _BACKFILL_STATE_DIR is not None
    fence_name = bc._fence_name_for_ledger(ledger)
    journal_name = f"{fence_name}.journal"
    run_id = json.loads((_BACKFILL_STATE_DIR / fence_name).read_text(encoding="utf-8"))["run_id"]
    dir_fd = os.open(_BACKFILL_STATE_DIR, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        assert bc._read_journal_state(dir_fd, journal_name) == (("run_started", run_id),)

        # (a) Direct API with resume_from_ledger only (ledger_out=None) reuses the resumed ledger directly.
        step2 = bc.run_manifest_migration(
            store=store,
            manifest=manifest,
            roots=roots,
            batch_id="r19o-b1",
            max_chunks_per_batch=1,
            strict_put_if_absent=True,
            resume_from_ledger=ledger,
            ledger_out=None,
        )
        assert step2["errors"] == 0
        assert step2["skipped_already_imported"] == 1
        assert step2["imported"] == 1
        assert {p.name for p in ledger_dir.iterdir()} == {ledger.name, f".{ledger.name}.anchor"}
        assert bc._read_journal_state(dir_fd, journal_name) == (("run_started", run_id),)

        # (b) Live CLI with --resume-from-ledger ONLY (no --ledger-out) reuses locked handle snapshot cleanly.
        app_path = root_dir / "r19o-app.json"
        cli_argv = [
            "--target-manifest",
            str(manifest_path),
            "--source-root",
            f"codex={roots['codex']}",
            "--batch-id",
            "r19o-b1",
            "--strict-put-if-absent",
            "--resume-from-ledger",
            str(ledger),
            "--approval",
            str(app_path),
        ]
        _write_v2_approval(
            app_path,
            argv=cli_argv,
            instance_start_time=str(store.get_db_identity()["db_instance_id"]),
            manifest_sha256=manifest.manifest_sha256,
            batch_id="r19o-b1",
            max_sessions=1,
        )
        reopens = [0]
        orig_snap = cli.read_verified_ledger_snapshot

        def _spy_snap(path):
            reopens[0] += 1
            return orig_snap(path)

        with monkeypatch.context() as m:
            m.setenv("COUCHDB_URL", "http://127.0.0.1:15984")
            m.setenv("COUCHDB_DB", "transcript_source")
            m.setattr(cli, "build_store_from_env", lambda **_kwargs: store)
            m.setattr(cli, "read_verified_ledger_snapshot", _spy_snap)
            m.setattr(bc, "read_verified_ledger_snapshot", _spy_snap)
            capsys.readouterr()
            rc = cli.main(cli_argv)
            out = json.loads(capsys.readouterr().out.strip().splitlines()[-1])

        assert rc == 0
        assert reopens[0] == 0
        assert out["skipped_already_imported"] == 2
        assert out["selected"] == 1
        assert out["imported"] == 1
        assert {p.name for p in ledger_dir.iterdir()} == {ledger.name, f".{ledger.name}.anchor"}
        assert bc._read_journal_state(dir_fd, journal_name) == (
            ("run_started", run_id),
            ("run_completed", run_id),
        )
    finally:
        os.close(dir_fd)

    # (c) Completed ledger block remains enforced for resume-only invocations (0 writes).
    writes = [0]
    orig_put = store.put_if_absent

    def _count_put(doc):
        writes[0] += 1
        return orig_put(doc)

    store.put_if_absent = _count_put
    done_direct = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="r19o-b1",
        strict_put_if_absent=True,
        resume_from_ledger=ledger,
        ledger_out=None,
    )
    assert done_direct["status"] == "error"
    assert done_direct["error_class"] == "ledger_already_completed"
    assert done_direct["docs_written"] == 0
    assert writes[0] == 0

    with monkeypatch.context() as m:
        m.setenv("COUCHDB_URL", "http://127.0.0.1:15984")
        m.setenv("COUCHDB_DB", "transcript_source")
        m.setattr(cli, "build_store_from_env", lambda **_kwargs: store)
        capsys.readouterr()
        rc_done = cli.main(cli_argv)
        out_done = json.loads(capsys.readouterr().out.strip().splitlines()[-1])

    assert rc_done == 2
    assert out_done["status"] == "error"
    assert out_done["error_class"] == "ledger_already_completed"
    assert writes[0] == 0



def test_round20_resume_snapshot_mismatch_rejected_for_owned_and_external_handles_zero_writes(
    tmp_path,
):
    from dataclasses import replace as dc_replace

    root_dir = tmp_path / "r20snap"
    manifest_path, roots, entries = _build_codex_manifest(root_dir, ("r20-1", "r20-2", "r20-3"))
    os.chmod(root_dir, 0o700)
    manifest = bc.load_target_manifest(manifest_path)
    ledger_dir = root_dir / "ledgerdir"
    ledger_dir.mkdir()
    os.chmod(ledger_dir, 0o700)
    ledger_a = ledger_dir / "ledger-a.jsonl"
    ledger_other = ledger_dir / "ledger-other.jsonl"

    store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-r20",
        base_url="http://127.0.0.1:15984",
    )

    step1 = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="r20-b1",
        max_chunks_per_batch=1,
        strict_put_if_absent=True,
        ledger_out=ledger_a,
    )
    assert step1["errors"] == 0
    assert step1["imported"] == 1
    stale_snap = bc.read_verified_ledger_snapshot(ledger_a)

    step2 = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="r20-b1",
        max_chunks_per_batch=1,
        strict_put_if_absent=True,
        resume_from_ledger=ledger_a,
        ledger_out=None,
    )
    assert step2["errors"] == 0
    assert step2["imported"] == 1

    # Distinct ledger on disk gives a distinct dev/ino/sha256/byte_size snapshot.
    other_store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-r20",
        base_url="http://127.0.0.1:15984",
    )
    other_res = bc.run_manifest_migration(
        store=other_store,
        manifest=manifest,
        roots=roots,
        batch_id="r20-b1",
        max_chunks_per_batch=1,
        strict_put_if_absent=True,
        ledger_out=ledger_other,
    )
    assert other_res["imported"] == 1
    other_snap = bc.read_verified_ledger_snapshot(ledger_other)

    writes = [0]
    orig_put = store.put_if_absent

    def _count_put(doc):
        writes[0] += 1
        return orig_put(doc)

    store.put_if_absent = _count_put
    assert _BACKFILL_STATE_DIR is not None
    journal_a = _BACKFILL_STATE_DIR / f"{bc._fence_name_for_ledger(ledger_a)}.journal"
    before_ledger_entries = {p.name for p in ledger_dir.iterdir()}
    before_state_entries = {p.name for p in _BACKFILL_STATE_DIR.iterdir()}
    before_ledger_a_bytes = ledger_a.read_bytes()
    before_journal_a_bytes = journal_a.read_bytes()

    def _assert_no_new_artifacts_or_writes(res: dict) -> None:
        assert res["status"] == "error"
        assert res["error_class"] == "resume_snapshot_mismatch"
        assert res["docs_written"] == 0
        assert res["retention_required"] is True
        assert res["retained_artifacts"] == ["ledger", "fence", "anchor", "journal"]
        assert writes[0] == 0
        assert {p.name for p in ledger_dir.iterdir()} == before_ledger_entries
        assert {p.name for p in _BACKFILL_STATE_DIR.iterdir()} == before_state_entries
        assert ledger_a.read_bytes() == before_ledger_a_bytes
        assert journal_a.read_bytes() == before_journal_a_bytes

    # (a) Owned handle same-path resume with stale snapshot (same dev/ino, old sha256/byte_size).
    res_stale = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="r20-b1",
        strict_put_if_absent=True,
        resume_from_ledger=ledger_a,
        resume_ledger_snapshot=stale_snap,
        ledger_out=ledger_a,
    )
    _assert_no_new_artifacts_or_writes(res_stale)

    # (b) Owned handle same-path resume with snapshot from another ledger.
    res_other = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="r20-b1",
        strict_put_if_absent=True,
        resume_from_ledger=ledger_a,
        resume_ledger_snapshot=other_snap,
        ledger_out=ledger_a,
    )
    _assert_no_new_artifacts_or_writes(res_other)

    # (c) External locked handle rejects cross-ledger, stale-time, and single-field mismatched snapshots without creating any new ledger/fence/anchor/journal.
    ext_handle = bc.open_exclusive_ledger_handle(ledger_a, allow_existing=True)
    try:
        mismatched_variants = (
            other_snap,
            stale_snap,
            dc_replace(ext_handle.snapshot, stat_dev=ext_handle.snapshot.stat_dev + 1),
            dc_replace(ext_handle.snapshot, stat_ino=ext_handle.snapshot.stat_ino + 1),
            dc_replace(ext_handle.snapshot, sha256="sha256:" + ("0" * 64)),
            dc_replace(ext_handle.snapshot, byte_size=ext_handle.snapshot.byte_size + 1),
        )
        for bad_snap in mismatched_variants:
            ext_res = bc.run_manifest_migration(
                store=store,
                manifest=manifest,
                roots=roots,
                batch_id="r20-b1",
                strict_put_if_absent=True,
                resume_ledger_snapshot=bad_snap,
                ledger_out=ledger_a,
                ledger_out_handle=ext_handle,
            )
            _assert_no_new_artifacts_or_writes(ext_res)
    finally:
        ext_handle.close()

    # Fresh nonexistent ledger_out + external resume_ledger_snapshot fails BEFORE creating any artifacts.
    fresh_ledger = ledger_dir / "fresh-r20.jsonl"
    fresh_nested = root_dir / "missing_dir" / "fresh-nested.jsonl"
    for nonexistent_out in (fresh_ledger, fresh_nested):
        res_fresh = bc.run_manifest_migration(
            store=store,
            manifest=manifest,
            roots=roots,
            batch_id="r20-b1",
            strict_put_if_absent=True,
            resume_ledger_snapshot=other_snap,
            ledger_out=nonexistent_out,
        )
        assert res_fresh["status"] == "error"
        assert res_fresh["error_class"] == "resume_snapshot_requires_existing_ledger"
        assert res_fresh["docs_written"] == 0
        assert res_fresh["retention_required"] is False
        assert res_fresh["retained_artifacts"] == []
        assert writes[0] == 0
        assert not nonexistent_out.exists()
        assert not (nonexistent_out.parent / f".{nonexistent_out.name}.anchor").exists()
        fresh_fence_name = bc._fence_name_for_ledger(nonexistent_out)
        assert not (_BACKFILL_STATE_DIR / fresh_fence_name).exists()
        assert not (_BACKFILL_STATE_DIR / f"{fresh_fence_name}.journal").exists()
    assert not fresh_nested.parent.exists()
    assert {p.name for p in ledger_dir.iterdir()} == before_ledger_entries
    assert {p.name for p in _BACKFILL_STATE_DIR.iterdir()} == before_state_entries

    # Existing ledger_out without resume_from_ledger + mismatched snapshot still rejects as resume_snapshot_mismatch.
    res_existing_no_flag = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="r20-b1",
        strict_put_if_absent=True,
        resume_ledger_snapshot=other_snap,
        ledger_out=ledger_a,
    )
    _assert_no_new_artifacts_or_writes(res_existing_no_flag)

    assert store.get(dm.session_doc_id(entries[2]["session_id_hash"])) is None

    # (d) Exact matching snapshot succeeds cleanly.
    matching_snap = bc.read_verified_ledger_snapshot(ledger_a)
    ok_match = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="r20-b1",
        strict_put_if_absent=True,
        resume_from_ledger=ledger_a,
        resume_ledger_snapshot=matching_snap,
        ledger_out=ledger_a,
    )
    assert ok_match["status"] == "ok"
    assert ok_match["skipped_already_imported"] == 2
    assert ok_match["imported"] == 1
    assert store.get(dm.session_doc_id(entries[2]["session_id_hash"])) is not None

    # (e) resume_ledger_snapshot=None uses handle.snapshot normally.
    none_path, none_roots, none_entries = _build_codex_manifest(root_dir / "nonecase", ("n1", "n2"))
    os.chmod(root_dir / "nonecase", 0o700)
    none_manifest = bc.load_target_manifest(none_path)
    none_dir = root_dir / "nonecase" / "ledgerdir"
    none_dir.mkdir()
    os.chmod(none_dir, 0o700)
    none_ledger = none_dir / "ledger.jsonl"
    none_store = InMemoryCouchDBSourceStore(
        db_name="transcript_source",
        instance_start_time="inst-r20n",
        base_url="http://127.0.0.1:15984",
    )
    none_1 = bc.run_manifest_migration(
        store=none_store,
        manifest=none_manifest,
        roots=none_roots,
        batch_id="r20n-b1",
        max_chunks_per_batch=1,
        strict_put_if_absent=True,
        ledger_out=none_ledger,
    )
    assert none_1["imported"] == 1
    none_2 = bc.run_manifest_migration(
        store=none_store,
        manifest=none_manifest,
        roots=none_roots,
        batch_id="r20n-b1",
        strict_put_if_absent=True,
        resume_from_ledger=none_ledger,
        resume_ledger_snapshot=None,
        ledger_out=none_ledger,
    )
    assert none_2["status"] == "ok"
    assert none_2["skipped_already_imported"] == 1
    assert none_2["imported"] == 1
    assert none_store.get(dm.session_doc_id(none_entries[1]["session_id_hash"])) is not None


# --- PK-503 B-16 regression tests ---


def test_b16_preclassified_conflict_threshold_prevents_next_write(tmp_path):
    _, roots, entries = _build_codex_manifest(tmp_path, ("b16c1", "b16c2"))
    payload_entries = json.loads(json.dumps(entries))
    payload_entries[0]["pre_classification"] = "CONFLICT"
    payload = bc.build_target_manifest_payload(
        provider="codex",
        wave="b16",
        root_aliases={"codex": "synthetic://codex_root"},
        entries=payload_entries,
        created_at_utc="2026-06-17T00:00:00Z",
    )
    mpath = tmp_path / "b16-conflict.json"
    mpath.write_text(json.dumps(payload), encoding="utf-8")
    res = bc.run_manifest_migration(
        store=InMemoryCouchDBSourceStore(),
        manifest=bc.load_target_manifest(mpath),
        roots=roots,
        batch_id="b16-pre",
        strict_put_if_absent=True,
        ledger_out=tmp_path / "b16-pre.jsonl",
        stop_on_error=False,
        max_errors=10,
        max_conflicts=0,
    )
    assert res["stopped_reason"] == "conflict_threshold_reached"
    assert res["processed"] == 1
    assert res["docs_written"] == 0


def test_b16_uncertain_write_reports_mutation_without_confirmed_docs(tmp_path):
    manifest_path, roots, _entries = _build_codex_manifest(tmp_path, ("b16u1",))
    manifest = bc.load_target_manifest(manifest_path)
    inner = InMemoryCouchDBSourceStore(db_name="transcript_source", instance_start_time="inst-b16u")

    class _FailBeforeCommit:
        def __init__(self, wrapped):
            self._wrapped = wrapped

        def __getattr__(self, name):
            return getattr(self._wrapped, name)

        def put_if_absent(self, _doc):
            raise CouchDBError("timeout before commit", status_code=504)

    res = bc.run_manifest_migration(
        store=_FailBeforeCommit(inner),
        manifest=manifest,
        roots=roots,
        batch_id="b16-u",
        strict_put_if_absent=True,
        ledger_out=tmp_path / "b16-u.jsonl",
    )
    assert res["stopped_reason"] == "write_outcome_uncertain"
    assert res["uncertain_writes"] == 1
    assert res["docs_written"] == 0
    assert res["mutation_performed"] is True


def test_b16_gemini_fixture_contexts_are_unique(tmp_path):
    gem_file = tmp_path / "gem" / "chats" / "s.json"
    _write_gemini_json(gem_file, "b16-gem")
    rt = tmp_path / "rt"
    with cli.temporary_gemini_fixture(gem_file, rt) as p1:
        with cli.temporary_gemini_fixture(gem_file, rt) as p2:
            assert p1 != p2
            assert p1.exists() and p2.exists()
            assert stat.S_IMODE(p1.stat().st_mode) == 0o600
            assert stat.S_IMODE(p2.stat().st_mode) == 0o600
        assert not p2.exists()
        assert p1.exists()
    assert list(rt.iterdir()) == []


def test_b16_legacy_rejects_session_scope(tmp_path, capsys):
    sid = dm.build_session_id_hash("codex", "b16-legacy")
    rc = cli.main(
        [
            "--dry-run",
            "--provider",
            "codex",
            "--source-root",
            f"codex={tmp_path}",
            "--session-id-hash",
            sid,
        ]
    )
    out = json.loads(capsys.readouterr().out)
    assert rc == 2
    assert out["error_class"] == "session_id_hash_requires_target_manifest"


def test_b16_explicit_empty_session_list_rejected(tmp_path):
    empty = tmp_path / "empty.json"
    empty.write_text("[]\n", encoding="utf-8")
    with pytest.raises(ValueError, match="session_list_empty"):
        bc.load_session_id_hashes(empty, None)


def test_b16_validate_only_default_excludes_hermes(monkeypatch, capsys):
    monkeypatch.setattr(cli, "default_source_roots", lambda: {})
    rc = cli.main(["--validate-only"])
    out = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert out["status"] == "ok"


def test_b16_resolve_uncertain_dry_run_inspects_configured_store(tmp_path, monkeypatch, capsys):
    manifest_path, roots, _entries = _build_codex_manifest(tmp_path, ("b16r1",))
    manifest = bc.load_target_manifest(manifest_path)
    inner = InMemoryCouchDBSourceStore(db_name="transcript_source", instance_start_time="inst-b16r")

    class _CommitThenDrop:
        def __init__(self, wrapped):
            self._wrapped = wrapped

        def __getattr__(self, name):
            return getattr(self._wrapped, name)

        def put_if_absent(self, document):
            self._wrapped.put_if_absent(document)
            raise CouchDBError("dropped response after commit", status_code=504)

    ledger = tmp_path / "b16-r.jsonl"
    bc.run_manifest_migration(
        store=_CommitThenDrop(inner),
        manifest=manifest,
        roots=roots,
        batch_id="b16-r",
        strict_put_if_absent=True,
        ledger_out=ledger,
    )
    captured: dict[str, object] = {}

    def _fake_build_store(**kwargs):
        captured.update(kwargs)
        return inner

    monkeypatch.setattr(cli, "build_store_from_env", _fake_build_store)
    capsys.readouterr()
    rc = cli.main(["--resolve-uncertain", "--dry-run", "--ledger-out", str(ledger)])
    out = json.loads(capsys.readouterr().out)
    assert captured.get("ensure_db") is False
    assert rc == 1
    assert out["sessions_present_blocked"] == 1
    assert out["sessions_absent_observed"] == 0


def test_b16_reconcile_dry_run_inspects_configured_store(monkeypatch, capsys):
    store = InMemoryCouchDBSourceStore()
    sid, sess, chunk, cov = _make_session_docs("codex", "b16rec1")
    cov["conversation_chunk_count"] = 0
    for doc in (sess, chunk, cov):
        store.put(doc)
    captured: dict[str, object] = {}

    def _fake_build_store(**kwargs):
        captured.update(kwargs)
        return store

    monkeypatch.setattr(cli, "build_store_from_env", _fake_build_store)
    rc = cli.main(["--reconcile-coverage", "--dry-run", "--session-id-hash", sid])
    out = json.loads(capsys.readouterr().out)
    assert captured.get("ensure_db") is False
    assert rc == 0
    assert out["would_reconcile"] == 1
