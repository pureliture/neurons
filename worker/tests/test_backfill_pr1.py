"""Synthetic unit and contract tests for PR1 backfill tooling and safety gates."""

from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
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
from agent_knowledge.couchdb_source.source_store import (
    CouchDBSourceStore,
    InMemoryCouchDBSourceStore,
    SourceStoreConflict,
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


def _build_codex_manifest(tmp_path: Path, tags: tuple[str, ...]) -> tuple[Path, dict[str, Path], list[dict]]:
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
    concurrent_ack: bool = True,
) -> Path:
    expires = (datetime.now(timezone.utc) + timedelta(seconds=expires_delta_sec)).isoformat()
    payload = {
        "schema_version": TRANSCRIPT_MIGRATION_APPROVAL_SCHEMA_VERSION,
        "operation": operation,
        "operator_approval": {"approved": True, "operator": "atlas-test"},
        "redaction_required": True,
        "timeout_seconds": 60,
        "expires_at_utc": expires,
        "code_change_approval_ref": code_ref,
        "command": {"argv": argv},
        "target": {
            "couchdb_url_fingerprint": dm.sha256_hash(url.rstrip("/")),
            "couchdb_db": db_name,
            "couchdb_instance_start_time": instance_start_time,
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
            "max_errors": 0,
            "max_conflicts": 0,
            "max_leak_blocked": max_leak_blocked,
            "max_http_5xx": 1,
            "max_p95_latency_ms": 5000.0,
        },
        "concurrent_writer_control": {
            "acknowledged": concurrent_ack,
            "watch_policy": "paused",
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
        couchdb_instance_start_time="in-memory-0",
        target_manifest_sha256=manifest_sha,
        batch_id="b001",
        requested_sessions=2,
        requested_max_docs=20,
        requested_writes_per_sec=10.0,
    )
    assert validated["schema_version"] == TRANSCRIPT_MIGRATION_APPROVAL_SCHEMA_VERSION

    # Wrong instance_start_time rejected
    with pytest.raises(ApprovalError, match="instance_start_time"):
        validate_transcript_migration_approval(
            approval_path,
            operation=cli.MIGRATION_CLI_OPERATION,
            command_argv=argv,
            couchdb_url_fingerprint=dm.sha256_hash("http://127.0.0.1:15984"),
            couchdb_db="transcript_source",
            couchdb_instance_start_time="different-instance",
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
            couchdb_instance_start_time="in-memory-0",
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
                couchdb_instance_start_time="in-memory-0",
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
            couchdb_instance_start_time="in-memory-0",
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
        "from agent_knowledge.couchdb_source.document_model import sha256_hash; "
        f"p = Path({str(gem_file)!r}); "
        f"rt = Path({str(runtime_dir)!r}); "
        "loc = build_source_locator('gemini', p); "
        "out = convert_gemini_json_to_fixture(p, rt); "
        "print(json.dumps({'name': out.name, 'loc': sha256_hash(loc.canonical_source_path)}))"
    )
    env1 = {**os.environ, "PYTHONHASHSEED": "101"}
    env2 = {**os.environ, "PYTHONHASHSEED": "909"}
    res1 = json.loads(
        subprocess.check_output([sys.executable, "-c", script], env=env1, text=True)
    )
    res2 = json.loads(
        subprocess.check_output([sys.executable, "-c", script], env=env2, text=True)
    )
    assert res1 == res2
    assert "synth-secret-session-tag-01" not in res1["name"]
    assert res1["name"].startswith("gemini-") and res1["name"].endswith(".json")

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

    r1 = cli.main(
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
    mode = stat.S_IMODE(ledger_path.stat().st_mode)
    assert mode == 0o600
    rows = bc.load_ledger_entries(ledger_path)
    assert len(rows) == 3

    # --session-list CLI filtering
    slist_path = tmp_path / "session-list.txt"
    slist_ledger = tmp_path / "slist-ledger.jsonl"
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
            "--ledger-out",
            str(slist_ledger),
        ]
    )
    assert r_slist == 0
    slist_rows = bc.load_ledger_entries(slist_ledger)
    assert len(slist_rows) == 1 and slist_rows[0]["session_id_hash"] == entries[0]["session_id_hash"]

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
    assert len(dry_rows) == 3 and all(r["status"] == "dry_run_validated" for r in dry_rows)
    selected_after_dry, meta_after_dry = bc.select_manifest_entries(
        manifest, resume_ledger_path=dry_ledger
    )
    assert len(selected_after_dry) == 3 and meta_after_dry["skipped_already_imported"] == 0

    # Offset + batch_size selection, resume skips imported_verified
    store = InMemoryCouchDBSourceStore()
    mig_ledger = tmp_path / "mig-ledger.jsonl"
    first_batch = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="batch-1",
        offset=0,
        batch_size=2,
        strict_put_if_absent=True,
        ledger_out=mig_ledger,
    )
    assert first_batch["status"] == "ok"
    assert first_batch["imported"] == 2

    second_batch = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="batch-2",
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
        session_allowlist=[entries[2]["session_id_hash"]],
        strict_put_if_absent=True,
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
    # 3 chunks/session? Each codex fixture has 1 chunk; max_chunks_per_batch=2 stops before 3rd session
    res = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="budget-test",
        max_chunks_per_batch=2,
        inter_session_delay_ms=25,
        max_writes_per_sec=10.0,
        strict_put_if_absent=True,
        sleep_fn=fake_sleep,
        monotonic_fn=fake_monotonic,
    )
    assert res["imported"] == 2
    assert res["stopped_reason"] == "max_chunks_per_batch_reached"
    assert len(sleeps) >= 1 and min(sleeps) >= 0.025

    # Abort on conflict threshold when target already exists in strict mode
    conflict_res = bc.run_manifest_migration(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id="conflict-test",
        strict_put_if_absent=True,
        stop_on_error=False,
        max_conflicts=1,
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

    # Case A: clean CAS rollback succeeds (and dry-run makes 0 deletes)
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
    assert dry_rb["mutation_performed"] is False
    assert dry_rb["would_delete_docs"] == 6
    assert dry_rb["docs_deleted"] == 0

    live_rb = bc.run_rollback_ledger(store=store_ok, ledger_path=ledger_ok, dry_run=False)
    assert live_rb["status"] == "ok"
    assert live_rb["sessions_rolled_back"] == 2
    assert live_rb["docs_deleted"] == 6
    assert store_ok.get(dm.session_doc_id(entries[0]["session_id_hash"])) is None

    # Case B: moved _rev blocks rollback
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
    # Bump _rev on sid1 coverage doc
    cov1 = store_blocked.get(dm.coverage_manifest_doc_id(sid1))
    cov1["updated_by_other_writer"] = True
    store_blocked.put(cov1)

    # Add downstream projection_state doc on sid2
    store_blocked.put_if_absent(
        {
            "_id": dm.projection_state_doc_id(sid2),
            "doc_type": dm.SourceDocType.PROJECTION_STATE,
            "session_id_hash": sid2,
        }
    )

    rb_blk = bc.run_rollback_ledger(store=store_blocked, ledger_path=ledger_blocked, dry_run=False)
    assert rb_blk["status"] == "error"
    assert rb_blk["sessions_blocked"] == 2
    assert rb_blk["docs_deleted"] == 0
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
    # Fail closed BEFORE any writes on mismatched instance_start_time
    assert cli.main(bad_argv) == 1
    assert not ledger_path.exists()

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
        "--approval",
        str(approval_ok),
    ]
    _write_v2_approval(
        approval_ok,
        argv=ok_argv,
        instance_start_time="start-match-77",
        manifest_sha256=manifest.manifest_sha256,
        batch_id="live-b1",
    )
    assert cli.main(ok_argv) == 0
    rows = bc.load_ledger_entries(ledger_path)
    assert len(rows) == 1 and rows[0]["status"] == "imported_verified"

    # Rollback CLI also requires v2 approval bound to instance_start_time
    rb_approval = tmp_path / "rb-approval.json"
    rb_argv = [
        "--rollback-ledger",
        str(ledger_path),
        "--batch-id",
        "live-rb-1",
        "--approval",
        str(rb_approval),
    ]
    _write_v2_approval(
        rb_approval,
        operation=cli.MIGRATION_ROLLBACK_OPERATION,
        argv=rb_argv,
        instance_start_time="start-match-77",
        manifest_sha256=bc.compute_file_sha256(ledger_path),
        batch_id="live-rb-1",
    )
    assert cli.main(rb_argv) == 0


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
        "--approval",
        str(approval_path),
    ]
    _write_v2_approval(
        approval_path,
        argv=argv,
        instance_start_time="start-rate-1",
        manifest_sha256=manifest.manifest_sha256,
        batch_id="rate-b1",
        max_writes_per_sec=4.5,
        max_docs=25,
    )
    assert cli.main(argv) == 0
    assert captured == {"max_writes_per_sec": 4.5, "max_docs": 25}
