"""Tool-evidence repair dry-run contract; no live CouchDB or source text."""

from __future__ import annotations

import hashlib

from agent_knowledge.couchdb_source.migration_cli import (
    _peek_codex_session_id_hash,
    run_tool_evidence,
)
from agent_knowledge.couchdb_source.source_store import InMemoryCouchDBSourceStore

_TARGET = "sha256:" + hashlib.sha256(b"target-session").hexdigest()


def test_tool_evidence_repair_reports_missing_requested_session(tmp_path) -> None:
    report = run_tool_evidence(
        store=InMemoryCouchDBSourceStore(),
        roots={"codex": tmp_path},
        providers=["codex"],
        session_id_hashes=[_TARGET],
    )

    assert report["requested_sessions"] == 1
    assert report["missing_sessions"] == [_TARGET]
    assert report["errors"] == 0
    assert report["bundles"] == 0


def test_codex_session_peek_handles_large_session_meta_line(tmp_path) -> None:
    import json

    source = tmp_path / "large-meta.jsonl"
    source.write_text(
        json.dumps(
            {
                "type": "session_meta",
                "payload": {"id": "large-meta", "cwd": "/tmp/" + "x" * 20000},
            }
        )
        + "\n",
        encoding="utf-8",
    )

    expected = "sha256:" + hashlib.sha256(b"codex:large-meta").hexdigest()
    assert _peek_codex_session_id_hash(source) == expected


def test_tool_evidence_repair_without_filter_has_no_missing_list(tmp_path) -> None:
    report = run_tool_evidence(
        store=InMemoryCouchDBSourceStore(),
        roots={"codex": tmp_path},
        providers=["codex"],
    )

    assert report["requested_sessions"] == 0
    assert report["missing_sessions"] == []
