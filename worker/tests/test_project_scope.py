import posixpath

from agent_knowledge.project_scope import classify_project_scope, infer_project_scope_kind, canonicalize_project_scope_kind
from agent_knowledge.session_memory.candidate_intake_cli import select_discovery_projects
from agent_knowledge.session_memory.transcript_model import TranscriptSession, TranscriptChunk
from agent_knowledge.couchdb_source.document_model import build_transcript_session_document, build_conversation_chunk_document
from agent_knowledge.couchdb_source.source_store import merge_transcript_session_documents


def test_classify_project_scope_matrix():
    home = "/Users/example"
    cases = {
        f"{home}/Projects/neurons": ("repo", "neurons"),
        "/Volumes/AI-SSD/relocated/projects-full/neurons": ("repo", "neurons"),
        "/Volumes/AI-SSD/relocated/projects-full/neurons/worker": ("repo", "neurons"),
        f"{home}/Projects/neurons/.worktrees/fix": ("repo", "neurons"),
        f"{home}/Projects": ("multi_repo", "cross-project"),
        "/Volumes/AI-SSD/relocated/projects-full": ("multi_repo", "cross-project"),
        f"{home}/.hermes/profiles/atlas/workspace": ("agent_ops", "ops-atlas"),
        f"{home}/.hermes/profiles/Atlas/workspace": ("agent_ops", "ops-atlas"),
        f"{home}/.hermes": ("agent_ops", "ops-hermes"),
        posixpath.join(home, ".openclaw", "work"): ("agent_ops", "ops-openclaw"),
        home: ("unscoped", "unscoped"),
        "/tmp/x": ("unscoped", "unscoped"),
        "/private/tmp/x": ("unscoped", "unscoped"),
        "/var/scratch/x": ("unscoped", "unscoped"),
        "antigravity": ("unscoped", "unscoped"),
        "": ("unscoped", "unscoped"),
    }
    for raw, expected in cases.items():
        assert classify_project_scope(raw, home_dir=home) == expected


def test_infer_project_scope_kind():
    assert infer_project_scope_kind("cross-project") == "multi_repo"
    assert infer_project_scope_kind("ops-atlas") == "agent_ops"
    assert infer_project_scope_kind("unscoped") == "unscoped"
    assert infer_project_scope_kind("unresolved-x") == "unscoped"
    assert infer_project_scope_kind("neurons") == "repo"


def test_scope_kind_additive_document_preservation_and_invalid_drop():
    session = TranscriptSession(session_id_hash="sha256:" + "1" * 64, provider="codex", project="neurons", started_at="2026-01-01T00:00:00+00:00", project_scope_kind="repo")
    doc = build_transcript_session_document(session=session)
    assert doc["project_scope_kind"] == "repo"
    legacy = dict(doc); legacy.pop("project_scope_kind")
    merged = merge_transcript_session_documents(existing=legacy, incoming=doc)
    assert merged["project_scope_kind"] == "repo"

    chunk = TranscriptChunk(chunk_id="chunk_x", session_id_hash=session.session_id_hash, provider="codex", project="neurons", turn_start_index=0, turn_end_index=0, redacted_text="safe", content_hash="sha256:" + "2" * 64, project_scope_kind="repo")
    assert build_conversation_chunk_document(chunk=chunk)["project_scope_kind"] == "repo"
    invalid = TranscriptSession(session_id_hash="sha256:" + "1" * 64, provider="codex", project="neurons", started_at="2026-01-01T00:00:00+00:00", project_scope_kind="bogus")
    assert invalid.project_scope_kind == ""
    assert canonicalize_project_scope_kind("bogus") == ""


def test_memory_intake_scope_priority_and_non_exclusion():
    result = select_discovery_projects(["ops-atlas", "cross-project", "neurons", "zeta"])
    assert result["projects"] == ["neurons", "zeta", "cross-project", "ops-atlas"]
    assert "cross-project" in result["projects"]
    assert "ops-atlas" in result["projects"]
