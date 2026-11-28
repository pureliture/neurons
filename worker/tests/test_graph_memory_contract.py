"""Non-Graphiti contracts previously covered alongside the removed adapter.

Only assertions against live, backend-neutral implementations remain here.
"""
from __future__ import annotations

import pytest

from agent_knowledge.llm_brain_core.graph import FakeGraphMemoryAdapter
from agent_knowledge.llm_brain_core.models import OntologyEpisode
from agent_knowledge.model_connectors.structured_response import is_list_annotation


def _episode(entity_type: str, natural_id: str, payload: dict) -> OntologyEpisode:
    return OntologyEpisode.from_payload(
        event_id=f"evt_{natural_id.replace(':', '_')}",
        entity_type=entity_type,
        natural_id=natural_id,
        payload=payload,
        observed_at="2026-06-19T00:00:00+00:00",
        reference_time="2026-06-19T00:00:00+00:00",
    )


def test_is_list_annotation_recognizes_builtin_and_typing_list():
    assert is_list_annotation("list[str]") is True
    assert is_list_annotation("typing.List[dict]") is True
    assert is_list_annotation("int") is False
    assert is_list_annotation(None) is False


def test_fake_adapter_simulates_episode_id_merge_on_reupsert():
    adapter = FakeGraphMemoryAdapter(default_group_id="/project/neurons")
    episode = _episode("Task", "task:merge", {"brain_id": "/project/neurons", "task": "merge"})

    assert adapter.upsert_episode(episode) == "inserted"
    assert adapter.upsert_episode(episode) == "duplicate"

    result = adapter.search_context(brain_id="/project/neurons", query="merge", limit=10)
    assert [ep.natural_id for ep in result.episodes] == ["task:merge"]


def test_fake_adapter_scopes_reads_by_group_id_like_graphiti_group_ids():
    adapter = FakeGraphMemoryAdapter(default_group_id="/project/neurons")
    adapter.upsert_episode(_episode("Task", "task:neurons", {"brain_id": "/project/neurons", "task": "shared"}))
    adapter.upsert_episode(_episode("Task", "task:other", {"brain_id": "/project/other", "task": "shared"}))

    neurons = adapter.search_context(brain_id="/project/neurons", query="shared", limit=10)
    other = adapter.search_context(brain_id="/project/other", query="shared", limit=10)
    missing = adapter.search_context(brain_id="/project/absent", query="shared", limit=10)

    assert [ep.natural_id for ep in neurons.episodes] == ["task:neurons"]
    assert [ep.natural_id for ep in other.episodes] == ["task:other"]
    assert missing.episodes == ()


def test_fake_adapter_uses_default_group_id_when_episode_brain_id_missing():
    adapter = FakeGraphMemoryAdapter(default_group_id="/project/neurons")
    adapter.upsert_episode(_episode("Task", "task:fallback", {"task": "fallback only"}))

    in_default = adapter.search_context(brain_id="/project/neurons", query="fallback", limit=10)
    in_other = adapter.search_context(brain_id="/project/other", query="fallback", limit=10)

    assert [ep.natural_id for ep in in_default.episodes] == ["task:fallback"]
    assert in_other.episodes == ()


def test_urllib_post_endpoint_allowlist_blocks_ssrf():
    from agent_knowledge.llm_brain_core import bulk_semantic as bs

    bs._validate_endpoint_url("http://127.0.0.1:8930/v1/chat/completions")
    bs._validate_endpoint_url("https://vertex-wrapper/v1/embeddings")

    for blocked in (
        "file:///etc/passwd",
        "gopher://internal/x",
        "http://169.254.169.254/latest/meta-data/",
        "http://metadata.google.internal/computeMetadata/v1/",
        "http:///no-host/path",
    ):
        with pytest.raises(ValueError):
            bs._validate_endpoint_url(blocked)

    allow = bs._endpoint_allowed_hosts({"LLM_BRAIN_ENDPOINT_ALLOWED_HOSTS": "api.internal"})
    bs._validate_endpoint_url("https://api.internal/v1/chat/completions", allowed_hosts=allow)
    with pytest.raises(ValueError):
        bs._validate_endpoint_url("https://evil.example.com/v1", allowed_hosts=allow)

    with pytest.raises(ValueError):
        bs._urllib_post(
            "file:///etc/passwd",
            headers={"Authorization": "Bearer secret"},
            body="{}",
            timeout=1,
        )
