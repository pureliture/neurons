"""Fake-only contracts for private relational evidence preservation and audit."""

from __future__ import annotations

import csv
import importlib.util
import json
import math
import os
import random
import stat
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator, Sequence
from uuid import uuid4

import pytest

from agent_knowledge.evaluation import cli, evidence as evidence_module
from agent_knowledge.evaluation.core import (
    EvaluationError,
    QueryInput,
    _run_one_config,
    assert_aggregate_only,
    run_evaluation,
)
from agent_knowledge.evaluation.evidence import (
    EVIDENCE_FILENAME,
    EVIDENCE_SCHEMA,
    assert_evidence_record_safe,
    extract_returned_paths,
    summarize_dropped_candidates,
    write_relational_evidence,
)
from agent_knowledge.evaluation.pg_graph_adapter import (
    PG_GRAPH_MIN_SCORE_ENV,
    PgGraphSearchAdapter,
    build_pg_graph_search_adapter_from_env,
)
from agent_knowledge.evaluation.relational import (
    RELATIONAL_SCHEMA,
    load_relational_queries,
)

_AUDIT_PATH = Path(__file__).resolve().parents[2] / "scripts" / "audit_relational_evidence.py"


def _load_audit_module() -> Any:
    spec = importlib.util.spec_from_file_location("_audit_relational_evidence", _AUDIT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


audit = _load_audit_module()

PG = "pg_only"
GRAPH = "pg_plus_pg_graph"
QUESTION = "비공개 질문: 두 구성의 관계는?"
DESCRIPTION = "비공개 경로 설명"
ANSWER = "비공개 답변 근거"
BODY = "do-not-serialize-hit-body"
_V = "sha256:" + "e" * 64
_BRAIN_ID = "/project/proj"

# -- fixtures ----------------------------------------------------------------


def _node_id(index: int) -> str:
    return f"sha256:{index:064x}"


def _memory_id(index: int) -> str:
    return f"pggraph:{_node_id(index)}"


def _case(question: str = QUESTION, *, answers: Any = None) -> dict[str, Any]:
    return {
        "query": question,
        "project": "synthetic",
        "path": {
            "node_ids": [_node_id(index) for index in (1, 2, 3)],
            "relations": ["HAS_SUPPORT", "SUPPORTS"],
            "description": DESCRIPTION,
        },
        "answers": {GRAPH: ANSWER} if answers is None else answers,
    }


def _envelope(*cases: dict[str, Any]) -> dict[str, Any]:
    return {"schema": RELATIONAL_SCHEMA, "queries": list(cases)}


def _hit(
    index: int,
    label: str,
    *edges: tuple[str, int],
    score: float = 1.0,
) -> dict[str, Any]:
    return {
        "source": "pg_graph",
        "memory_id": _memory_id(index),
        "summary": BODY,
        "score": score,
        "_graph_label": label,
        "_graph_edges": tuple(
            (relation, _memory_id(target)) for relation, target in edges
        ),
    }


def _whole_path() -> list[dict[str, Any]]:
    return [
        _hit(1, "PiEvent", ("HAS_SUPPORT", 2)),
        _hit(2, "PiSupport", ("SUPPORTS", 3)),
        _hit(3, "PiFact"),
        _hit(4, "PiFact"),
    ]


def _cases(*items: dict[str, Any]) -> list[Any]:
    return load_relational_queries(_envelope(*items))


def _read_evidence(directory: Path) -> list[dict[str, Any]]:
    raw = (directory / EVIDENCE_FILENAME).read_text(encoding="utf-8")
    return [json.loads(line) for line in raw.splitlines() if line.strip()]


def _path(
    labels: Sequence[str], edges: Sequence[tuple[str, str]]
) -> dict[str, Any]:
    return {
        "hop_count": len(edges),
        "nodes": [
            {"slot": f"n{index}", "label": label}
            for index, label in enumerate(labels)
        ],
        "edges": [
            {
                "from_slot": f"n{index}",
                "to_slot": f"n{index + 1}",
                "relation": relation,
                "direction": direction,
            }
            for index, (relation, direction) in enumerate(edges)
        ],
    }


def _empty_stats() -> dict[str, Any]:
    return {"count": 0, "min": None, "mean": None, "p50": None, "max": None}


def _audit_record(
    *,
    config: str = GRAPH,
    query_index: int = 0,
    expected: Sequence[str] = ("HAS_SUPPORT", "SUPPORTS"),
    paths: Sequence[dict[str, Any]] = (),
    path_exists: bool = False,
    dropped: dict[str, Any] | None = None,
) -> dict[str, Any]:
    relations = list(expected)
    dropped_record: dict[str, Any] = {
        "threshold": None,
        "count": 0,
        "by_reason": {"score_threshold": 0, "top_k_cutoff": 0},
        "score": _empty_stats(),
        "expected_node_count": 0,
        "expected_fact_count": 0,
        "contains_expected_evidence": False,
        "would_complete_expected_nodes": False,
        "would_complete_expected_path": False,
        "expected_node_score": _empty_stats(),
    }
    if dropped:
        dropped_record.update(dropped)
    return {
        "schema": EVIDENCE_SCHEMA,
        "config": config,
        "query_index": query_index,
        "query_succeeded": True,
        "limit_k": 5,
        "expected_path_type": {
            "hop_count": len(relations),
            "relations": relations,
            "directions": ["out"] * len(relations),
            "signature": " -> ".join(f"{relation}:out" for relation in relations),
        },
        "returned_node_labels": [],
        "returned_paths": list(paths),
        "dropped_candidates": dropped_record,
        "metrics": {
            "path_exists": path_exists,
            "connected_fact_count": 0,
            "retrieved_fact_count": 0,
            "connected_fact_precision": None,
            "judge": {"status": "disabled", "path_used": None, "score": None},
        },
    }


# -- 1. preserved schema: paths, expected type, dropped evidence, metrics ----


def test_evidence_record_schema_paths_dropped_and_judge(tmp_path: Path) -> None:
    cases = _cases(_case())
    rows = [
        _hit(1, "PiEvent", ("HAS_SUPPORT", 2)),
        _hit(2, "PiSupport", ("SUPPORTS", 3)),
        _hit(3, "PiFact"),
        _hit(4, "PiFact"),
    ]
    prompts: list[Any] = []

    def judge(messages: Any) -> str:
        prompts.append(messages)
        return '{"used": true}'

    run_evaluation(
        [case.input for case in cases],
        {GRAPH: lambda *_: rows},
        treatment=GRAPH,
        limit_k=3,
        relational_queries=cases,
        path_judge=judge,
        preserve_evidence_dir=str(tmp_path / "private"),
    )

    records = _read_evidence(tmp_path / "private")
    assert len(records) == 1
    record = records[0]
    assert record["schema"] == EVIDENCE_SCHEMA
    assert (record["config"], record["query_index"]) == (GRAPH, 0)
    assert record["query_succeeded"] is True
    assert record["limit_k"] == 3
    assert record["expected_path_type"] == {
        "hop_count": 2,
        "relations": ["HAS_SUPPORT", "SUPPORTS"],
        "directions": ["out", "out"],
        "signature": "HAS_SUPPORT:out -> SUPPORTS:out",
    }
    assert record["returned_node_labels"] == ["PiEvent", "PiSupport", "PiFact"]
    full = [path for path in record["returned_paths"] if path["hop_count"] == 2]
    assert full
    assert full[0]["nodes"] == [
        {"slot": "n0", "label": "PiEvent"},
        {"slot": "n1", "label": "PiSupport"},
        {"slot": "n2", "label": "PiFact"},
    ]
    assert full[0]["edges"] == [
        {"from_slot": "n0", "to_slot": "n1", "relation": "HAS_SUPPORT", "direction": "out"},
        {"from_slot": "n1", "to_slot": "n2", "relation": "SUPPORTS", "direction": "out"},
    ]
    dropped = record["dropped_candidates"]
    assert dropped["threshold"] is None
    assert dropped["count"] == 1
    assert dropped["by_reason"] == {"score_threshold": 0, "top_k_cutoff": 1}
    assert dropped["score"]["count"] == 1
    assert dropped["expected_node_count"] == 0
    assert dropped["expected_fact_count"] == 0
    assert dropped["contains_expected_evidence"] is False
    assert dropped["would_complete_expected_nodes"] is False
    assert record["metrics"] == {
        "path_exists": True,
        "connected_fact_count": 1,
        "retrieved_fact_count": 1,
        "connected_fact_precision": 1.0,
        "judge": {"status": "judged", "path_used": True, "score": 1.0},
    }
    serialized = json.dumps(records, ensure_ascii=False)
    for private in (QUESTION, DESCRIPTION, ANSWER, BODY, _node_id(1), "pggraph:"):
        assert private not in serialized
    assert "HAS_SUPPORT" in serialized  # relation types stay for blind audit
    assert len(prompts) == 1


def test_judge_status_enum_records_missing_skipped_and_error(tmp_path: Path) -> None:
    cases = _cases(
        _case("missing", answers={}),
        _case("no-path"),
        _case("error"),
    )
    rows = {
        "missing": [_hit(1, "PiEvent", ("HAS_SUPPORT", 2)), _hit(2, "PiSupport", ("SUPPORTS", 3)), _hit(3, "PiFact")],
        "no-path": [_hit(1, "PiEvent")],
        "error": [_hit(1, "PiEvent", ("HAS_SUPPORT", 2)), _hit(2, "PiSupport", ("SUPPORTS", 3)), _hit(3, "PiFact")],
    }

    def judge(messages: Any) -> str:
        question = json.loads(messages[1]["content"])["question"]
        if question == "error":
            raise RuntimeError("synthetic judge failure")
        return '{"used": false}'

    run_evaluation(
        [case.input for case in cases],
        {GRAPH: lambda query, _brain, _limit: rows[query]},
        treatment=GRAPH,
        limit_k=5,
        relational_queries=cases,
        path_judge=judge,
        preserve_evidence_dir=str(tmp_path / "private"),
    )
    by_index = {
        record["query_index"]: record["metrics"]["judge"]
        for record in _read_evidence(tmp_path / "private")
    }
    assert by_index[0] == {"status": "missing_answer", "path_used": None, "score": None}
    assert by_index[1] == {"status": "skipped_no_path", "path_used": None, "score": None}
    assert by_index[2] == {"status": "error", "path_used": None, "score": None}


def test_min_score_tracks_threshold_drops_and_expected_overlap(tmp_path: Path) -> None:
    cases = _cases(_case())
    rows = [
        _hit(1, "PiEvent", ("HAS_SUPPORT", 2), score=1.0),
        _hit(2, "PiSupport", ("SUPPORTS", 3), score=0.2),
        _hit(3, "PiFact", score=1.0),
    ]
    report = run_evaluation(
        [case.input for case in cases],
        {GRAPH: lambda *_: rows},
        treatment=GRAPH,
        limit_k=5,
        relational_queries=cases,
        preserve_evidence_dir=str(tmp_path / "private"),
        min_score=0.5,
    )
    assert report["relational"]["configs"][GRAPH]["path_exists"] == 0
    dropped = _read_evidence(tmp_path / "private")[0]["dropped_candidates"]
    assert dropped["threshold"] == 0.5
    assert dropped["count"] == 1
    assert dropped["by_reason"] == {"score_threshold": 1, "top_k_cutoff": 0}
    assert dropped["score"]["max"] == 0.2
    assert dropped["expected_node_count"] == 1
    assert dropped["contains_expected_evidence"] is True
    assert dropped["would_complete_expected_nodes"] is True
    assert dropped["would_complete_expected_path"] is True
    assert dropped["expected_node_score"]["count"] == 1


def test_would_complete_expected_path_is_none_without_adapter_edge_info(
    tmp_path: Path,
) -> None:
    cases = _cases(_case())
    rows = [
        _hit(1, "PiEvent", ("HAS_SUPPORT", 2)),
        _hit(3, "PiFact"),
    ]
    run_evaluation(
        [case.input for case in cases],
        {GRAPH: lambda *_: rows},
        treatment=GRAPH,
        limit_k=5,
        relational_queries=cases,
        preserve_evidence_dir=str(tmp_path / "private"),
        dropped_candidates_by_config={
            GRAPH: {
                0: [
                    {
                        "memory_id": _memory_id(2),
                        "score": 0.1,
                        "_graph_label": "PiSupport",
                        "reason": "score_threshold",
                    }
                ]
            }
        },
    )
    dropped = _read_evidence(tmp_path / "private")[0]["dropped_candidates"]
    assert dropped["would_complete_expected_nodes"] is True
    assert dropped["would_complete_expected_path"] is None


def test_mixed_direction_path_is_preserved_for_direction_mismatch() -> None:
    hits = [
        _hit(1, "PiEvent", ("HAS_SUPPORT", 2)),
        _hit(2, "PiSupport"),
        _hit(3, "PiFact", ("SUPPORTS", 2)),
    ]
    paths, labels = extract_returned_paths(hits, expected_hop_count=2)
    assert labels == ["PiEvent", "PiSupport", "PiFact"]
    mixed = [
        path
        for path in paths
        if any(edge["direction"] == "in" for edge in path["edges"])
        and path["hop_count"] == 2
    ]
    assert mixed
    assert any(
        [
            edge["direction"] for edge in path["edges"]
        ]
        == ["out", "in"]
        for path in mixed
    )


# -- 2. adapter dropped candidates: keyword and embedding --------------------


class KeywordStore:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.neighbor_calls: list[str] = []
        self.neighbor_nodes: list[dict[str, Any]] = []

    @contextmanager
    def transaction(self) -> Iterator[object]:
        yield object()

    def count_nodes_by_version_key(self, *, project: str, conn: object) -> dict[str, int]:
        assert project == "proj"
        return {_V: len(self.rows)}

    def search_nodes(
        self,
        terms: Sequence[str],
        *,
        project: str,
        version_key: str,
        limit: int,
        conn: object,
    ) -> list[dict[str, Any]]:
        return self.rows

    def neighbors(
        self,
        node_id: str,
        *,
        project: str,
        version_key: str,
        direction: str,
        conn: object,
    ) -> dict[str, list[dict[str, Any]]]:
        self.neighbor_calls.append(node_id)
        return {"nodes": list(self.neighbor_nodes), "edges": []}

    def edges_between_nodes(
        self,
        node_ids: Sequence[str],
        *,
        project: str,
        version_key: str,
        conn: object,
    ) -> list[dict[str, str]]:
        return []


def _fact(node_id: str, fact_text: str) -> dict[str, Any]:
    return {
        "node_id": node_id,
        "label": "PiFact",
        "project": "proj",
        "version_key": _V,
        "props": {"fact_text": fact_text},
    }


def test_keyword_adapter_tracks_threshold_and_top_k_drops() -> None:
    rows = [
        _fact("node-a", "alpha beta"),
        _fact("node-b", "alpha"),
        _fact("node-c", "gamma"),
        _fact("node-d", "beta"),
        _fact("node-e", "alpha beta"),
    ]
    adapter = PgGraphSearchAdapter(KeywordStore(rows), version_key=_V)  # type: ignore[arg-type]
    baseline = adapter.search("alpha beta", _BRAIN_ID, 1, include_relations=True)
    baseline_dropped = adapter.consume_last_dropped_candidates()
    assert [entry["reason"] for entry in baseline_dropped].count("top_k_cutoff") == 3
    assert [entry["reason"] for entry in baseline_dropped].count("score_threshold") == 1

    adapter = PgGraphSearchAdapter(  # type: ignore[arg-type]
        KeywordStore(rows), version_key=_V, min_score=0.6
    )
    hits = adapter.search("alpha beta", _BRAIN_ID, 1, include_relations=True)
    dropped = adapter.consume_last_dropped_candidates()
    assert [hit["memory_id"] for hit in hits] == ["pggraph:node-a"]
    reasons = {entry["memory_id"]: entry["reason"] for entry in dropped}
    assert reasons == {
        "pggraph:node-b": "score_threshold",
        "pggraph:node-c": "score_threshold",
        "pggraph:node-d": "score_threshold",
        "pggraph:node-e": "top_k_cutoff",
    }
    assert adapter.consume_last_dropped_candidates() == []
    diagnostics = json.dumps(adapter.diagnostics(), sort_keys=True)
    assert "node-a" not in diagnostics and "dropped" not in diagnostics
    assert baseline  # default threshold keeps the same surviving hit


def test_zero_min_score_keeps_keyword_results_identical() -> None:
    rows = [_fact("node-a", "alpha beta"), _fact("node-b", "alpha"), _fact("node-c", "gamma")]
    default = PgGraphSearchAdapter(KeywordStore(rows), version_key=_V).search(  # type: ignore[arg-type]
        "alpha beta", _BRAIN_ID, 5
    )
    zero = PgGraphSearchAdapter(KeywordStore(rows), version_key=_V, min_score=0.0).search(  # type: ignore[arg-type]
        "alpha beta", _BRAIN_ID, 5
    )
    assert default == zero


class EmbeddingStore:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.rank_calls = 0

    @contextmanager
    def transaction(self) -> Iterator[object]:
        yield object()

    def count_nodes_by_version_key(self, *, project: str, conn: object) -> dict[str, int]:
        return {_V: len(self.rows)}

    def embedding_nodes(
        self,
        *,
        project: str,
        version_key: str,
        labels: Sequence[str],
        limit: int,
        conn: object,
    ) -> list[dict[str, Any]]:
        return self.rows[:limit]

    def rank_embeddings(
        self,
        query_vector: Sequence[float],
        vectors: Sequence[Sequence[float]],
        *,
        limit: int,
        conn: object,
    ) -> list[dict[str, Any]]:
        self.rank_calls += 1
        ranked = []
        for ordinal, vector in enumerate(vectors, start=1):
            score = sum(left * right for left, right in zip(query_vector, vector))
            if score > 0:
                ranked.append({"ordinal": ordinal, "score": score})
        ranked.sort(key=lambda row: (-row["score"], row["ordinal"]))
        return ranked[:limit]

    def neighbors(self, *args: object, **kwargs: object) -> dict[str, list[dict[str, Any]]]:
        return {"nodes": [], "edges": []}

    def edges_between_nodes(self, *args: object, **kwargs: object) -> list[dict[str, str]]:
        return []


def _entity(node_id: str, name: str) -> dict[str, Any]:
    return {
        "node_id": node_id,
        "label": "PiEntity",
        "project": "proj",
        "version_key": _V,
        "props": {"name": name, "summary": ""},
    }


def _vectors(text: str) -> Sequence[float]:
    return {
        "query": (1.0, 0.0),
        "alpha": (1.0, 0.0),
        "beta": (0.0, 1.0),
        "gamma": (0.6, 0.8),
    }[text]


def test_embedding_adapter_tracks_threshold_and_top_k_without_extra_sql() -> None:
    store = EmbeddingStore(
        [_entity("node-a", "alpha"), _entity("node-b", "beta"), _entity("node-c", "gamma")]
    )
    adapter = PgGraphSearchAdapter(store, version_key=_V, embed=_vectors)  # type: ignore[arg-type]
    hits = adapter.search("query", _BRAIN_ID, 1, include_relations=True)
    assert [hit["memory_id"] for hit in hits] == ["pggraph:node-a"]
    dropped = adapter.consume_last_dropped_candidates()
    assert {entry["memory_id"]: entry["reason"] for entry in dropped} == {
        "pggraph:node-b": "score_threshold",
        "pggraph:node-c": "top_k_cutoff",
    }
    calls = store.rank_calls
    adapter.consume_last_dropped_candidates()
    assert store.rank_calls == calls == 1

    store = EmbeddingStore(
        [_entity("node-a", "alpha"), _entity("node-b", "beta"), _entity("node-c", "gamma")]
    )
    adapter = PgGraphSearchAdapter(  # type: ignore[arg-type]
        store, version_key=_V, embed=_vectors, min_score=0.7
    )
    adapter.search("query", _BRAIN_ID, 1, include_relations=True)
    dropped = adapter.consume_last_dropped_candidates()
    assert {entry["memory_id"]: entry["reason"] for entry in dropped} == {
        "pggraph:node-b": "score_threshold",
        "pggraph:node-c": "score_threshold",
    }


@pytest.mark.parametrize("raw", ["-1", "nan", "inf", "not-a-number"])
def test_factory_rejects_invalid_min_score_without_echo(raw: str) -> None:
    with pytest.raises(EvaluationError) as error:
        build_pg_graph_search_adapter_from_env(
            object(),  # type: ignore[arg-type]
            version_key=_V,
            environ={PG_GRAPH_MIN_SCORE_ENV: raw},
        )
    assert str(error.value) == "pg graph min score must be a finite non-negative number"


def test_factory_reads_min_score_from_env() -> None:
    adapter = build_pg_graph_search_adapter_from_env(  # type: ignore[arg-type]
        object(), version_key=_V, environ={PG_GRAPH_MIN_SCORE_ENV: "0.5"}
    )
    assert adapter._min_score == 0.5


def test_run_one_config_moves_adapter_dropped_candidates_once() -> None:
    entries = [
        {
            "memory_id": "pggraph:node-x",
            "score": 0.1,
            "_graph_label": "PiFact",
            "reason": "score_threshold",
        }
    ]
    pending = [entries, []]

    def search(query: str, brain_id: str, limit_k: int) -> list[Any]:
        return []

    search._consume_dropped_candidates = lambda: pending.pop(0)  # type: ignore[attr-defined]
    dropped_out: dict[int, list[Any]] = {}
    _run_one_config(
        "pg_only",
        search,
        [QueryInput("first", _BRAIN_ID), QueryInput("second", _BRAIN_ID)],
        limit_k=1,
        judge=None,
        graded_judge=None,
        clock=lambda: 0.0,
        dropped_out=dropped_out,
    )
    assert dropped_out == {0: entries}
    assert pending == []


# -- 3. permissions, symlinks, create-only ------------------------------------


def _safe_record() -> dict[str, Any]:
    return _audit_record()


def test_evidence_directory_and_file_permissions_are_private(tmp_path: Path) -> None:
    directory = tmp_path / "private"
    directory.mkdir()
    os.chmod(directory, 0o755)
    opened: list[tuple[Any, int, int, Any]] = []
    fchmods: list[tuple[int, int]] = []
    real_open, real_fchmod = os.open, os.fchmod

    def spy_open(path: Any, flags: int, mode: int = 0o777, *, dir_fd: Any = None) -> int:
        opened.append((path, flags, mode, dir_fd))
        return real_open(path, flags, mode, dir_fd=dir_fd)

    def spy_fchmod(fd: int, mode: int) -> None:
        fchmods.append((fd, mode))
        real_fchmod(fd, mode)

    evidence_module.os.open = spy_open  # type: ignore[assignment]
    evidence_module.os.fchmod = spy_fchmod  # type: ignore[assignment]
    try:
        write_relational_evidence(str(directory), [_safe_record()])
    finally:
        evidence_module.os.open = real_open  # type: ignore[assignment]
        evidence_module.os.fchmod = real_fchmod  # type: ignore[assignment]

    assert stat.S_IMODE(directory.stat().st_mode) == 0o700
    target = directory / EVIDENCE_FILENAME
    assert stat.S_IMODE(target.stat().st_mode) == 0o600
    file_opens = [entry for entry in opened if entry[0] == EVIDENCE_FILENAME]
    assert len(file_opens) == 1
    _, flags, mode, dir_fd = file_opens[0]
    assert flags & os.O_CREAT and flags & os.O_EXCL and flags & os.O_NOFOLLOW
    assert mode == 0o600 and isinstance(dir_fd, int)
    assert any(mode == 0o600 for _, mode in fchmods)
    original = target.read_bytes()
    with pytest.raises(EvaluationError):
        write_relational_evidence(str(directory), [_safe_record()])
    assert target.read_bytes() == original


def test_evidence_directory_symlink_is_rejected(tmp_path: Path) -> None:
    target = tmp_path / "target"
    target.mkdir()
    link = tmp_path / "link"
    link.symlink_to(target)
    with pytest.raises(EvaluationError):
        write_relational_evidence(str(link), [_safe_record()])
    assert not (target / EVIDENCE_FILENAME).exists()


def test_evidence_file_symlink_is_rejected(tmp_path: Path) -> None:
    directory = tmp_path / "private"
    directory.mkdir()
    outside = tmp_path / "outside.jsonl"
    outside.write_text("keep", encoding="utf-8")
    (directory / EVIDENCE_FILENAME).symlink_to(outside)
    with pytest.raises(EvaluationError):
        write_relational_evidence(str(directory), [_safe_record()])
    assert outside.read_text(encoding="utf-8") == "keep"


def test_audit_sample_csv_is_private(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    evidence_dir = tmp_path / "evidence"
    write_relational_evidence(
        str(evidence_dir),
        [
            _audit_record(
                paths=[_path(["PiEvent", "PiFact"], [("HAS_SUPPORT", "out")])],
                path_exists=False,
            )
        ],
    )
    csv_path = tmp_path / "audit" / "samples.csv"
    assert audit.main(
        [
            "--evidence",
            str(evidence_dir),
            "--sample-csv",
            str(csv_path),
            "--sample-size",
            "5",
        ]
    ) == 0
    assert stat.S_IMODE(csv_path.stat().st_mode) == 0o600
    assert stat.S_IMODE(csv_path.parent.stat().st_mode) == 0o700
    assert csv_path.read_text(encoding="utf-8").splitlines()[0] == (
        "sample_id,hop_count,node_label_chain,edge_chain,returned_node_label_count,"
        "dropped_candidate_count,auditor_verdict,auditor_score,auditor_notes"
    )
    capsys.readouterr()


# -- 4. masking and forbidden patterns ----------------------------------------


@pytest.mark.parametrize(
    "record",
    [
        {"summary": "body"},
        {"answer": "text"},
        {"note": f"sha256:{'a' * 64}"},
        {"note": "b" * 64},
        {"note": str(uuid4())},
        {"note": "Bearer synthetic-token"},
        {"note": "Basic synthetic-token"},
        {"note": "api_key=synthetic"},
        {"note": "/Users/synthetic/private"},
        {"note": "/project/synthetic"},
        {"note": "sess_abc123"},
        {"note": "pggraph:node"},
    ],
)
def test_assert_evidence_record_safe_fails_closed(record: dict[str, Any]) -> None:
    with pytest.raises(EvaluationError) as error:
        assert_evidence_record_safe(record)
    assert str(error.value) in {
        "evidence record contains a forbidden key",
        "evidence record contains an identifier-like value",
    }


def test_evidence_exempts_only_the_validated_answer_digest() -> None:
    record = _safe_record()
    digest = "a" * 64
    metadata = {"status": "answered", "length": 8, "sha256": digest}
    record["metrics"]["answer_generation"] = metadata
    assert_evidence_record_safe(record)
    assert metadata["sha256"] == digest
    with pytest.raises(EvaluationError, match="identifier-like"):
        assert_evidence_record_safe(dict(record, note=digest))
    metadata["sha256"] = "raw model answer"
    with pytest.raises(EvaluationError, match="invalid answer generation evidence"):
        assert_evidence_record_safe(record)


def test_unsafe_labels_and_relations_are_masked_and_private_text_never_serialized(
    tmp_path: Path,
) -> None:
    private_query = f"{QUESTION} /Users/private sha256:{'a' * 64}"
    private_description = f"{DESCRIPTION} Bearer synthetic-token"
    private_answer = f"{ANSWER} session_id=abc123"
    item = _case(private_query, answers={GRAPH: private_answer})
    item["path"]["description"] = private_description
    cases = _cases(item)
    rows = [
        _hit(1, "SecretLabel", ("bad-rel", 2)),
        _hit(2, "PiSupport", ("SUPPORTS", 3)),
        _hit(3, "PiFact"),
    ]
    run_evaluation(
        [case.input for case in cases],
        {GRAPH: lambda *_: rows},
        treatment=GRAPH,
        limit_k=5,
        relational_queries=cases,
        preserve_evidence_dir=str(tmp_path / "private"),
    )
    serialized = (tmp_path / "private" / EVIDENCE_FILENAME).read_text(encoding="utf-8")
    for private in (
        private_query,
        private_description,
        private_answer,
        BODY,
        _node_id(1),
        "pggraph:",
        "a" * 64,
        "Bearer",
        "sess_",
        "/Users/",
    ):
        assert private not in serialized
    assert "Unknown" in serialized
    assert "MASKED_RELATION" in serialized


# -- 5. audit aggregates, determinism, and blind CSV --------------------------


def _sample_records() -> list[dict[str, Any]]:
    dropped = {
        "count": 2,
        "by_reason": {"score_threshold": 1, "top_k_cutoff": 1},
        "score": {"count": 2, "min": 0.15, "mean": 0.275, "p50": 0.275, "max": 0.4},
        "expected_node_count": 2,
        "expected_fact_count": 1,
        "contains_expected_evidence": True,
        "would_complete_expected_nodes": True,
        "would_complete_expected_path": True,
        "expected_node_score": {"count": 2, "min": 0.2, "mean": 0.3, "p50": 0.3, "max": 0.4},
    }
    return [
        _audit_record(
            query_index=0,
            paths=[_path(["PiEvent", "PiSupport", "PiFact"], [("HAS_SUPPORT", "out"), ("SUPPORTS", "out")])],
            path_exists=True,
        ),
        _audit_record(
            query_index=1,
            paths=[_path(["PiEvent", "PiSupport", "PiFact"], [("HAS_SUPPORT", "out"), ("SUPPORTS", "in")])],
        ),
        _audit_record(
            query_index=2,
            paths=[_path(["PiEvent", "PiSupport"], [("HAS_SUPPORT", "out")])],
        ),
        _audit_record(
            query_index=3,
            paths=[_path(["PiEvent", "PiSupport", "PiFact"], [("OTHER_REL", "out"), ("SUPPORTS", "out")])],
        ),
        _audit_record(
            query_index=4,
            paths=[
                {
                    **_path(["PiEvent", "PiFact"], [("HAS_SUPPORT", "out")]),
                    "edges": [
                        {
                            "from_slot": "n9",
                            "to_slot": "n1",
                            "relation": "HAS_SUPPORT",
                            "direction": "out",
                        }
                    ],
                }
            ],
        ),
        _audit_record(
            query_index=5,
            paths=[_path(["PiEvent", "PiSupport", "PiFact"], [("HAS_SUPPORT", "out"), ("SUPPORTS", "out")])],
            path_exists=False,
        ),
        _audit_record(query_index=6, dropped=dropped),
    ]


def test_audit_aggregates_reasons_and_dropped_evidence(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    evidence_dir = tmp_path / "evidence"
    write_relational_evidence(str(evidence_dir), _sample_records())
    out = tmp_path / "audit.json"
    assert audit.main(["--evidence", str(evidence_dir), "--out", str(out)]) == 0
    stdout = capsys.readouterr().out
    summary = json.loads(stdout)
    assert summary == json.loads(out.read_text(encoding="utf-8"))
    audit.assert_audit_summary_aggregate_only(summary)
    assert summary["schema"] == "relational_evidence_audit.v1"
    assert summary["records_total"] == 7
    metrics = summary["configs"][GRAPH]
    assert metrics["returned_paths_total"] == 6
    assert metrics["returned_paths_matched"] == 2
    assert metrics["returned_paths_unmatched"] == 4
    assert metrics["failure_reasons"] == {
        "invalid_chain": 1,
        "direction_mismatch": 1,
        "hop_count_mismatch": 1,
        "relation_mismatch": 1,
    }
    assert metrics["queries_with_type_matching_path"] == 2
    assert metrics["queries_without_returned_paths"] == 1
    assert metrics["queries_path_exists_true"] == 1
    assert metrics["queries_path_exists_without_type_match"] == 0
    assert metrics["queries_type_match_without_path_exists"] == 1
    assert metrics["queries_with_dropped_candidates"] == 1
    assert metrics["dropped_candidates_total"] == 2
    assert metrics["dropped_by_reason"] == {"score_threshold": 1, "top_k_cutoff": 1}
    assert metrics["dropped_score"]["count"] == 2
    assert metrics["queries_with_dropped_expected_evidence"] == 1
    assert metrics["missed_path_queries_total"] == 6
    assert metrics["missed_path_with_dropped_expected_evidence"] == 1
    assert metrics["missed_path_recoverable_nodes_count"] == 1
    assert metrics["missed_path_recoverable_path_count"] == 1
    assert metrics["dropped_expected_nodes_total"] == 2
    assert metrics["dropped_expected_facts_total"] == 1
    assert metrics["dropped_expected_node_score"]["count"] == 2
    for forbidden in ("HAS_SUPPORT", "SUPPORTS", "PiEvent", "PiFact", str(evidence_dir)):
        assert forbidden not in stdout


def test_audit_sampling_is_seeded_and_blind(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    records = _sample_records()
    evidence_dir = tmp_path / "evidence"
    write_relational_evidence(str(evidence_dir), records)
    first, second, other = (tmp_path / name for name in ("a.csv", "b.csv", "c.csv"))
    common = ["--evidence", str(evidence_dir), "--sample-size", str(len(records))]
    assert audit.main([*common, "--sample-csv", str(first), "--seed", "42"]) == 0
    assert audit.main([*common, "--sample-csv", str(second), "--seed", "42"]) == 0
    assert audit.main([*common, "--sample-csv", str(other), "--seed", "7"]) == 0
    first_text = first.read_text(encoding="utf-8")
    assert first_text == second.read_text(encoding="utf-8")
    assert first_text != other.read_text(encoding="utf-8")
    ordered = sorted(records, key=lambda record: (record["config"], record["query_index"]))
    expected = list(ordered)
    random.Random(7).shuffle(expected)
    assert expected != ordered
    for hidden in ("pg_plus_pg_graph", "query_index", "path_exists", "judged"):
        assert hidden not in first_text
    capsys.readouterr()


def test_audit_hides_expected_type_but_keeps_returned_chain(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    evidence_dir = tmp_path / "evidence"
    write_relational_evidence(
        str(evidence_dir),
        [
            _audit_record(
                query_index=7,
                expected=("SECRET_REL", "OTHER_REL"),
                paths=[_path(["PiEvent", "PiFact"], [("HAS_SUPPORT", "out")])],
            )
        ],
    )
    csv_path = tmp_path / "sample.csv"
    assert audit.main(
        ["--evidence", str(evidence_dir), "--sample-csv", str(csv_path), "--sample-size", "1"]
    ) == 0
    text = csv_path.read_text(encoding="utf-8")
    assert "SECRET_REL" not in text and "OTHER_REL" not in text
    assert "HAS_SUPPORT:out" in text
    assert GRAPH not in text
    assert "query_index" not in text
    capsys.readouterr()


# -- 6. public allowlists and CLI fail-fast -----------------------------------


def test_cli_preserve_evidence_keeps_public_report_aggregate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    inputs = tmp_path / "private.json"
    inputs.write_text(json.dumps(_envelope(_case())), encoding="utf-8")
    output = tmp_path / "aggregate.json"
    private_dir = tmp_path / "private"

    def build_search(*, configs: Any, ledger_path: Any, include_relations: Any) -> Any:
        assert include_relations is True
        return {GRAPH: lambda *_: _whole_path()}, {}, {}

    monkeypatch.setattr(cli, "build_search_fns_from_env", build_search)
    assert cli.main(
        [
            "--relational",
            "--queries",
            str(inputs),
            "--out",
            str(output),
            "--ledger",
            "unused",
            "--no-dry-run",
            "--preserve-evidence",
            str(private_dir),
        ]
    ) == 0
    report_text = output.read_text(encoding="utf-8")
    assert_aggregate_only(json.loads(report_text))
    for forbidden in (QUESTION, DESCRIPTION, ANSWER, BODY, "HAS_SUPPORT", "PiEvent", str(private_dir)):
        assert forbidden not in report_text
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err == ""
    assert (private_dir / EVIDENCE_FILENAME).exists()


def test_cli_dry_run_with_preserve_evidence_creates_nothing(tmp_path: Path) -> None:
    inputs = tmp_path / "private.json"
    inputs.write_text(json.dumps(_envelope(_case())), encoding="utf-8")
    output = tmp_path / "aggregate.json"
    private_dir = tmp_path / "private"
    assert cli.main(
        [
            "--relational",
            "--queries",
            str(inputs),
            "--out",
            str(output),
            "--preserve-evidence",
            str(private_dir),
            "--min-score",
            "0.5",
        ]
    ) == 0
    assert not private_dir.exists()
    assert json.loads(output.read_text(encoding="utf-8")) == {
        "schema": "graph_ab_evaluation.v1",
        "mode": "dry_run",
        "query_count": 1,
        "limit_k": 5,
        "configs_requested": [PG, GRAPH],
        "fusion_requested": ["concat"],
        "judge": None,
        "relational": {"schema": RELATIONAL_SCHEMA},
    }


def test_cli_rejects_preserve_evidence_without_relational(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    inputs = tmp_path / "queries.json"
    inputs.write_text(
        json.dumps({"queries": [{"query": "q", "project": "p"}]}), encoding="utf-8"
    )
    private_dir = tmp_path / "private"
    assert cli.main(
        [
            "--queries",
            str(inputs),
            "--out",
            str(tmp_path / "out.json"),
            "--preserve-evidence",
            str(private_dir),
        ]
    ) == 2
    assert not private_dir.exists()
    captured = capsys.readouterr()
    assert str(private_dir) not in captured.err + captured.out


@pytest.mark.parametrize(
    "extra",
    [
        ["--preserve-evidence", "   "],
        ["--min-score", "nan"],
        ["--min-score", "inf"],
        ["--min-score", "-1"],
    ],
)
def test_cli_rejects_invalid_private_options(
    tmp_path: Path, extra: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    inputs = tmp_path / "private.json"
    inputs.write_text(json.dumps(_envelope(_case())), encoding="utf-8")
    assert cli.main(
        ["--relational", "--queries", str(inputs), "--out", str(tmp_path / "out.json"), *extra]
    ) == 2
    assert not (tmp_path / "out.json").exists()
    captured = capsys.readouterr()
    assert QUESTION not in captured.err + captured.out


def test_cli_evidence_failure_prevents_public_report(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    inputs = tmp_path / "private.json"
    inputs.write_text(json.dumps(_envelope(_case())), encoding="utf-8")
    output = tmp_path / "aggregate.json"
    private_dir = tmp_path / "private"
    private_dir.mkdir()
    target = private_dir / EVIDENCE_FILENAME
    target.write_text("existing", encoding="utf-8")

    def build_search(*, configs: Any, ledger_path: Any, include_relations: Any) -> Any:
        return {GRAPH: lambda *_: _whole_path()}, {}, {}

    monkeypatch.setattr(cli, "build_search_fns_from_env", build_search)
    assert cli.main(
        [
            "--relational",
            "--queries",
            str(inputs),
            "--out",
            str(output),
            "--ledger",
            "unused",
            "--no-dry-run",
            "--preserve-evidence",
            str(private_dir),
        ]
    ) == 2
    assert not output.exists()
    assert target.read_text(encoding="utf-8") == "existing"
    captured = capsys.readouterr()
    assert str(private_dir) not in captured.err + captured.out


# -- review regressions ------------------------------------------------------


def _csv_rows(path: Path) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def test_audit_classify_accepts_slots_not_matching_node_position(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    expected = {
        "hop_count": 2,
        "relations": ["HAS_SUPPORT", "SUPPORTS"],
        "directions": ["out", "out"],
    }
    forward = {
        "hop_count": 2,
        "nodes": [
            {"slot": "n1", "label": "PiEvent"},
            {"slot": "n2", "label": "PiSupport"},
            {"slot": "n3", "label": "PiFact"},
        ],
        "edges": [
            {"from_slot": "n1", "to_slot": "n2", "relation": "HAS_SUPPORT", "direction": "out"},
            {"from_slot": "n2", "to_slot": "n3", "relation": "SUPPORTS", "direction": "out"},
        ],
    }
    assert audit._classify(forward, expected) is None
    reranked = {
        "hop_count": 2,
        "nodes": [
            {"slot": "n2", "label": "PiEvent"},
            {"slot": "n0", "label": "PiSupport"},
            {"slot": "n1", "label": "PiFact"},
        ],
        "edges": [
            {"from_slot": "n2", "to_slot": "n0", "relation": "HAS_SUPPORT", "direction": "out"},
            {"from_slot": "n0", "to_slot": "n1", "relation": "SUPPORTS", "direction": "out"},
        ],
    }
    assert audit._classify(reranked, expected) is None
    duplicate = json.loads(json.dumps(forward))
    duplicate["nodes"][2]["slot"] = "n2"
    assert audit._classify(duplicate, expected) == "invalid_chain"
    empty_label = json.loads(json.dumps(forward))
    empty_label["nodes"][0]["label"] = " "
    assert audit._classify(empty_label, expected) == "invalid_chain"

    evidence_dir = tmp_path / "evidence"
    write_relational_evidence(str(evidence_dir), [_audit_record(paths=[forward])])
    assert audit.main(["--evidence", str(evidence_dir)]) == 0
    summary = json.loads(capsys.readouterr().out)
    assert summary["configs"][GRAPH]["returned_paths_matched"] == 1
    assert summary["configs"][GRAPH]["failure_reasons"]["invalid_chain"] == 0


def test_audit_sample_hop_count_comes_from_returned_path(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    evidence_dir = tmp_path / "evidence"
    write_relational_evidence(
        str(evidence_dir),
        [
            _audit_record(
                expected=("HAS_SUPPORT", "SUPPORTS"),
                paths=[_path(["PiEvent", "PiSupport"], [("HAS_SUPPORT", "out")])],
            )
        ],
    )
    sample = tmp_path / "sample.csv"
    assert audit.main(
        ["--evidence", str(evidence_dir), "--sample-csv", str(sample), "--sample-size", "5"]
    ) == 0
    rows = _csv_rows(sample)
    assert len(rows) == 1
    assert rows[0]["hop_count"] == "1"
    assert rows[0]["hop_count"] != "2"
    capsys.readouterr()


def test_audit_sample_expands_each_returned_path(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    evidence_dir = tmp_path / "evidence"
    write_relational_evidence(
        str(evidence_dir),
        [
            _audit_record(
                paths=[
                    _path(["PiEvent"], []),
                    _path(["PiFact", "PiSupport"], [("SUPPORTS", "in")]),
                ]
            )
        ],
    )
    sample = tmp_path / "sample.csv"
    assert audit.main(
        ["--evidence", str(evidence_dir), "--sample-csv", str(sample), "--sample-size", "2"]
    ) == 0
    rows = _csv_rows(sample)
    assert len(rows) == 2
    assert {row["node_label_chain"] for row in rows} == {
        "PiEvent",
        "PiFact -> PiSupport",
    }
    capsys.readouterr()


def test_embedding_rank_limit_cut_is_dropped_not_matched() -> None:
    adapter = PgGraphSearchAdapter(  # type: ignore[arg-type]
        EmbeddingStore([]), version_key=_V, embed=_vectors
    )
    candidates = [
        {"node_id": "node-a", "label": "PiEntity"},
        {"node_id": "node-b", "label": "PiEntity"},
    ]
    _count, matches, dropped = adapter._rank_embedding_matches(
        candidates, (1.0, 0.0), [(1.0, 0.0), (0.5, math.sqrt(0.75))], limit=1, conn=object()
    )
    assert [match[0] for match in matches] == ["node-a"]
    assert dropped == [
        {
            "memory_id": "pggraph:node-b",
            "score": 0.5,
            "_graph_label": "PiEntity",
            "reason": "top_k_cutoff",
        }
    ]


def test_neighbor_below_min_score_is_not_ranked_and_is_recorded() -> None:
    store = KeywordStore([_fact("node-a", "alpha beta")])
    store.neighbor_nodes = [{"node_id": "node-z", "label": "PiFact"}]
    adapter = PgGraphSearchAdapter(store, version_key=_V, min_score=0.6)  # type: ignore[arg-type]
    hits = adapter.search("alpha beta", _BRAIN_ID, 2, include_relations=True)
    assert [hit["memory_id"] for hit in hits] == ["pggraph:node-a"]
    assert {
        "memory_id": "pggraph:node-z",
        "score": 0.5,
        "_graph_label": "PiFact",
        "reason": "score_threshold",
    } in adapter.consume_last_dropped_candidates()


def test_non_relational_search_leaves_no_dropped_memory_ids() -> None:
    rows = [_fact("node-a", "alpha beta"), _fact("node-b", "alpha")]
    adapter = PgGraphSearchAdapter(  # type: ignore[arg-type]
        KeywordStore(rows), version_key=_V, min_score=0.6
    )
    adapter.search("alpha beta", _BRAIN_ID, 1)
    assert adapter.consume_last_dropped_candidates() == []


def test_dropped_path_completion_is_false_when_path_already_exists() -> None:
    summary = summarize_dropped_candidates(
        [
            {
                "memory_id": "pggraph:x",
                "score": 0.1,
                "_graph_label": "PiFact",
                "reason": "top_k_cutoff",
            }
        ],
        expected_nodes=("pggraph:x",),
        expected_edges=(),
        kept_nodes={"pggraph:x"},
        kept_edges=set(),
        path_found=True,
        threshold=None,
    )
    assert summary["would_complete_expected_nodes"] is False
    assert summary["would_complete_expected_path"] is False


def test_reverse_edge_orientation_survives_and_audits_as_direction_mismatch() -> None:
    from agent_knowledge.evaluation.evidence import _path_sort_key, _slot_order

    hits = [
        _hit(3, "PiFact", ("SUPPORTS", 2)),
        _hit(2, "PiSupport"),
        _hit(1, "PiEvent", ("HAS_SUPPORT", 2)),
    ]
    paths, labels = extract_returned_paths(hits, expected_hop_count=2)
    assert labels == ["PiFact", "PiSupport", "PiEvent"]
    # The desired orientation starts at the higher slot (n2 -> n1 <- n0);
    # string-slot canonicalization used to discard exactly this view.
    wanted = [
        path
        for path in paths
        if [f"{edge['relation']}:{edge['direction']}" for edge in path["edges"]]
        == ["HAS_SUPPORT:out", "SUPPORTS:in"]
    ]
    assert wanted
    expected = {
        "hop_count": 2,
        "relations": ["HAS_SUPPORT", "SUPPORTS"],
        "directions": ["out", "out"],
    }
    assert audit._classify(wanted[0], expected) == "direction_mismatch"
    assert _slot_order("n2") < _slot_order("n10")
    assert _path_sort_key((("n2",), ())) < _path_sort_key((("n10",), ()))
