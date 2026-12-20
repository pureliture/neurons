"""가짜 검색 결과와 judge만 사용하는 관계형 평가 계약 테스트."""

import hashlib
import json

import pytest

from agent_knowledge.evaluation import cli
from agent_knowledge.evaluation.core import EvaluationError, run_evaluation
from agent_knowledge.evaluation.relational import RELATIONAL_SCHEMA, load_relational_queries

PG = "pg_only"
GRAPH = "pg_plus_pg_graph"
QUESTION = "비공개 질문: 두 구성의 관계는?"
DESCRIPTION = "비공개 경로 설명"
ANSWER = "비공개 답변 근거"
BODY = "do-not-serialize-hit-body"


def _node_id(index):
    return f"sha256:{index:064x}"


def _case(question=QUESTION, *, answers=None):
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


def _envelope(*cases):
    return {"schema": RELATIONAL_SCHEMA, "queries": list(cases)}


def _hit(index, label, *edges):
    return {
        "source": "pg_graph",
        "memory_id": f"pggraph:{_node_id(index)}",
        "summary": BODY,
        "_graph_label": label,
        "_graph_edges": tuple((relation, f"pggraph:{_node_id(target)}") for relation, target in edges),
    }


def _whole_path():
    return [
        _hit(1, "PiEvent", ("HAS_SUPPORT", 2)),
        _hit(2, "PiSupport", ("SUPPORTS", 3)),
        _hit(3, "PiFact"),
        _hit(4, "PiFact"),
    ]


def _evaluate(rows, *, limit=4, judge=None, has_answers=True):
    cases = load_relational_queries(
        _envelope(_case(answers=None if has_answers else {}))
    )
    return run_evaluation(
        [case.input for case in cases],
        {PG: lambda *_: [], GRAPH: lambda *_: rows},
        treatment=GRAPH,
        limit_k=limit,
        relational_queries=cases,
        path_judge=judge,
    )


def test_connected_precision_and_judge_use_only_top_k_and_curated_text():
    prompts = []

    def judge(messages):
        prompts.append(messages)
        return '{"used": true}'

    report = _evaluate(_whole_path(), judge=judge)
    metrics = report["relational"]["configs"]
    assert metrics[PG]["path_exists"] == 0
    assert metrics[PG]["connected_fact_precision"] is None
    assert metrics[GRAPH]["path_exists"] == 1
    assert metrics[GRAPH]["connected_fact_count"] == 1
    assert metrics[GRAPH]["retrieved_fact_count"] == 2
    assert metrics[GRAPH]["connected_fact_precision"] == 0.5
    assert metrics[GRAPH]["path_used_by_answer"] == 1
    assert metrics[GRAPH]["path_judged_count"] == 1
    assert report["judge"] == "model"
    assert len(prompts) == 1
    payload = json.loads(prompts[0][1]["content"])
    assert payload == {
        "question": QUESTION,
        "verified_path_description": DESCRIPTION,
        "ordered_relations": ["HAS_SUPPORT", "SUPPORTS"],
        "answer": ANSWER,
    }
    serialized = json.dumps(report, ensure_ascii=False)
    for private in (QUESTION, DESCRIPTION, ANSWER, BODY, _node_id(1), "HAS_SUPPORT"):
        assert private not in serialized


@pytest.mark.parametrize(
    ("second", "limit", "fact_count"),
    [
        (_hit(2, "PiSupport"), 4, 2),
        (_hit(2, "PiSupport", ("EVIDENCES", 3)), 4, 2),
        (_hit(2, "PiSupport", ("SUPPORTS", 3)), 2, 0),
    ],
)
def test_cooccurrence_wrong_edge_and_missing_top_k_node_are_not_paths(second, limit, fact_count):
    rows = _whole_path()
    rows[1] = second
    report = _evaluate(rows, limit=limit)
    metrics = report["relational"]["configs"][GRAPH]
    assert metrics["path_exists"] == 0
    assert metrics["retrieved_fact_count"] == fact_count
    assert metrics["connected_fact_precision"] == (0 if fact_count else None)
    assert metrics["path_used_by_answer"] is None


def test_reversed_edge_is_not_a_path_and_duplicate_facts_count_once():
    rows = [
        _hit(1, "PiEvent", ("HAS_SUPPORT", 2)),
        _hit(2, "PiSupport"),
        _hit(3, "PiFact", ("SUPPORTS", 2)),
        _hit(3, "PiFact"),
    ]
    metrics = _evaluate(rows)["relational"]["configs"][GRAPH]
    assert metrics["path_exists"] == 0
    assert metrics["retrieved_fact_count"] == 1
    assert metrics["connected_fact_precision"] == 0


def test_judge_distinguishes_false_missing_invalid_and_failed_search():
    cases = load_relational_queries(
        _envelope(_case("false"), _case("missing", answers={}), _case("invalid"), _case("failed"))
    )

    def search(query, *_):
        if query == "failed":
            raise RuntimeError(BODY)
        return _whole_path()

    def judge(messages):
        query = json.loads(messages[1]["content"])["question"]
        assert query in {"false", "invalid"}
        return '{"used": false}' if query == "false" else '{"used": "true"}'

    report = run_evaluation(
        [case.input for case in cases],
        {GRAPH: search},
        relational_queries=cases,
        path_judge=judge,
    )
    metrics = report["relational"]["configs"][GRAPH]
    assert metrics["queries_succeeded"] == metrics["path_exists_count"] == 3
    assert metrics["path_used_by_answer"] == 0
    assert metrics["path_judged_count"] == 1
    assert metrics["path_judge_missing_answers"] == 1
    assert metrics["path_judge_errors"] == 1
    assert BODY not in json.dumps(report)


def test_identifier_in_answer_is_not_sent_to_judge():
    cases = load_relational_queries(_envelope(_case(answers={GRAPH: _node_id(1)})))

    def must_not_call(_):
        pytest.fail("identifier-bearing answer reached judge transport")

    out = run_evaluation(
        [case.input for case in cases],
        {GRAPH: lambda *_: _whole_path()},
        relational_queries=cases,
        path_judge=must_not_call,
    )
    assert out["relational"]["configs"][GRAPH]["path_judge_errors"] == 1


@pytest.mark.parametrize(
    "modify",
    [
        lambda item: item["path"]["node_ids"].append(BODY),
        lambda item: item["path"]["node_ids"].__setitem__(1, _node_id(1)),
        lambda item: item["path"]["relations"].pop(),
        lambda item: item["answers"].__setitem__(BODY, ANSWER),
        lambda item: item.__setitem__("brain_id", "/project/other"),
    ],
)
def test_schema_rejects_malformed_inputs_without_echo(modify):
    item = _case()
    modify(item)
    with pytest.raises(EvaluationError) as error:
        load_relational_queries(_envelope(item))
    for private in (QUESTION, DESCRIPTION, ANSWER, BODY, _node_id(1)):
        assert private not in str(error.value)


def test_cli_relational_dry_run_and_malformed_file_never_open_dependencies(
    tmp_path, monkeypatch, capsys
):
    def must_not_call(**_):
        pytest.fail("dry-run opened a dependency")

    monkeypatch.setattr(cli, "build_search_fns_from_env", must_not_call)
    monkeypatch.setattr(cli, "build_model_completion_from_env", must_not_call)
    inputs, output = tmp_path / "private.json", tmp_path / "aggregate.json"
    argv = ["--relational", "--queries", str(inputs), "--out", str(output), "--judge", "model"]
    inputs.write_text(json.dumps(_envelope(_case())), encoding="utf-8")
    assert cli.main(argv) == 0
    assert json.loads(output.read_text(encoding="utf-8")) == {
        "schema": "graph_ab_evaluation.v1",
        "mode": "dry_run",
        "query_count": 1,
        "limit_k": 5,
        "configs_requested": [PG, GRAPH],
        "fusion_requested": ["concat"],
        "judge": "model",
        "relational": {"schema": RELATIONAL_SCHEMA},
    }
    inputs.write_text(json.dumps(_envelope({"query": QUESTION})), encoding="utf-8")
    assert cli.main(argv) == 2
    assert QUESTION not in capsys.readouterr().err


def test_cli_exec_opt_in_binds_evidence_and_existing_judge_option(tmp_path, monkeypatch):
    inputs, output = tmp_path / "private.json", tmp_path / "aggregate.json"
    inputs.write_text(json.dumps(_envelope(_case())), encoding="utf-8")

    def build_search(*, configs, ledger_path, include_relations):
        assert configs == (PG, GRAPH)
        assert ledger_path and include_relations
        return {PG: lambda *_: [], GRAPH: lambda *_: _whole_path()}, {}, {}

    def build_judge(*, model):
        assert model == "configured-judge"
        return lambda _: '{"used": true}'

    monkeypatch.setattr(cli, "build_search_fns_from_env", build_search)
    monkeypatch.setattr(cli, "build_model_completion_from_env", build_judge)
    assert cli.main([
        "--relational", "--queries", str(inputs), "--out", str(output),
        "--ledger", "unused", "--no-dry-run", "--judge", "model", "--judge-model", "configured-judge",
    ]) == 0
    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["relational"]["configs"][GRAPH]["path_used_by_answer"] == 1
    assert report["configs"][GRAPH]["judged_relevance"] is None


def test_generate_per_config_from_selected_hit_text_then_judge_only_verified_path():
    cases = load_relational_queries(_envelope(_case()))
    graph_rows = [
        _hit(9, "PiFact") | {"score": 0.1, "summary": "below threshold"},
        *[
            hit | {"score": 0.8, "summary": f"graph text {i}"}
            for i, hit in enumerate(_whole_path())
        ],
    ]
    prompts = []
    judged = []

    def complete(messages):
        assert "주어진 컨텍스트만으로 질의에 답하라. 모르면 모른다고 답하라." in messages[0]["content"]
        payload = json.loads(messages[1]["content"])
        prompts.append(payload)
        return "generated graph answer" if payload["context"][0].startswith("graph") else "pg answer"

    def judge(messages):
        judged.append(json.loads(messages[1]["content"]))
        return '{"used": true}'

    report = run_evaluation(
        [case.input for case in cases],
        {
            PG: lambda *_: [{"memory_id": "pg-id", "snippet": "pg text"}],
            GRAPH: lambda *_: graph_rows,
        },
        limit_k=3,
        min_score=0.5,
        relational_queries=cases,
        answer_completion=complete,
        path_judge=judge,
    )
    assert prompts == [
        {"question": QUESTION, "context": ["pg text"]},
        {"question": QUESTION, "context": ["graph text 0", "graph text 1", "graph text 2"]},
    ]
    assert judged == [{
        "question": QUESTION,
        "verified_path_description": DESCRIPTION,
        "ordered_relations": ["HAS_SUPPORT", "SUPPORTS"],
        "answer": "generated graph answer",
    }]
    metrics = report["relational"]["configs"]
    assert metrics[PG]["answered_count"] == metrics[GRAPH]["answered_count"] == 1
    assert metrics[PG]["path_judged_count"] == 0
    assert metrics[GRAPH]["path_used_by_answer"] == 1


def test_generation_counts_empty_error_and_judged_denominator_without_falling_back(tmp_path):
    questions = ("true", "false", "empty", "error", "failed")
    cases = load_relational_queries(_envelope(*(_case(question) for question in questions)))
    evidence_dir = tmp_path / "evidence"
    prompts = []
    judged = []

    def search(query, *_):
        if query == "failed":
            raise RuntimeError(BODY)
        return _whole_path()

    def complete(messages):
        query = json.loads(messages[1]["content"])["question"]
        prompts.append(query)
        if query == "error":
            raise RuntimeError(BODY)
        return "\t \n" if query == "empty" else f" synthetic model answer for {query} "

    def judge(messages):
        payload = json.loads(messages[1]["content"])
        judged.append(payload["answer"])
        return '{"used": ' + payload["question"] + '}'

    report = run_evaluation(
        [case.input for case in cases],
        {GRAPH: search},
        relational_queries=cases,
        answer_completion=complete,
        path_judge=judge,
        preserve_evidence_dir=evidence_dir,
    )
    assert prompts == list(questions[:-1])
    assert judged == ["synthetic model answer for true", "synthetic model answer for false"]
    metrics = report["relational"]["configs"][GRAPH]
    assert metrics["answered_count"] == metrics["path_judged_count"] == 2
    assert metrics["answer_empty_count"] == metrics["answer_error_count"] == 1
    assert metrics["path_judge_missing_answers"] == 2
    assert metrics["path_judge_errors"] == 0
    assert metrics["path_used_by_answer"] == 0.5

    evidence = (evidence_dir / "relational_evidence.jsonl").read_text(encoding="utf-8")
    records = [json.loads(line)["metrics"] for line in evidence.splitlines()]
    assert [item["answer_generation"]["status"] for item in records] == [
        "answered", "answered", "answer_empty", "answer_error", "skipped_search_error",
    ]
    assert records[0]["judge"]["path_used"] is True
    assert records[1]["judge"]["path_used"] is False
    assert records[2]["answer_generation"] == {"status": "answer_empty", "length": 0, "sha256": None}
    assert records[3]["answer_generation"] == {"status": "answer_error", "length": None, "sha256": None}
    digest = hashlib.sha256(judged[0].encode()).hexdigest()
    assert records[0]["answer_generation"] == {
        "status": "answered", "length": len(judged[0]), "sha256": digest,
    }
    report_json = json.dumps(report, ensure_ascii=False)
    assert digest not in report_json
    for secret in (DESCRIPTION, ANSWER, BODY, _node_id(1), *judged):
        assert secret not in evidence
        assert secret not in report_json


@pytest.mark.parametrize("judge_mode", ["none", "model"])
def test_cli_answer_mode_uses_one_connection_without_printing_answers(
    tmp_path, monkeypatch, capsys, caplog, judge_mode
):
    inputs, output = tmp_path / "private.json", tmp_path / "aggregate.json"
    inputs.write_text(json.dumps(_envelope(_case(answers={}))), encoding="utf-8")
    built = []
    payloads = []

    def complete(messages):
        payload = json.loads(messages[1]["content"])
        payloads.append(payload)
        return "synthetic cli answer" if "context" in payload else '{"used": true}'

    def build_completion(*, model, allow_empty_text):
        built.append((model, allow_empty_text))
        return complete

    monkeypatch.setattr(cli, "build_model_completion_from_env", build_completion)
    monkeypatch.setattr(
        cli, "build_search_fns_from_env", lambda **_: ({GRAPH: lambda *_: _whole_path()}, {}, {})
    )
    argv = [
        "--relational", "--queries", str(inputs), "--out", str(output),
        "--configs", GRAPH, "--answer", "model", "--judge", judge_mode,
        "--ledger", "unused", "--judge-model", "configured-model",
    ]
    assert cli.main(argv) == 0
    assert json.loads(output.read_text(encoding="utf-8"))["answer_generation"] == "model"
    assert built == payloads == []
    assert cli.main([*argv, "--no-dry-run"]) == 0
    assert built == [("configured-model", True)]
    assert ["context" in payload for payload in payloads] == (
        [True] if judge_mode == "none" else [True, False]
    )
    serialized = output.read_text(encoding="utf-8")
    metrics = json.loads(serialized)["relational"]["configs"][GRAPH]
    assert metrics["answered_count"] == 1
    assert metrics["path_used_by_answer"] == (None if judge_mode == "none" else 1)
    captured = capsys.readouterr()
    for secret in (QUESTION, BODY, "synthetic cli answer"):
        assert secret not in serialized + captured.out + captured.err + caplog.text


def test_answer_completion_connection_preserves_whitespace_as_empty(monkeypatch):
    from agent_knowledge.session_memory import extraction_llm

    build_completion = extraction_llm.build_openai_compat_completion_fn

    def post(*_, **__):
        return json.dumps({"choices": [{"message": {"content": " \n"}}]})

    monkeypatch.setattr(
        extraction_llm, "build_openai_compat_completion_fn",
        lambda *args, **kwargs: build_completion(*args, **kwargs, post_fn=post),
    )
    complete = cli.build_model_completion_from_env(
        environ={"OPENAI_BASE_URL": "https://synthetic.invalid/v1"}, allow_empty_text=True
    )
    cases = load_relational_queries(_envelope(_case()))
    report = run_evaluation(
        [cases[0].input],
        {PG: lambda *_: []},
        relational_queries=cases,
        answer_completion=complete,
    )
    metrics = report["relational"]["configs"][PG]
    assert metrics["answer_empty_count"] == 1
    assert metrics["answered_count"] == metrics["answer_error_count"] == 0


def test_answer_generation_does_not_send_credential_shaped_context():
    cases = load_relational_queries(_envelope(_case()))
    secret = "api_key=synthetic-value"

    def must_not_call(_):
        pytest.fail("credential-shaped context reached completion transport")

    report = run_evaluation(
        [cases[0].input],
        {PG: lambda *_: [{"summary": secret}]},
        relational_queries=cases,
        answer_completion=must_not_call,
    )
    assert report["relational"]["configs"][PG]["answer_error_count"] == 1
    assert secret not in json.dumps(report)


def test_cli_answer_without_relational_fails_before_reading_input(tmp_path, capsys):
    output = tmp_path / "report.json"
    assert cli.main([
        "--answer", "model", "--queries", str(tmp_path / "missing.json"), "--out", str(output),
    ]) == 2
    assert "--answer requires --relational" in capsys.readouterr().err
    assert not output.exists()
