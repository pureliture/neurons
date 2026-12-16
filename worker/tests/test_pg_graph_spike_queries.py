"""W3 PG 그래프 스파이크 질의의 정적 텍스트 검증 (live DB 불필요).

``graph_spike_queries.sql``이 SELECT 전용 대표 질의 5종을 담고,
Q3에 재귀 탐색과 사이클 차단이 있으며, psycopg ``%s`` 플레이스홀더를
쓰는지를 파일 텍스트만으로 검사한다. DB 접속은 하지 않는다.
"""

from __future__ import annotations

import re
from pathlib import Path

WORKER_ROOT = Path(__file__).resolve().parents[1]
SQL_PATH = (
    WORKER_ROOT
    / "lib"
    / "agent_knowledge"
    / "postgres_store"
    / "graph_spike_queries.sql"
)
DOC_PATH = WORKER_ROOT / "docs" / "pg-graph-store-spike.md"

SECTION_HEADER = re.compile(r"^-- Q([1-5])\.", re.MULTILINE)
SECTION_SPLIT = re.compile(r"^-- Q([1-5])\.", re.MULTILINE)
DANGEROUS = re.compile(
    r"\b(DROP|DELETE|UPDATE|INSERT|ALTER|CREATE|TRUNCATE|GRANT|REVOKE|MERGE|COPY)\b",
    re.IGNORECASE,
)
TABLE_REF = re.compile(r"\b(?:FROM|JOIN)\s+(graph_\w+)\b", re.IGNORECASE)


def _sql_text() -> str:
    return SQL_PATH.read_text(encoding="utf-8")


def _strip_comments(sql: str) -> str:
    return "\n".join(
        line.split("--", 1)[0] if "--" in line else line
        for line in sql.splitlines()
    )


def _strip_strings(sql: str) -> str:
    out: list[str] = []
    i = 0
    while i < len(sql):
        if sql[i] == "'":
            i += 1
            while i < len(sql):
                if sql[i] == "'":
                    if i + 1 < len(sql) and sql[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            out.append("''")
        else:
            out.append(sql[i])
            i += 1
    return "".join(out)


def _sections() -> dict[int, str]:
    text = _sql_text()
    matches = list(SECTION_SPLIT.finditer(text))
    sections: dict[int, str] = {}
    for idx, match in enumerate(matches):
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(text)
        sections[int(match.group(1))] = text[match.start() : end]
    return sections


def test_sql_and_doc_files_exist():
    assert SQL_PATH.is_file()
    assert DOC_PATH.is_file()


def test_five_query_sections_in_order():
    numbers = [int(n) for n in SECTION_HEADER.findall(_sql_text())]
    assert numbers == [1, 2, 3, 4, 5]


def test_each_section_has_a_select_and_documents_parameters():
    for number, body in _sections().items():
        code = _strip_comments(body)
        assert re.search(r"\bSELECT\b", code, re.IGNORECASE), number
        assert "파라미터" in body, number
        assert "%s" in _strip_comments(body), number


def test_q3_uses_recursive_and_cycle():
    q3 = _strip_comments(_sections()[3])
    assert re.search(r"\bWITH\s+RECURSIVE\b", q3, re.IGNORECASE)
    assert re.search(r"\bCYCLE\s+node_id\s+SET\s+is_cycle\s+USING\s+path_ids\b", q3)
    assert "depth" in q3


def test_key_literals_per_section():
    sections = _sections()
    assert "'SUPPORTS'" in _strip_comments(sections[2])
    assert "'HAS_EVENT'" in _strip_comments(sections[5])
    assert "'NEXT'" in _strip_comments(sections[5])
    assert "rel_type" in _strip_comments(sections[4])


def test_psycopg_placeholders_only():
    code = _strip_strings(_strip_comments(_sql_text()))
    assert "%s" in code
    # $1 스타일과 ? 플레이스홀더는 이 repo 규약이 아니다.
    assert not re.search(r"\$\d", code)
    assert "?" not in code


def test_select_only_no_write_keywords():
    code = _strip_comments(_sql_text())
    assert not DANGEROUS.search(code)
    statements = [s.strip() for s in code.split(";") if s.strip()]
    assert len(statements) >= 5
    for statement in statements:
        head = statement.split(None, 1)[0].upper()
        assert head in {"SELECT", "WITH"}, statement[:60]


def test_only_graph_tables_referenced():
    code = _strip_comments(_sql_text())
    tables = {t.lower() for t in TABLE_REF.findall(code)}
    assert tables
    assert tables <= {"graph_nodes", "graph_edges"}


def test_parentheses_balanced():
    code = _strip_strings(_strip_comments(_sql_text()))
    depth = 0
    for char in code:
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
        assert depth >= 0
    assert depth == 0


def test_design_doc_covers_required_topics():
    doc = DOC_PATH.read_text(encoding="utf-8")
    for needle in (
        "props",
        "version_key",
        "ON CONFLICT",
        "UNIQUE(src_id, rel_type, dst_id, project, version_key)",
        "idx_graph_nodes_project_version_label",
        "graph_edges_natural_key",
        "ON DELETE RESTRICT",
        "fillfactor = 90",
        "기존 DB 마이그레이션",
        "dry-run",
        "LBRAIN_TEST_PG_DSN",
        "graph_migrate_from_neo4j.py",
    ):
        assert needle in doc, needle


def test_q1_q4_neighbor_joins_carry_scope():
    sections = _sections()
    for number in (1, 4):
        code = _strip_comments(sections[number])
        assert code.count("n.project = %s") == 2, number
        assert code.count("n.version_key = %s") == 2, number


def test_q5_order_index_cast_is_regex_guarded():
    code = _strip_comments(_sections()[5])
    assert code.count(r"~ '^-?\d+$'") == 2


def test_q5b_session_membership_scoped_final_join_and_deterministic_order():
    code = _strip_comments(_sections()[5])
    # prev.src and nxt.dst must both be in the same session's HAS_EVENT set.
    assert "he_prev.dst_id = prev.src_id" in code
    assert "he_prev.rel_type = 'HAS_EVENT'" in code
    assert "he_prev.src_id = s.node_id" in code
    assert "he_nxt.dst_id = nxt.dst_id" in code
    assert "he_nxt.rel_type = 'HAS_EVENT'" in code
    assert "he_nxt.src_id = c.session_node_id" in code
    # Final join is scoped to the PiEvent label + (project, version_key).
    assert re.search(
        r"JOIN graph_nodes e\s+ON e\.node_id = c\.node_id\s+"
        r"AND e\.label = 'PiEvent'\s+AND e\.project = %s\s+AND e\.version_key = %s",
        code,
    )
    assert "ORDER BY c.step ASC, e.node_id ASC" in code


def test_parameter_counts_per_section():
    # Q5 section includes both Q5 (7 params) and Q5-B (18 params) = 25.
    expected = {1: 14, 2: 9, 3: 8, 4: 14, 5: 25}
    sections = _sections()
    for number, count in expected.items():
        assert _strip_comments(sections[number]).count("%s") == count, number
