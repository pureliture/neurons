"""Fix 4: 공용 terms 모듈 SoT 검증 (docs/specs/lbrain-memory-recall-fix-spec.md)."""

from agent_knowledge.llm_brain_core import terms as terms_mod


def test_terms_split_korean_and_punctuated_english():
    assert terms_mod.terms("최근 일주일간 개발사항") == ["일주일간", "개발사항"]  # 2글자 '최근'은 cutoff 제외



def test_default_min_length_three():
    assert terms_mod.terms("a ab abc") == ["abc"]


def test_query_terms_keeps_two_char_korean_nouns_and_filters_conversational_fillers():
    assert terms_mod.query_terms("감사 판정 알려줘") == ["감사", "판정"]
    assert terms_mod.query_terms("운영 승격 어떻게 됐어") == ["운영", "승격"]
    assert terms_mod.query_terms("뭐 입지") == ["입지"]
    assert terms_mod.query_terms("너는") == ["너는"]
