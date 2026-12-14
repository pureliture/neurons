"""Credential shapes that must not survive redaction or the leak gate."""

from agent_knowledge.rag_ingress.server_runtime import public_ingress_leak_violations
from agent_knowledge.redaction import redact_text_v2

VALUE = "Zx9Qw8Er7Ty6Ui5Op4As3Df2"  # 24 chars, letters + digits


def test_quoted_assignment_values_are_redacted() -> None:
    for text in (
        f'password="{VALUE}"',
        f"password='{VALUE}'",
        f'"token": "{VALUE}"',
    ):
        redacted = redact_text_v2(text)
        assert VALUE not in redacted
        assert public_ingress_leak_violations(text) != []
        assert public_ingress_leak_violations(redacted) == []


def test_space_separated_credential_is_redacted_but_prose_survives() -> None:
    text = f"the password {VALUE} was rotated"
    redacted = redact_text_v2(text)
    assert VALUE not in redacted
    assert public_ingress_leak_violations(text) != []
    assert public_ingress_leak_violations(redacted) == []

    prose = "the secret classification policy and password rotation guidance"
    assert redact_text_v2(prose) == prose
    assert public_ingress_leak_violations(prose) == []


def test_credential_url_password_with_angle_bracket_is_redacted() -> None:
    text = f"postgresql://alice:p<ss{VALUE}@db.internal/app"
    redacted = redact_text_v2(text)
    assert "p<ss" not in redacted
    assert "://<redacted:secret>@" in redacted
    assert public_ingress_leak_violations(text) != []
    assert public_ingress_leak_violations(redacted) == []


def test_generated_credential_url_placeholder_is_preserved() -> None:
    text = "postgresql://<redacted:secret>@db.internal/app"
    assert redact_text_v2(text) == text
    assert public_ingress_leak_violations(text) == []


def test_redacted_placeholder_assignment_is_preserved() -> None:
    # Python assignment patterns match any quoted value (including the
    # placeholder); redaction collapses it to the bare placeholder, which
    # the leak gate then accepts. The value-shape denylist (Java) instead
    # never matches a value starting with "<".
    text = 'password="<redacted:secret>"'
    redacted = redact_text_v2(text)
    assert redacted == "<redacted:secret>"
    assert public_ingress_leak_violations(redacted) == []
