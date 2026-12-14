from __future__ import annotations

import hashlib
import ipaddress
import json
import os
import tempfile
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any, Callable, Iterator

from ..model_connectors.session_headers import is_opencode_base_url
from ._util import PRIVATE_OUTPUT_RE, SECRET_ASSIGNMENT_RE, public_safe_text, short_hash
from .models import OntologyEpisode

DEFAULT_BULK_SEMANTIC_MAX_SESSIONS_PER_CALL = 5
DEFAULT_BULK_SEMANTIC_MAX_SESSION_CHARS = 1600
DEFAULT_BULK_SEMANTIC_MAX_TOKENS = 4096
DEFAULT_BULK_SEMANTIC_TIMEOUT_SECONDS = 600
DEFAULT_BULK_SEMANTIC_ALLOW_EMPTY_SESSIONS = False
DEFAULT_BULK_SEMANTIC_MAX_STREAMED_REQUEST_BYTES = 2 * 1024 * 1024


_ALLOWED_LLM_REASONING_EFFORTS = frozenset({"high", "medium", "low", "none"})
_GEMINI_LLM_FORBIDDEN_MESSAGE = (
    "Gemini LLM models are forbidden for semantic extraction; "
    "use Gemma-4 MaaS or an Ollama model instead."
)


def _llm_reasoning_effort_env(value: str) -> str:
    normalized = str(value or "").strip().lower()
    if not normalized:
        return ""
    if normalized not in _ALLOWED_LLM_REASONING_EFFORTS:
        raise ValueError("LLM_BRAIN_LLM_REASONING_EFFORT must be one of high, medium, low, none")
    return normalized


def _reject_forbidden_gemini_llm_model(model: str) -> None:
    if "gemini" in str(model or "").strip().lower():
        raise ValueError(_GEMINI_LLM_FORBIDDEN_MESSAGE)


class BulkRequestLimitExceeded(RuntimeError):
    """Serialized chat request exceeded the configured client byte limit.

    Streaming a large single HTTP body does not bypass provider context-window
    limits; callers must split batches or split oversized chunks on UTF-8
    boundaries, or defer the session rather than truncating input.
    """

    reason_code = "request_limit_exceeded"
    limit_cause = "client_request_byte_limit_exceeded_split_required"

    def __init__(self, message: str, *, request_bytes: int, max_request_bytes: int) -> None:
        super().__init__(message)
        self.request_bytes = int(request_bytes)
        self.max_request_bytes = int(max_request_bytes)


class BulkRedirectRejected(ValueError):
    """Fail-closed error when an endpoint returns an HTTP redirect in no-redirect mode."""

    def __init__(self, message: str, *, status_code: int) -> None:
        super().__init__(message)
        self.status_code = int(status_code)


@dataclass(frozen=True)
class BulkSemanticSessionInput:
    session_key: str
    episode: OntologyEpisode
    text: str


class _StreamedRequestBody:
    """Spool-backed JSON request body with incremental serialization evidence."""

    def __init__(self, *, max_bytes: int | None = None) -> None:
        self._file = tempfile.SpooledTemporaryFile(max_size=64 * 1024, mode="w+b")
        self._hasher = hashlib.sha256()
        self.byte_length = 0
        self._max_bytes = max(1, int(max_bytes)) if max_bytes is not None else None

    def write(self, fragment: str) -> None:
        data = fragment.encode("utf-8")
        next_length = self.byte_length + len(data)
        if self._max_bytes is not None and next_length > self._max_bytes:
            raise BulkRequestLimitExceeded(
                "bulk semantic streamed request exceeds configured byte limit",
                request_bytes=next_length,
                max_request_bytes=self._max_bytes,
            )
        self._file.write(data)
        self._hasher.update(data)
        self.byte_length = next_length

    @property
    def digest(self) -> str:
        return "sha256:" + self._hasher.hexdigest()

    def iter_bytes(self, size: int = 64 * 1024):
        self._file.seek(0)
        while True:
            chunk = self._file.read(size)
            if not chunk:
                break
            yield chunk

    def close(self) -> None:
        self._file.close()


def _iter_text_pages(text: Any) -> Iterator[str]:
    pages = getattr(text, "iter_pages", None)
    if callable(pages):
        yield from pages()
        return
    yield str(text)


def _build_streamed_bulk_request(
    batch: list[BulkSemanticSessionInput],
    body: dict[str, Any],
    *,
    max_request_bytes: int | None = None,
) -> tuple[_StreamedRequestBody, dict[str, dict[str, Any]]]:
    """Serialize the request while streaming spooled text page by page."""
    request = _StreamedRequestBody(max_bytes=max_request_bytes)
    evidence: dict[str, dict[str, Any]] = {}
    write = request.write

    def write_inner(fragment: str) -> None:
        write(json.dumps(fragment, ensure_ascii=True)[1:-1])

    try:
        write("{")
        for index, (key, value) in enumerate(body.items()):
            if index:
                write(", ")
            write(json.dumps(key, ensure_ascii=True))
            write(": ")
            if key == "messages" and isinstance(value, list) and len(value) >= 2:
                write("[")
                write(json.dumps(value[0], ensure_ascii=True))
                write(", ")
                write('{"role": "user", "content": "')
                write_inner('{"sessions": [')
                for item_index, item in enumerate(batch):
                    if item_index:
                        write_inner(", ")
                    payload = item.episode.payload
                    write_inner('{"project_ref": ')
                    write_inner(json.dumps(
                        "sha256:" + short_hash(str(payload.get("project") or "")),
                        ensure_ascii=True,
                    ))
                    write_inner(', "provider": ')
                    write_inner(json.dumps(str(payload.get("provider") or ""), ensure_ascii=True))
                    write_inner(', "session_key": ')
                    write_inner(json.dumps(item.session_key, ensure_ascii=True))
                    write_inner(', "text": ')
                    write_inner('"')
                    hasher = hashlib.sha256()
                    text_bytes = 0
                    escaped_buffer = ""
                    for page in _iter_text_pages(item.text):
                        page_bytes = page.encode("utf-8")
                        hasher.update(page_bytes)
                        text_bytes += len(page_bytes)
                        escaped_buffer += json.dumps(page, ensure_ascii=True)[1:-1]
                        if len(escaped_buffer) >= 64 * 1024:
                            write_inner(escaped_buffer)
                            escaped_buffer = ""
                    if escaped_buffer:
                        write_inner(escaped_buffer)
                    write_inner('"')
                    evidence[item.session_key] = {
                        "text_digest": "sha256:" + hasher.hexdigest(),
                        "text_bytes": text_bytes,
                    }
                    write_inner("}")
                write_inner("]}")
                write('"}')
                write("]")
                continue
            write(json.dumps(value, ensure_ascii=True))
        write("}")
    except Exception:
        request.close()
        raise
    return request, evidence



@dataclass(frozen=True)
class BulkSemanticEntity:
    name: str
    type: str = "Concept"
    summary: str = ""


@dataclass(frozen=True)
class BulkSemanticRelation:
    source: str
    target: str
    type: str = "related_to"
    fact: str = ""


@dataclass(frozen=True)
class BulkSemanticSessionResult:
    session_key: str
    entities: tuple[BulkSemanticEntity, ...] = ()
    relations: tuple[BulkSemanticRelation, ...] = ()


@dataclass(frozen=True)
class BulkSemanticExtractionResult:
    sessions: tuple[BulkSemanticSessionResult, ...]

    def by_session_key(self) -> dict[str, BulkSemanticSessionResult]:
        return {item.session_key: item for item in self.sessions}


@dataclass(frozen=True)
class BulkSemanticWriteReport:
    projected: int
    entities_written: int
    relations_written: int
    projected_natural_ids: tuple[str, ...] = ()
    chunk_receipts: dict[str, str] = field(default_factory=dict)

# Only explicitly approved free models may be used as automatic fallbacks.
# Paid models require a separate operator decision and are never auto-selected.
_FREE_FALLBACK_MODELS = frozenset({"hy4-flash-free"})


class OpenAICompatibleBulkSemanticExtractor:
    """Batch semantic extractor using a single OpenAI-compatible chat call."""

    def __init__(
        self,
        *,
        base_url: str,
        model: str,
        api_key: str = "",
        reasoning_effort: str = "",
        timeout_seconds: int = DEFAULT_BULK_SEMANTIC_TIMEOUT_SECONDS,
        max_tokens: int = DEFAULT_BULK_SEMANTIC_MAX_TOKENS,
        post_fn: Callable[..., str] = None,
        fallback_models: tuple[str, ...] = (),
        max_streamed_request_bytes: int = DEFAULT_BULK_SEMANTIC_MAX_STREAMED_REQUEST_BYTES,
        disallow_redirects: bool = False,
    ) -> None:
        _reject_forbidden_gemini_llm_model(model)
        if not base_url:
            raise ValueError("LLM_BRAIN_LLM_BASE_URL is required")
        if not model:
            raise ValueError("LLM_BRAIN_LLM_MODEL is required")
        self._base_url = base_url.rstrip("/")
        self._model = model
        self._api_key = api_key
        self._reasoning_effort = _llm_reasoning_effort_env(reasoning_effort)
        self._timeout_seconds = max(1, int(timeout_seconds))
        self._max_tokens = max(1, int(max_tokens))
        self._disallow_redirects = bool(disallow_redirects)
        default_post = _urllib_post_no_redirects if self._disallow_redirects else _urllib_post
        self._post_fn = post_fn or default_post
        self._fallback_models: tuple[str, ...] = tuple(
            dict.fromkeys(model for model in fallback_models if model in _FREE_FALLBACK_MODELS and model != self._model)
        )
        self._max_streamed_request_bytes = max(1, int(max_streamed_request_bytes))
        self.last_client_serialization: dict[str, Any] | None = None

    @property
    def provider(self) -> str:
        return "opencode-go" if is_opencode_base_url(self._base_url) else ""

    @property
    def model(self) -> str:
        return self._model

    @property
    def endpoint_class(self) -> str:
        return "approved_free" if self.provider == "opencode-go" else "unapproved"

    @property
    def price_status(self) -> str:
        return (
            "free_confirmed"
            if self.provider == "opencode-go" and self._model in _FREE_FALLBACK_MODELS
            else "unknown"
        )


    @classmethod
    def from_env(
        cls,
        environ: dict[str, str] | None = None,
        *,
        disallow_redirects: bool = False,
    ) -> "OpenAICompatibleBulkSemanticExtractor":
        env = environ or os.environ
        return cls(
            base_url=env.get("LLM_BRAIN_LLM_BASE_URL", env.get("OPENAI_BASE_URL", "")),
            model=env.get("LLM_BRAIN_LLM_MODEL", env.get("MODEL_NAME", "")),
            api_key=env.get("LLM_BRAIN_LLM_API_KEY", env.get("OPENAI_API_KEY", "")),
            reasoning_effort=env.get("LLM_BRAIN_LLM_REASONING_EFFORT", ""),
            timeout_seconds=_positive_int_env(
                env.get("LLM_BRAIN_BULK_SEMANTIC_TIMEOUT_SECONDS", ""),
                DEFAULT_BULK_SEMANTIC_TIMEOUT_SECONDS,
            ),
            max_tokens=_positive_int_env(
                env.get("LLM_BRAIN_BULK_SEMANTIC_MAX_TOKENS", ""),
                DEFAULT_BULK_SEMANTIC_MAX_TOKENS,
            ),
            fallback_models=tuple(
                item.strip()
                for item in env.get("LLM_BRAIN_LLM_FALLBACK_MODELS", "hy4-flash-free").split(",")
                if item.strip()
            ),
            max_streamed_request_bytes=_positive_int_env(
                env.get("LLM_BRAIN_BULK_SEMANTIC_MAX_REQUEST_BYTES", ""),
                DEFAULT_BULK_SEMANTIC_MAX_STREAMED_REQUEST_BYTES,
            ),
            disallow_redirects=disallow_redirects,
        )

    def extract(self, batch: list[BulkSemanticSessionInput]) -> BulkSemanticExtractionResult:
        last_error: Exception | None = None
        for model in (self._model, *self._fallback_models):
            try:
                return self._extract_with_model(batch, model)
            except ValueError as exc:
                # Empty completion or schema/parse rejection is model-specific;
                # retry only with an explicitly approved free fallback.
                if str(exc) == "bulk semantic extractor returned empty content":
                    last_error = exc
                    continue
                raise
        raise last_error or ValueError("bulk semantic extractor returned empty content")

    def _extract_with_model(
        self, batch: list[BulkSemanticSessionInput], model: str
    ) -> BulkSemanticExtractionResult:
        self.last_client_serialization = None
        body: dict[str, Any] = {
            "model": model,
            "temperature": 0,
            "max_tokens": self._max_tokens,
            "response_format": {
                "type": "json_schema",
                "json_schema": {
                    "name": "bulk_semantic_extraction",
                    "schema": _BULK_SEMANTIC_JSON_SCHEMA,
                },
            },
        }
        if self._reasoning_effort:
            body["reasoning_effort"] = self._reasoning_effort
        headers = {
            "Content-Type": "application/json",
            "User-Agent": "neurons-bulk-semantic/1.0",
            "x-opencode-session": "neurons-bulk-semantic",
        }
        if self._api_key:
            headers["Authorization"] = f"Bearer {self._api_key}"
        has_spooled = any(callable(getattr(item.text, "iter_pages", None)) for item in batch)
        if has_spooled:
            messages = _bulk_semantic_messages([
                SimpleNamespace(
                    session_key=item.session_key, episode=item.episode, text=""
                ) for item in batch
            ])
            body_with_messages = dict(body)
            body_with_messages["messages"] = messages
            request, evidence = _build_streamed_bulk_request(
                batch,
                body_with_messages,
                max_request_bytes=self._max_streamed_request_bytes,
            )
            self.last_client_serialization = {
                "evidence_scope": "client_serialized_only",
                "request_digest": request.digest,
                "request_bytes": request.byte_length,
                "max_request_bytes": self._max_streamed_request_bytes,
                "sessions": evidence,
            }
            try:
                raw = self._post_fn(
                    self._base_url + "/chat/completions",
                    headers=headers, body=request, timeout=self._timeout_seconds,
                )
            finally:
                request.close()
        else:
            body["messages"] = _bulk_semantic_messages(batch)
            encoded = json.dumps(body, ensure_ascii=True)
            encoded_bytes = encoded.encode("utf-8")
            if len(encoded_bytes) > self._max_streamed_request_bytes:
                raise BulkRequestLimitExceeded(
                    "bulk semantic request exceeds configured byte limit",
                    request_bytes=len(encoded_bytes),
                    max_request_bytes=self._max_streamed_request_bytes,
                )
            self.last_client_serialization = {
                "evidence_scope": "client_serialized_only",
                "request_digest": "sha256:" + hashlib.sha256(encoded_bytes).hexdigest(),
                "request_bytes": len(encoded_bytes),
                "max_request_bytes": self._max_streamed_request_bytes,
                "sessions": {
                    item.session_key: {
                        "text_digest": "sha256:" + hashlib.sha256(
                            str(item.text).encode("utf-8")
                        ).hexdigest(),
                        "text_bytes": len(str(item.text).encode("utf-8")),
                    } for item in batch
                },
            }
            raw = self._post_fn(
                self._base_url + "/chat/completions",
                headers=headers, body=encoded, timeout=self._timeout_seconds,
            )
        data = json.loads(raw)
        content = str(data["choices"][0]["message"]["content"] or "")
        if not content.strip():
            raise ValueError("bulk semantic extractor returned empty content")
        parsed = _loads_json_object(content)
        return parse_bulk_semantic_result(parsed)


def make_bulk_session_input(
    *,
    session_key: str,
    episode: OntologyEpisode,
    max_chars: int = DEFAULT_BULK_SEMANTIC_MAX_SESSION_CHARS,
) -> BulkSemanticSessionInput:
    text = compact_extraction_text(episode.extraction_text or "", max_chars=max_chars)
    if not text:
        text = compact_extraction_text(str(episode.payload.get("summary") or ""), max_chars=max_chars)
    return BulkSemanticSessionInput(session_key=session_key, episode=episode, text=text)


def compact_extraction_text(text: str, *, max_chars: int = DEFAULT_BULK_SEMANTIC_MAX_SESSION_CHARS) -> str:
    bounded = max(200, int(max_chars))
    normalized = "\n".join(line.strip() for line in str(text or "").splitlines() if line.strip())
    if len(normalized) <= bounded:
        return normalized
    marker = "\n[...]\n"
    half = max(1, (bounded - len(marker)) // 2)
    return normalized[:half].rstrip() + marker + normalized[-half:].lstrip()


def parse_bulk_semantic_result(value: Any) -> BulkSemanticExtractionResult:
    if not isinstance(value, dict):
        raise ValueError("bulk semantic response must be an object")
    sessions_raw = value.get("sessions")
    if not isinstance(sessions_raw, list):
        raise ValueError("bulk semantic response must contain sessions")
    sessions: list[BulkSemanticSessionResult] = []
    for raw_session in sessions_raw:
        if not isinstance(raw_session, dict):
            raise ValueError("bulk semantic session must be an object")
        session_key = _required_text(raw_session.get("session_key"), "session_key", max_chars=80)
        entities = tuple(_parse_entity(item) for item in _list_or_empty(raw_session.get("entities")))
        relations = tuple(_parse_relation(item) for item in _list_or_empty(raw_session.get("relations")))
        sessions.append(
            BulkSemanticSessionResult(
                session_key=session_key,
                entities=entities,
                relations=relations,
            )
        )
    return BulkSemanticExtractionResult(tuple(sessions))


def normalize_session_result(
    result: BulkSemanticSessionResult,
    *,
    allow_empty: bool = DEFAULT_BULK_SEMANTIC_ALLOW_EMPTY_SESSIONS,
) -> BulkSemanticSessionResult:
    entities_by_key: dict[str, BulkSemanticEntity] = {
        _entity_key(entity.name): entity
        for entity in result.entities
    }
    normalized_relations: list[BulkSemanticRelation] = []
    for relation in result.relations:
        for name in (relation.source, relation.target):
            key = _entity_key(name)
            if key not in entities_by_key:
                entities_by_key[key] = BulkSemanticEntity(name=name, type="Concept", summary="")
        normalized_relations.append(relation)
    if not allow_empty and not entities_by_key:
        raise ValueError("bulk semantic session produced no entities")
    return BulkSemanticSessionResult(
        session_key=result.session_key,
        entities=tuple(entities_by_key.values()),
        relations=tuple(normalized_relations),
    )


def _bulk_semantic_messages(batch: list[BulkSemanticSessionInput]) -> list[dict[str, str]]:
    sessions = [
        {
            "session_key": item.session_key,
            "provider": str(item.episode.payload.get("provider") or ""),
            "project_ref": "sha256:" + short_hash(str(item.episode.payload.get("project") or "")),
            "text": item.text,
        }
        for item in batch
    ]
    return [
        {
            "role": "system",
            "content": (
                "Extract a compact semantic graph from each session. "
                "Return only one minified JSON object. The first character must be { and the last must be }. "
                "Every input session must appear exactly once in sessions and must contain at least one entity. "
                "Entities should be concrete domain concepts, tools, systems, files, tasks, "
                "decisions, models, services, or incidents. Avoid generic entities such as user, "
                "assistant, session, conversation, or project unless they are the actual subject. "
                "Relations must connect extracted entities and include a short factual statement."
            ),
        },
        {
            "role": "user",
            "content": json.dumps({"sessions": sessions}, ensure_ascii=True, sort_keys=True),
        },
    ]


def _parse_entity(value: Any) -> BulkSemanticEntity:
    if not isinstance(value, dict):
        raise ValueError("bulk semantic entity must be an object")
    name = _required_text(
        value.get("name")
        or value.get("entity_name")
        or value.get("entity")
        or value.get("entity_text"),
        "entity.name",
        max_chars=200,
    )
    entity_type = _safe_text(value.get("type") or value.get("entity_type") or "Concept", max_chars=80)
    summary = _safe_text(value.get("summary") or value.get("description") or "", max_chars=500)
    return BulkSemanticEntity(name=name, type=entity_type or "Concept", summary=summary)


def _parse_relation(value: Any) -> BulkSemanticRelation:
    if not isinstance(value, dict):
        raise ValueError("bulk semantic relation must be an object")
    source = _required_text(
        value.get("source") or value.get("source_entity") or value.get("source_entity_name"),
        "relation.source",
        max_chars=200,
    )
    target = _required_text(
        value.get("target") or value.get("target_entity") or value.get("target_entity_name"),
        "relation.target",
        max_chars=200,
    )
    relation_type = _safe_text(value.get("type") or value.get("relation_type") or "related_to", max_chars=80)
    fact = _required_text(value.get("fact") or value.get("summary") or value.get("description"), "relation.fact")
    return BulkSemanticRelation(
        source=source,
        target=target,
        type=relation_type or "related_to",
        fact=fact,
    )


def _safe_text(value: Any, *, max_chars: int) -> str:
    raw = str(value or "")
    if PRIVATE_OUTPUT_RE.search(raw) or SECRET_ASSIGNMENT_RE.search(raw):
        raise ValueError("bulk semantic output contains private or raw content")
    text = public_safe_text(raw, max_chars=max_chars)
    if PRIVATE_OUTPUT_RE.search(text) or SECRET_ASSIGNMENT_RE.search(text):
        raise ValueError("bulk semantic output contains private or raw content")
    return text


def _required_text(value: Any, field: str, *, max_chars: int = 500) -> str:
    text = _safe_text(value, max_chars=max_chars).strip()
    if not text:
        raise ValueError(f"{field} is required")
    return text


def _list_or_empty(value: Any) -> list[Any]:
    return list(value) if isinstance(value, list) else []


def _entity_key(name: str) -> str:
    return " ".join(str(name or "").lower().split())


def _strip_code_fences(value: str) -> str:
    text = str(value or "").strip()
    if not text.startswith("```"):
        return text
    lines = text.splitlines()
    if lines and lines[0].startswith("```"):
        lines = lines[1:]
    if lines and lines[-1].strip() == "```":
        lines = lines[:-1]
    return "\n".join(lines).strip()


def _loads_json_object(value: str) -> Any:
    text = _strip_code_fences(value)
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        start = text.find("{")
        end = text.rfind("}")
        if start >= 0 and end > start:
            return json.loads(text[start : end + 1])
        raise


_ALLOWED_ENDPOINT_SCHEMES = frozenset({"http", "https"})
_BLOCKED_ENDPOINT_HOSTS = frozenset({"metadata.google.internal"})


def _endpoint_allowed_hosts(environ: dict[str, str] | None = None) -> frozenset[str]:
    env = environ if environ is not None else os.environ
    raw = env.get("LLM_BRAIN_ENDPOINT_ALLOWED_HOSTS", "")
    return frozenset(part.strip().lower() for part in raw.split(",") if part.strip())


def _is_blocked_endpoint_host(host: str) -> bool:
    candidate = host.strip().strip("[]").lower()
    if candidate in _BLOCKED_ENDPOINT_HOSTS:
        return True
    try:
        ip = ipaddress.ip_address(candidate)
    except ValueError:
        return False
    # link-local covers cloud metadata endpoints (169.254.0.0/16, fe80::/10),
    # the highest-value SSRF target for Authorization header / session-text leakage.
    return ip.is_link_local


def _validate_endpoint_url(url: str, *, allowed_hosts: frozenset[str] | None = None) -> None:
    """Allowlist the *_BASE_URL endpoint before POSTing session text + Authorization.

    Rejects non-http(s) schemes and cloud-metadata/link-local hosts to block SSRF.
    When LLM_BRAIN_ENDPOINT_ALLOWED_HOSTS is set, the host must additionally be in
    that explicit allowlist; loopback and internal service names pass by default.
    """
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme.lower() not in _ALLOWED_ENDPOINT_SCHEMES:
        raise ValueError("bulk semantic endpoint scheme is not allowed")
    host = parsed.hostname
    if not host:
        raise ValueError("bulk semantic endpoint host is missing")
    if _is_blocked_endpoint_host(host):
        raise ValueError("bulk semantic endpoint host is not allowed")
    allow = allowed_hosts if allowed_hosts is not None else _endpoint_allowed_hosts()
    if allow and host.lower() not in allow:
        raise ValueError("bulk semantic endpoint host is not in the allowlist")


class _FailClosedRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(
        self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str
    ) -> None:
        raise BulkRedirectRejected(
            f"bulk semantic endpoint redirect blocked (HTTP {code})", status_code=code
        )

    def http_error_302(self, req: Any, fp: Any, code: int, msg: str, headers: Any) -> Any:
        if fp is not None:
            try:
                fp.close()
            except Exception:
                pass
        raise BulkRedirectRejected(
            f"bulk semantic endpoint redirect blocked (HTTP {code})", status_code=code
        )

    http_error_301 = http_error_303 = http_error_307 = http_error_308 = http_error_302


def _urllib_post(
    url: str,
    *,
    headers: dict,
    body: Any,
    timeout: int,
    disallow_redirects: bool = False,
) -> str:
    _validate_endpoint_url(url)
    if hasattr(body, "iter_bytes"):
        headers = dict(headers)
        headers["Content-Length"] = str(body.byte_length)
        data = body.iter_bytes()
    else:
        data = body.encode("utf-8")
    request = urllib.request.Request(url, data=data, headers=headers, method="POST")
    if disallow_redirects:
        opener = urllib.request.build_opener(_FailClosedRedirectHandler())
        with opener.open(request, timeout=timeout) as response:  # noqa: S310 - scheme validated above
            return response.read().decode("utf-8")
    with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 - scheme validated above
        return response.read().decode("utf-8")


def _urllib_post_no_redirects(url: str, *, headers: dict, body: Any, timeout: int) -> str:
    return _urllib_post(url, headers=headers, body=body, timeout=timeout, disallow_redirects=True)


def _positive_int_env(value: str, default: int) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return default
    return parsed if parsed > 0 else default


_BULK_SEMANTIC_JSON_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["sessions"],
    "properties": {
        "sessions": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["session_key", "entities", "relations"],
                "properties": {
                    "session_key": {"type": "string"},
                    "entities": {
                        "type": "array",
                        "minItems": 1,
                        "items": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": ["name", "type", "summary"],
                            "properties": {
                                "name": {"type": "string"},
                                "type": {"type": "string"},
                                "summary": {"type": "string"},
                            },
                        },
                    },
                    "relations": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": ["source", "target", "type", "fact"],
                            "properties": {
                                "source": {"type": "string"},
                                "target": {"type": "string"},
                                "type": {"type": "string"},
                                "fact": {"type": "string"},
                            },
                        },
                    },
                },
            },
        }
    },
}
