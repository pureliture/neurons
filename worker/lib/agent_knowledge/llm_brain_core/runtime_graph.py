from __future__ import annotations

import os
from collections.abc import Iterable, Mapping

from .context_builder import project_from_brain_id
from .graph import GraphMemoryAdapter, NullGraphMemoryAdapter, UnavailableGraphMemoryAdapter

_TRUTHY = {"1", "true", "yes", "on"}

# No generic graph backend is active unless explicitly selected. `required`
# fails here, before any write or outbox claim; best-effort enable reports a
# real failure instead of fabricating a successful graph projection.
GRAPH_BACKEND_UNAVAILABLE_MESSAGE = (
    "graph backend is not configured; graph projection cannot be performed"
)
GRAPH_BACKEND_UNAVAILABLE_REASON = "graph_backend_unavailable"
PI_GRAPH_UNAVAILABLE_MESSAGE = (
    "Pi graph backend is not configured; Pi semantic recall is unavailable"
)
PI_GRAPH_UNAVAILABLE_REASON = "pi_graph_backend_unavailable"
GRAPH_BACKEND_UNSUPPORTED_MESSAGE = (
    "graph backend is unsupported; graph projection cannot be performed"
)
GRAPH_BACKEND_UNSUPPORTED_REASON = "graph_backend_unsupported"
DETERMINISTIC_GRAPH_BACKEND = "deterministic_neo4j"
DETERMINISTIC_GRAPH_UNAVAILABLE_MESSAGE = (
    "deterministic Neo4j graph backend is not configured or reachable; "
    "graph projection cannot be performed"
)
DETERMINISTIC_GRAPH_CONFIG_MISSING_REASON = "deterministic_graph_config_missing"
DETERMINISTIC_GRAPH_UNAVAILABLE_REASON = "deterministic_graph_unavailable"
_GRAPH_BACKEND_ENV = "LLM_BRAIN_GRAPH_BACKEND"
_DETERMINISTIC_BACKEND_NAMES = {DETERMINISTIC_GRAPH_BACKEND, "neo4j_deterministic"}
_PI_GRAPH_ENV = "LLM_BRAIN_PI_GRAPH_ENABLED"
_PI_GRAPH_PROJECTS_ENV = "LLM_BRAIN_PI_GRAPH_PROJECTS"
_PI_ALLOWLIST_WILDCARD_CHARS = frozenset("*?[]")
_PI_DSN_ENV_NAMES = ("NEURON_LBRAIN_PGVECTOR_DSN", "LLM_BRAIN_PGVECTOR_DSN")
_PI_NEO4J_URI_ENV_NAMES = ("LLM_BRAIN_NEO4J_URI", "NEO4J_URI")


def graph_env_enabled(environ: Mapping[str, str] | None = None) -> bool:
    env = os.environ if environ is None else environ
    return str(env.get("LLM_BRAIN_GRAPH_ENABLED", "")).lower() in _TRUTHY


def pi_graph_env_enabled(environ: Mapping[str, str] | None = None) -> bool:
    env = os.environ if environ is None else environ
    return str(env.get(_PI_GRAPH_ENV, "")).lower() in _TRUTHY


def normalize_pi_read_allowlist(projects: Iterable[str] | None) -> frozenset[str]:
    """Validate and normalize an exact per-project Pi read allowlist.

    Empty/None defaults to deny-all; wildcards and malformed entries fail
    closed with static messages so no allowlist or project value leaks.
    """

    if projects is None:
        return frozenset()
    if isinstance(projects, (str, bytes)):
        raise TypeError("pi read allowlist must be a collection of project strings")
    result: set[str] = set()
    for item in projects:
        if not isinstance(item, str):
            raise TypeError("pi read allowlist entries must be strings")
        trimmed = item.strip()
        if not trimmed:
            continue
        if any(ch in _PI_ALLOWLIST_WILDCARD_CHARS for ch in trimmed):
            raise ValueError("pi read allowlist must not contain wildcards")
        if any(ch.isspace() for ch in trimmed):
            raise ValueError("pi read allowlist entry is invalid")
        if "/" in trimmed and trimmed.strip("/") == "project":
            raise ValueError("pi read allowlist entry is invalid")
        normalized = project_from_brain_id(trimmed)
        if (
            not normalized
            or "/" in normalized
            or any(ch in _PI_ALLOWLIST_WILDCARD_CHARS for ch in normalized)
            or any(ch.isspace() for ch in normalized)
        ):
            raise ValueError("pi read allowlist entry is invalid")
        result.add(normalized)
    return frozenset(result)


def parse_pi_graph_project_allowlist(raw: str | None) -> frozenset[str]:
    """Parse a comma-separated exact project allowlist without wildcards."""

    if raw is None:
        return frozenset()
    return normalize_pi_read_allowlist(str(raw).split(","))


def pi_graph_project_allowlist(environ: Mapping[str, str] | None = None) -> frozenset[str]:
    env = os.environ if environ is None else environ
    return parse_pi_graph_project_allowlist(env.get(_PI_GRAPH_PROJECTS_ENV))


def _build_pi_graph_adapter(env: Mapping[str, str]) -> GraphMemoryAdapter:
    """Build the derived Pi graph adapter; failure is static and public-safe."""

    allowlist = pi_graph_project_allowlist(env)
    if not allowlist:
        return UnavailableGraphMemoryAdapter(PI_GRAPH_UNAVAILABLE_REASON)
    uri = next(
        (str(env.get(name, "")).strip() for name in _PI_NEO4J_URI_ENV_NAMES if env.get(name)),
        "",
    )
    dsn = next(
        (str(env.get(name, "")).strip() for name in _PI_DSN_ENV_NAMES if env.get(name)),
        "",
    )
    if not uri or not dsn:
        return UnavailableGraphMemoryAdapter(PI_GRAPH_UNAVAILABLE_REASON)
    try:
        from ..postgres_store.pgvector_store import PgVectorStore
        from .pi_compact.adapter import PiNeo4jGraphMemoryAdapter
        from .pi_compact.neo4j_store import PiNeo4jStore

        store = PiNeo4jStore(
            uri=uri,
            user=str(env.get("LLM_BRAIN_NEO4J_USER", "neo4j") or "neo4j"),
            password=str(env.get("LLM_BRAIN_NEO4J_PASSWORD", "") or ""),
            database=str(env.get("LLM_BRAIN_NEO4J_DATABASE", "") or "") or None,
            read_allowlist=allowlist,
        )
        pg = PgVectorStore(dsn=dsn)
        return PiNeo4jGraphMemoryAdapter(store=store, pg=pg, read_allowlist=allowlist)
    except Exception:
        return UnavailableGraphMemoryAdapter(PI_GRAPH_UNAVAILABLE_REASON)


def build_graph_adapter_from_env(
    environ: Mapping[str, str] | None = None,
    *,
    enable_flag: bool | None = None,
    required_flag: bool = False,
    enabled: bool | None = None,
    required: bool = False,
) -> GraphMemoryAdapter:
    """One shared enable/required policy for the surviving graph CLI consumers.

    - disabled (default or explicit): ``NullGraphMemoryAdapter``; upsert returns
      ``skipped_disabled`` and the projection ledger records no success.
    - best-effort enable (flag or env): ``UnavailableGraphMemoryAdapter``;
      upsert returns ``failed`` and no success is written to the ledger.
    - required: fail fast with a static safety message before any write/claim.
      ``required`` implies enabled; required + explicit disabled is invalid.
    """
    enable = enable_flag if enable_flag is not None else enabled
    require = bool(required_flag or required)

    if require and enable is False:
        raise ValueError("graph is required but not enabled")

    env = os.environ if environ is None else environ
    if enable is False and not require:
        return NullGraphMemoryAdapter()
    pi_enabled = pi_graph_env_enabled(env)
    if pi_enabled:
        adapter = _build_pi_graph_adapter(env)
        if not isinstance(adapter, UnavailableGraphMemoryAdapter):
            return adapter
        if require:
            raise RuntimeError(PI_GRAPH_UNAVAILABLE_MESSAGE)
        return adapter

    should_enable = require or (graph_env_enabled(env) if enable is None else bool(enable))
    if not should_enable:
        return NullGraphMemoryAdapter()

    backend = str(env.get(_GRAPH_BACKEND_ENV) or "").strip().lower()
    if backend in _DETERMINISTIC_BACKEND_NAMES:
        adapter = _build_deterministic_graph_adapter(env)
        if not isinstance(adapter, UnavailableGraphMemoryAdapter):
            return adapter
        if require:
            raise RuntimeError(DETERMINISTIC_GRAPH_UNAVAILABLE_MESSAGE)
        return adapter
    if backend:
        if require:
            raise RuntimeError(GRAPH_BACKEND_UNSUPPORTED_MESSAGE)
        return UnavailableGraphMemoryAdapter(GRAPH_BACKEND_UNSUPPORTED_REASON)
    if require:
        raise RuntimeError(GRAPH_BACKEND_UNAVAILABLE_MESSAGE)
    return UnavailableGraphMemoryAdapter(GRAPH_BACKEND_UNAVAILABLE_REASON)


def _build_deterministic_graph_adapter(env: Mapping[str, str]) -> GraphMemoryAdapter:
    uri = next(
        (str(env.get(name, "")).strip() for name in _PI_NEO4J_URI_ENV_NAMES if env.get(name)),
        "",
    )
    if not uri:
        return UnavailableGraphMemoryAdapter(DETERMINISTIC_GRAPH_CONFIG_MISSING_REASON)
    adapter = None
    try:
        from .deterministic_neo4j_graph import DeterministicNeo4jGraphMemoryAdapter

        adapter = DeterministicNeo4jGraphMemoryAdapter(
            uri=uri,
            user=str(env.get("LLM_BRAIN_NEO4J_USER", "neo4j") or "neo4j"),
            password=str(env.get("LLM_BRAIN_NEO4J_PASSWORD", "") or ""),
            database=str(env.get("LLM_BRAIN_NEO4J_DATABASE", "") or ""),
            auth_disabled=str(env.get("LLM_BRAIN_NEO4J_AUTH_DISABLED", "")).lower() in _TRUTHY,
            default_group_id=str(env.get("LLM_BRAIN_GRAPH_GROUP_ID") or ""),
        )
        adapter.probe_connectivity()
        return adapter
    except Exception:
        if adapter is not None:
            try:
                adapter.close()
            except Exception:
                pass
        return UnavailableGraphMemoryAdapter(DETERMINISTIC_GRAPH_UNAVAILABLE_REASON)
