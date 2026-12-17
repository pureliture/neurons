from __future__ import annotations

import os
from collections.abc import Iterable, Mapping
from typing import Any

from .context_builder import project_from_brain_id
from .graph import (
    GraphMemoryAdapter,
    GraphProjectionWriteAdapter,
    NullGraphMemoryAdapter,
    UnavailableGraphMemoryAdapter,
)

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
_GRAPH_BACKEND_ENV = "LLM_BRAIN_GRAPH_BACKEND"
_GRAPH_STORE_ENV = "LLM_BRAIN_GRAPH_STORE"
_GRAPH_STORE_PG = "pg"
_GRAPH_STORE_NEO4J = "neo4j"
_PI_GRAPH_ENV = "LLM_BRAIN_PI_GRAPH_ENABLED"
_PI_GRAPH_PROJECTS_ENV = "LLM_BRAIN_PI_GRAPH_PROJECTS"
_PI_ALLOWLIST_WILDCARD_CHARS = frozenset("*?[]")
_PI_DSN_ENV_NAMES = ("NEURON_LBRAIN_PGVECTOR_DSN", "LLM_BRAIN_PGVECTOR_DSN")
_PI_NEO4J_URI_ENV_NAMES = ("LLM_BRAIN_NEO4J_URI", "NEO4J_URI")


def graph_pg_dsn_from_env(env: Mapping[str, str]) -> str:
    """First nonblank PG DSN; NEURON takes precedence over the legacy name."""
    for name in _PI_DSN_ENV_NAMES:
        candidate = str(env.get(name) or "").strip()
        if candidate:
            return candidate
    return ""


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
    if backend:
        if require:
            raise RuntimeError(GRAPH_BACKEND_UNSUPPORTED_MESSAGE)
        return UnavailableGraphMemoryAdapter(GRAPH_BACKEND_UNSUPPORTED_REASON)
    if require:
        raise RuntimeError(GRAPH_BACKEND_UNAVAILABLE_MESSAGE)
    return UnavailableGraphMemoryAdapter(GRAPH_BACKEND_UNAVAILABLE_REASON)


def pi_graph_store_from_env(environ: Mapping[str, str] | None = None) -> str:
    """Normalize the explicit graph-store selector; unset means Neo4j rollback."""

    env = os.environ if environ is None else environ
    return str(env.get(_GRAPH_STORE_ENV) or "").strip().lower()


def build_pi_write_store_from_env(
    environ: Mapping[str, str] | None = None,
    *,
    dsn: str = "",
    read_allowlist: Iterable[str] | None = None,
) -> Any:
    """Build the Pi pipeline write store selected by ``LLM_BRAIN_GRAPH_STORE``.

    Unset/``neo4j`` keeps the existing store as the rollback path. ``pg``
    routes all graph writes through ``PgPiStore``/``PgGraphStore``; missing DSN
    or an unknown selector fails closed without opening either backend.
    """

    env = os.environ if environ is None else environ
    selected = pi_graph_store_from_env(env)
    if selected in ("", _GRAPH_STORE_NEO4J):
        from .pi_compact.neo4j_store import PiNeo4jStore

        uri = next(
            (str(env.get(name, "")).strip() for name in _PI_NEO4J_URI_ENV_NAMES if env.get(name)),
            "",
        )
        if not uri:
            raise RuntimeError(PI_GRAPH_UNAVAILABLE_MESSAGE)
        return PiNeo4jStore(
            uri=uri,
            user=str(env.get("LLM_BRAIN_NEO4J_USER", "neo4j") or "neo4j"),
            password=str(env.get("LLM_BRAIN_NEO4J_PASSWORD", "") or ""),
            database=str(env.get("LLM_BRAIN_NEO4J_DATABASE", "") or "") or None,
            read_allowlist=read_allowlist,
        )
    if selected != _GRAPH_STORE_PG:
        raise RuntimeError(GRAPH_BACKEND_UNSUPPORTED_MESSAGE)
    pg_dsn = str(dsn or "").strip() or graph_pg_dsn_from_env(env)
    if not pg_dsn:
        raise RuntimeError(GRAPH_BACKEND_UNAVAILABLE_MESSAGE)
    from ..postgres_store.pg_graph_store import PgGraphStore
    from .pi_compact.pg_pi_store import PgPiStore

    return PgPiStore(graph=PgGraphStore(dsn=pg_dsn), read_allowlist=read_allowlist)


def build_graph_projection_adapter_from_env(
    environ: Mapping[str, str] | None = None,
    *,
    enable_flag: bool | None = None,
    required_flag: bool = False,
) -> GraphProjectionWriteAdapter:
    """Build the write-only projection adapter selected by LLM_BRAIN_GRAPH_STORE.

    Disabled stays Null; required + explicit false is invalid. ``pg`` wins over
    Pi enablement and is created lazily from the first configured PG DSN.
    Unset/neo4j delegates to the unchanged read factory; missing DSN, failed
    initialization, and unknown selectors fail closed with static reasons.
    """
    require = bool(required_flag)
    if require and enable_flag is False:
        raise ValueError("graph is required but not enabled")

    env = os.environ if environ is None else environ
    store = str(env.get(_GRAPH_STORE_ENV) or "").strip().lower()
    if store in ("", _GRAPH_STORE_NEO4J):
        return build_graph_adapter_from_env(
            env,
            enable_flag=enable_flag,
            required_flag=require,
        )

    should_enable = require or (
        graph_env_enabled(env) if enable_flag is None else bool(enable_flag)
    )
    if not should_enable:
        return NullGraphMemoryAdapter()

    if store != _GRAPH_STORE_PG:
        if require:
            raise RuntimeError(GRAPH_BACKEND_UNSUPPORTED_MESSAGE)
        return UnavailableGraphMemoryAdapter(GRAPH_BACKEND_UNSUPPORTED_REASON)

    dsn = graph_pg_dsn_from_env(env)
    if not dsn:
        if require:
            raise RuntimeError(GRAPH_BACKEND_UNAVAILABLE_MESSAGE)
        return UnavailableGraphMemoryAdapter(GRAPH_BACKEND_UNAVAILABLE_REASON)

    try:
        from ..postgres_store.pg_graph_store import PgGraphStore

        return PgGraphStore(dsn=dsn)
    except Exception:
        if require:
            raise RuntimeError(GRAPH_BACKEND_UNAVAILABLE_MESSAGE) from None
        return UnavailableGraphMemoryAdapter(GRAPH_BACKEND_UNAVAILABLE_REASON)
