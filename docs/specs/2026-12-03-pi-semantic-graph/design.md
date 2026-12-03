# Pi semantic graph — prompt / work / response / tool evidence

Status: implementation branch `feat/pi-semantic-graph` (no production writes).

**Verification status: fixture-based read lane PASS (16/16 acceptance on both
resolver and `brain.query` backends; baseline fails). Live CouchDB readback, PG
commit, Neo4j promotion, and real Pi model extraction quality are UNVERIFIED.**
This document is the read-lane contract, not evidence of production completeness.

Scope: CouchDB-loaded sessions only. The retired Episodic/Graphiti graph is not
read or restored.

## Goal

A CouchDB session that was loaded successfully can be queried semantically for:

- the user prompt,
- agent work (tool calls, commands, edits),
- the agent response,
- tool results as **evidence of work/response**, never as an independently
  ranked result.

Facts (`PiFact`) and entities (`PiEntity`) remain the semantic text. Timeline
nodes provide chronology, provenance, and the prompt/work/response partition.
`tool_evidence_bundle` records become `PiEvent{role:"work"}` nodes.

## Source selection and exclusion

Feeder: `worker/lib/agent_knowledge/llm_brain_core/pi_compact/couchdb_feed.py`.

Selection reads `transcript_session` documents and resolves the active source
revision (falling back to the legacy unpinned revision). A session is eligible
only when:

1. `session_id_hash` is `sha256:<64hex>`;
2. `project`, `provider`, and `source_locator_hash` are present;
3. the document is not a revision-snapshot copy;
4. `source_status` is not one of `abandoned|failed|quarantined|rejected|retired|revoked`;
5. it is not in the caller's permanent-exclusion set (`--pi-excluded-hashes`);
6. the active revision resolves and has at least one `conversation_chunk`;
7. every chunk preserves the canonical `session_id_hash:` / `turn_start_index:`
   header block and role structure. The whole header block (`turn_part_index`,
   `turn_part_count`, `char_start`, `char_end`, optional `system_observed`) is
   consumed up to the first blank line. Split-turn continuation parts may omit
   the role line and are merged into the same turn; only the first part must
   carry a role. A chunk with only system metadata is `no_dialogue_turns`; any
   other malformed role structure is `role_structure_missing`;
8. the merged turns contain at least one `user` turn (`no_user_turn` otherwise);
9. tool evidence is optional by default. If bundles are absent or carry no
   `### <index> <category>/<outcome>` work block, the session is still selected
   for prompt/response, with `tool_evidence_state` `missing`/`body_missing` and a
   `work_unavailable` timeline gap. `--require-tool-evidence` restores the
   strict G1 behavior and excludes with `tool_evidence_missing` or
   `tool_evidence_body_missing`.

Roles are never guessed. The three exclusion reasons are reported separately so
an assistant-only/system-only session is not conflated with a malformed chunk.

Permanent exclusions are supplied by the caller because the transcript-migration
ledger owns that decision. The feeder reports counts only
(`selection.exclusion_reasons`), never raw ids or source text.

Ordering is deterministic `(project, session_id_hash)`. `FeedCursor` is a
base64url JSON pair and is emitted as `scheduler.next_cursor`. Re-running with
that cursor resumes after the last selected session.

## Feed / idempotency / provenance

`build_source_snapshot()` renders the existing canonical `pi_source_snapshot`
mapping. The window slicer and extractor are unchanged.

- `scanned_ordinal_start = first ordinal`,
  `scanned_ordinal_end = last ordinal + 1`, `total_raw_records = end - start`.
  Gaps inside the range are accounted as `intentionally_filtered_records`.
- `prefix_digest` is the canonical `next_prefix_digest` chain over the snapshot.
- Invalid or incomplete chunk structure produces a gap, never a commit cursor.
- Per-turn timestamps are used only when the chunk contains exactly one turn
  with a valid `observed_at_start`; otherwise `timestamp_quality=missing`.
  Source order is never invented as time.

Duplicate prevention:

- Event ids are content-addressed:
  `sha256("pi-event.v1|project|session_hash|role|ordinal|content_hash")`.
- `PiNeo4jStore.session_timeline_is_current(project, session_hash, source_hash)`
  short-circuits an unchanged revision.
- Re-staging the same revision upserts the same events; events absent from the
  new revision are marked `HISTORY`.
- Window leases, window ids, durable PG receipts, and operation ids already
  dedupe extraction.

Provenance carried end to end: `project`, `provider`, `session_id_hash`,
`source_hash`, `source_locator_hash`, `observed_at`/`timestamp_quality`,
`content_hash`, role, ordinal, and evidence locators.

## Graph schema (minimum)

Nodes:

| Label | Key | Properties |
|---|---|---|
| `PiSession` | `(project, session_id_hash)` | provider, source_hash, source_locator_hash, observed_at_start/end, source_lane=`couchdb`, status, first_seen_at, promoted_at |
| `PiEvent` | `(project, event_id)` | session_id_hash, provider, role (`prompt`/`work`/`response`), ordinal, observed_at, timestamp_quality, content_hash, work_kind, tool_name, outcome, command_summary, summary, search_text, fact_ids, fact_texts, status |
| `PiFact` / `PiEntity` / `PiSupport` | existing | unchanged, plus `PiSupport.session_id_hash`; `PiOperation` gains `provider`, `source_hash`, `source_locator_hash` |

Relations:

```cypher
(:PiSession)-[:HAS_EVENT]->(:PiEvent)
(:PiEvent)-[:NEXT]->(:PiEvent)          // prompt/response lane only
(:PiOperation)-[:IN_SESSION]->(:PiSession)  // implicit through session_id_hash
(:PiSupport)-[:SUPPORTS]->(:PiFact)     // existing
```

Prompt/response nodes never store transcript text. At promotion, their
`fact_ids` / `fact_texts` / `search_text` are filled from PG-committed facts
whose support `source_ordinal` equals the event ordinal, subject to
`PiSupport.active=true`, `disputed=false`, and fact currentness
`current|conflict`. Work nodes store the already-redacted tool summary only.

## Query / recall contract

Adapter: `PiNeo4jGraphMemoryAdapter`.

Session scope: `GraphFirstResolver.resolve(..., session_id_hash="sha256:...")`
and MCP `brain.resolve` accept an optional `session_id_hash`. The filter is
applied inside both Pi store queries and again to the final card list; cards
without session provenance are excluded when the filter is set. This is
query-mode scope; it is not an authority-card filter.

- `search_context(entity_types=["PiFact"])` → facts only.
- `search_context(entity_types=["PiTimelineEvent"])` → timeline only.
- no filter → both lanes.
- Fact supports are still batch-verified against PG; a PG failure returns
  `status=error` with no episodes.
- `get_episodes_by_ids` accepts `pi_event:<event_id>` ids.

Runtime wiring (`llm_brain_core/runtime_graph.py`):

- `LLM_BRAIN_PI_GRAPH_ENABLED=true` builds the adapter.
- Requires Neo4j (`LLM_BRAIN_NEO4J_URI`, `LLM_BRAIN_NEO4J_USER`,
  `LLM_BRAIN_NEO4J_PASSWORD`, optional `LLM_BRAIN_NEO4J_DATABASE`) and PG
  (`NEURON_LBRAIN_PGVECTOR_DSN` or `LLM_BRAIN_PGVECTOR_DSN`).
- Missing config: best effort → `UnavailableGraphMemoryAdapter` with
  `pi_graph_backend_unavailable`; required → static `RuntimeError`.
- Upserts return `failed`; this graph is derived/read-only.

`brain.query` response adds `session_graph_events` beside the existing
`session_graph` facts. `brain.resolve` / memory resolve surfaces both through
`GraphFirstResolver` derived cards.

Timeline card contract:

```json
{
  "memory_id": "pi_event:sha256:...",
  "card_type": "session_event",
  "title": "test shell",
  "summary": "3 failed",
  "currentness": "current",
  "content_hash": "sha256:...",
  "source": "session_graph",
  "authority_source": "derived_session_graph",
  "valid_from": "2026-01-01T00:00:00Z",
  "valid_to": "",
  "lifecycle_status": "derived",
  "project": "neurons",
  "session_id_hash": "sha256:...",
  "provider": "codex",
  "role": "work",
  "action_kind": "test",
  "typed_payload": {
    "event_id": "sha256:...",
    "project": "neurons",
    "session_id_hash": "sha256:...",
    "provider": "codex",
    "role": "work",
    "action_kind": "test",
    "ordinal": 1,
    "observed_at": "2026-01-01T00:05:00Z",
    "timestamp_quality": "exact_turn_ts",
    "content_hash": "sha256:...",
    "work_kind": "test",
    "tool_name": "shell",
    "outcome": "failed",
    "command_summary": "pytest -q",
    "fact_ids": ["sha256:..."],
    "fact_texts": ["Tests failed after the edit"]
  }
}
```

`action_kind` is `work_kind` for work events and falls back to `role` for
prompt/response events. PiFact cards additionally expose `project`,
`session_id_hash`, `provider`, and `source_hash`.

### PiFact vs timeline contract

`PiFact` is the semantic-fact lane: subject/predicate/object, fact text, time,
currentness, and support locators. It deliberately does **not** carry
`role`, `action_kind`, `call_ref`, or `outcome`; those are turn-envelope fields
owned by `PiTimelineEvent`. A query that requires prompt/work/response
separation or tool-call/outcome metadata must target the timeline lane.

This is an explicit contract decision, not a silent gap. The validation set
records five PiFact queries (`q_user_prompt_neurons`, `q_agent_actions_neurons`,
`q_tool_result_neurons`, `q_final_response_neurons`, `q_tool_failure_ops`) as
non-acceptance gaps; their timeline equivalents pass.

## CLI

```bash
neuron-knowledge couchdb-graph-project \
  --ledger /path/ledger \
  --pi-couchdb \
  --pi-limit 100 \
  --pi-cursor "<previous scheduler.next_cursor>" \
  --pi-excluded-hashes /path/permanent-exclusions.txt \
  --pi-session-hash "sha256:..." \
  --run-id "pilot-2026-12-03" \
  --couchdb-url "$COUCHDB_URL" --couchdb-db transcript_source

# Read-only selector: no model, PG, Neo4j, or CouchDB write.
neuron-knowledge couchdb-graph-project \
  --ledger /path/ledger --pi-couchdb --dry-run-select \
  --pi-session-hash "sha256:..." --run-id "pilot-select-1" \
  --couchdb-url "$COUCHDB_URL" --couchdb-db transcript_source
```

No `--pi-couchdb` → the legacy JSONL / delivery-state-DB Pi lane is unchanged.
The CouchDB report carries `selection`, `scheduler.next_cursor`, and
`pi.timeline` counts/gaps.

## Verification contract

- Fixture harness: `neurons-pi-semantic-graph-tests/worker/tests/pi_semantic_graph_harness.py`
  against this revision: `overall=PASS`, acceptance `16/16`, gap `4` (all gap
  cases also pass) on both `resolver` and `brain_query` backends.
- Baseline `origin/main`: fails the acceptance set.
- Implementation contract test: `14 passed`.
- **Live CouchDB finding**: target `001d3a…` parses as 2 user / 7 assistant
  turns; its 9 tool-evidence documents are metadata-only, so the default
  selection keeps it with `tool_evidence_state=body_missing` and
  `work_unavailable`. Work events require repaired/ingested bundle bodies.
- **Repair feasibility**: `migration_cli --tool-evidence` re-parses provider
  source roots (`extract_tool_evidence`) and can rebuild bundle bodies when the
  raw source files still exist. It does not reconstruct from conversation
  chunks. Its `--dry-run` uses an in-memory store; any live repair is a
  production write and needs separate approval.
- **Not verified**: live CouchDB readback, PG `pi_window_operations` commit,
  Neo4j promotion, real model extraction quality. Do not treat fixture PASS as
  production readiness.

## Turn identity and `NEXT`

- Prompt/response identity is `(session_id_hash, source_ordinal)`. Conversation
  chunks carry `turn_start_index`; split-turn chunks carry
  `turn_part_index`/`turn_part_count` (top-level `part_index`/`part_count` is
  also accepted). The feeder consumes the full header block and merges split
  parts before assigning ordinals.
- Tool evidence bundles carry `evidence_index_start`/`evidence_index_end` and a
  bundle-level observed interval. They do **not** carry a turn index or a
  provider call id.
- Therefore `NEXT` is emitted only between consecutive prompt/response events.
  Work events are attached with `HAS_EVENT` and expose a stable `call_ref`
  (currently the work event id); no cross-lane order is invented.
- If a future ingest supplies a real turn index/call id for tool evidence, it
  must be added to the source contract before `NEXT` can span prompt → work →
  response.

## `role_structure_missing` runbook

The feeder excludes a session when a `conversation_chunk` body does not contain
the canonical `session_id_hash:` / `turn_start_index:` / `role:` structure. It
never infers roles from alternating text or source order. Leading
`system_observed:` blocks are explicit metadata and are skipped; a chunk with
only that metadata is `no_dialogue_turns`, while an assistant-only session is
`no_user_turn`. Sessions without tool evidence are `tool_evidence_missing`.

Diagnosis (read-only):

1. Run `--dry-run-select` with the target project/allowlist.
2. Read `selection.exclusion_reasons` and distinguish `role_structure_missing`,
   `no_dialogue_turns`, `no_user_turn`, and `tool_evidence_missing`.
3. For one excluded session, inspect only the redacted `transcript_session` and
   `conversation_chunk` documents: `source_status`, `provider`,
   `turn_start_index`, and whether the body begins with a `user:` or
   `assistant:` line.
4. Determine the ingest path that wrote the chunk (historical import vs live
   `piSourceStream`).

Repair options, in order:

- Re-import from the provider source through the canonical parser
  (`historical_import` / live ingress), which rebuilds role-bearing chunks.
- Add a structured turn ledger at ingest time (ordinal, role, length, content
  hash, no text) and teach the feeder to prefer it. This is an ingest change,
  not a feeder guess.
- If neither is possible, leave the session excluded and report it. Do not
  reconstruct roles heuristically.

Data needed to close this: one redacted sample document pair from a live
excluded session plus its ingest path/provider. The Atlas live audit provides
that input; until then this is a known, fail-closed gap.

## Live audit finding (2026-12-03)

Read-only CouchDB audit of session `sha256:001d3a1d…` (project
`workspace-stocks`):

- 5 conversation chunks parse successfully after the header/split-part fix:
  2 merged `user` turns and 7 `assistant` turns. The three 1/3, 2/3, 3/3 parts
  are one turn and are not triple-counted.
- 9 `tool_evidence_bundle:…:p001…p009` documents exist, but each contains only
  `_id`, `_rev`, `doc_type`, `project`, `provider`, `session_id_hash` — **no
  body**. They are placeholders, so they cannot produce work events.
- Result: the session is now classified `tool_evidence_body_missing`, not
  `role_structure_missing`. `prompt>0` and `response>0` are achievable; `work>0`
  requires tool-evidence bodies to be ingested or repaired.

## Repair validation: real Codex source (2026-12-03)

Read-only dry-run on the latest local Codex session
`rollout-2026-12-03T08-53-40-…jsonl`:

- The file contains 54 `custom_tool_call` `exec` records and matching
  `custom_tool_call_output` records. `custom_tool_call` stores the command in
  `input` (not `arguments`), and the tool name is `exec`.
- Parser fixes: treat `exec` as a shell tool and read `custom_tool_call.input`.
- `extract_tool_evidence` now returns **5** records (`test_result`, `live_proof`).
- In-memory migration + tool-evidence dry-run for session `09716e…`:
  - tool evidence: `requested_sessions=1`, `missing_sessions=[]`, **bundles=5**
  - feed: **1 selected**, project `atlas`
  - timeline: **prompt 7 / work 5 / response 19**, gaps `[]`
- This session is **not present in the live CouchDB**. Making it a live
  work-lane proof requires importing it (production write, separate approval).
- The older target `001d3a…` remains `source_unavailable` for repair; its
  provider source is absent on this host.

## v2 document support (live)

CouchDB `conversation_chunk` documents may be
`agent_knowledge_document.v2`: YAML front matter plus a `## Transcript`
section carrying raw Codex JSONL records. The feeder detects this schema and:

- parses `response_item` / `message` records into user/assistant turns;
- parses `custom_tool_call`/`function_call` and their outputs into source
  `work` events (call_ref, tool name, command, outcome, bounded summary);
- assigns unique ordinals across chunk parts (v2 `part_index` is a chunk
  partition, not a turn partition), so parts are not double-counted;
- uses these source work events when no tool-evidence bundle body exists.

Live read-only check (project `atlas`, session `09716e…`, 59 v2 chunks):
**prompt 27 / work 154 / response 67**, gaps `[]`. No CouchDB write was made.

Scoped repair (`migration_cli --dry-run --tool-evidence --provider codex
--session-id-hash <hash>`) now filters Codex source files by a bounded
`session_meta` peek and ignores unrelated parse failures; for the local
`09716e…` source it plans **5 bundles**, `errors=0`.

## Non-goals / known limits

- No legacy Episodic graph restore.
- No production write, live import, or merge in this branch.
- PiFact does not expose turn-envelope fields by design (see above).
- Chunks that lost canonical role structure are excluded; roles are never guessed.
- Live CouchDB/PG/Neo4j/model quality is unverified in this revision.
- A chunk whose role structure was lost at ingest is excluded, not guessed.
- Timeline `NEXT` is omitted across prompt→work because tool evidence has no
  reliable turn ordinal; `HAS_EVENT` and ordered `ordinal` remain authoritative.
- Event fact attachment relies on commit-time promotion (PG commit precedes
  Neo4j promotion) and excludes inactive/disputed supports; it does not make a
  second PG round trip per event.
