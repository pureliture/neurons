"""관계 그래프 코퍼스의 원장 및 체크포인트 조회."""

SELECT_SESSIONS = """
    SELECT session_id_hash, project, provider, started_at, ended_at,
           source_status, source_locator_hash
    FROM transcript_sessions
    WHERE (%(project)s::text IS NULL OR project = %(project)s)
    ORDER BY project COLLATE "C", session_id_hash COLLATE "C"
    LIMIT %(limit)s
"""

SELECT_TURNS = """
    SELECT session_id_hash, turn_id_hash, turn_index, role, observed_at
    FROM transcript_turns
    WHERE session_id_hash = ANY(%s::text[])
    ORDER BY session_id_hash, turn_index, turn_id_hash
"""

SELECT_TOOL_EVENTS = """
    SELECT t.session_id_hash, e.turn_id_hash, e.tool_event_id_hash,
           e.event_index, e.tool_name, e.event_type
    FROM transcript_turns AS t
    JOIN transcript_tool_events AS e ON e.turn_id_hash = t.turn_id_hash
    WHERE t.session_id_hash = ANY(%s::text[])
    ORDER BY t.session_id_hash, e.event_index, t.turn_index,
             e.turn_id_hash, e.tool_event_id_hash
"""

SELECT_CHUNKS = """
    SELECT session_id_hash, provider, project, chunk_id, turn_start_index,
           turn_end_index, part_index, part_count, char_start, char_end
    FROM transcript_chunks
    WHERE project = %s AND provider = ANY(%s::text[])
      AND session_id_hash = ANY(%s::text[])
    ORDER BY session_id_hash, turn_start_index, turn_end_index, part_index, chunk_id
"""

SELECT_COMMITTED = """
    SELECT node_id, label
    FROM graph_nodes
    WHERE project = %s AND version_key = %s
      AND label IN ('RgSession', 'RgProject')
"""

LOCK_WRITER = "SELECT pg_try_advisory_lock(1929379410, 1) AS acquired"
