"""격리된 Devin Stop 한 건을 drain하고 실제 테스트 CouchDB에서 같은 청크를 다시 읽는다."""

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from http.server import ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from time import monotonic

from agent_knowledge.couchdb_source.couchdb_http_store import CouchDBHttpSourceStore, basic_auth_header
from agent_knowledge.couchdb_source.document_model import conversation_chunk_doc_id
from agent_knowledge.rag_ingress.couchdb_delivery_backend import CouchDBDeliveryBackend
from agent_knowledge.rag_ingress.delivery_executor import DeliveryExecutor
from agent_knowledge.rag_ingress.server_runtime import build_handler, build_runtime
from agent_knowledge.rag_ingress.state_db import RAGIngressStateDB
from agent_knowledge.rag_ingress.state_sink import StateDBIngressSink


PROJECT = "devin-phase1-smoke"
TEST_COUCH = "http://127.0.0.1:25984"


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def verify(executable, run_dir, marker):
    require(re.fullmatch(r"DEVINSMOKE[a-f0-9]{12}", marker), "invalid_marker")
    spool = run_dir / "spool"
    sessions = run_dir / "sessions"
    db_file = sessions / "cli" / "sessions.db"
    require(db_file.is_file() and not db_file.is_symlink(), "missing_test_sessions")
    require(db_file.resolve() != (Path.home() / ".local/share/devin/cli/sessions.db").resolve(), "not_isolated")
    pending = list((spool / "pending").glob("*.json"))
    require(len(pending) == 1, "expected_one_stop")
    request = json.loads(pending[0].read_bytes())
    require(request["provider"] == "devin" and request["project"] == PROJECT, "wrong_capture")
    require(request["source_locator"]["runtime_handle"] == str(db_file), "wrong_source")

    # CouchDB 인증은 서버 측에만 둔다. 자식 drain에는 staging DB 설정도 전달하지 않는다.
    auth = basic_auth_header(user="neurons_test", password=os.environ["ISO_COUCHDB_PASSWORD"])
    os.environ["no_proxy"] = os.environ["NO_PROXY"] = "127.0.0.1"
    db = "devin_phase1_" + marker[-12:]
    couch = CouchDBHttpSourceStore(
        base_url=TEST_COUCH, db=db, auth_header=auth, request_timeout_seconds=4,
        deadline_monotonic=monotonic() + 90,
    )
    child_env = {key: os.environ[key] for key in ("PATH", "HOME", "TMPDIR") if key in os.environ}
    child_env.update(DEVIN_SESSIONS_DIR=str(sessions), NO_PROXY="127.0.0.1", no_proxy="127.0.0.1")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        runtime = build_runtime(event_spool=root / "events", job_queue=root / "queue")
        with ThreadingHTTPServer(("127.0.0.1", 0), build_handler(runtime)) as httpd:
            thread = Thread(target=httpd.serve_forever, daemon=True)
            thread.start()
            try:
                result = subprocess.run(
                    [str(executable), "transcript-drain", "--once", "--capture-spool", str(spool),
                     "--ingress-url", f"http://127.0.0.1:{httpd.server_port}", "--max-items", "1"],
                    env=child_env, capture_output=True, timeout=45, check=True,
                )
            finally:
                httpd.shutdown()
                thread.join()
        report = json.loads(result.stdout)
        require(report["queued_count"] == report["queued_part_count"] == 1, "not_queued")
        require(runtime.job_queue.depth_counts()["pending"] == 1, "wrong_job_count")
        item = runtime.job_queue.claim_next()
        payload = json.loads(item.read_bytes())
        doc = payload["payload"]["document"]
        meta = doc["metadata"]
        body = f"user: Reply with exactly: {marker}\nassistant: {marker}"
        require(doc["body"].partition("## Transcript\n")[2].strip() == body, "unexpected_turns")
        require(payload["source"].get("provider") == meta.get("provider") == "devin", "wrong_provider")
        require(meta["session_id_hash"] == request["session_id_hash"] and meta["project"] == PROJECT, "wrong_session")
        doc_key = conversation_chunk_doc_id(meta["session_id_hash"], meta["chunk_id"])

        couch.ensure_database()
        require(couch.get(doc_key) is None, "chunk_preexists")
        state = RAGIngressStateDB(root / "state.sqlite")
        job = StateDBIngressSink(state_db=state).enqueue_payload(payload)
        executor = DeliveryExecutor(state_db=state, backend=CouchDBDeliveryBackend(state_db=state, store=couch),
                                    lease_owner=PROJECT)
        require(executor.execute_once(job["job_id"], max_attempts=1) == "succeeded", "delivery_failed")
        stored = couch.get(doc_key)
        require(stored and stored["doc_type"] == "conversation_chunk", "missing_chunk")
        require(stored["provider"] == "devin" and stored["project"] == PROJECT, "wrong_stored_provider")
        require(stored["session_id_hash"] == meta["session_id_hash"], "wrong_stored_session")
        require(stored["body"].partition("## Transcript\n")[2].strip() == body, "readback_mismatch")
        runtime.job_queue.ack(item)
        # 후속 단건 검증은 전체 DB 검색 없이 같은 키로만 확인한다.
        receipt = {"session_id_hash": meta["session_id_hash"], "chunk_id": meta["chunk_id"],
                   "wire_sha256": hashlib.sha256(json.dumps(payload, sort_keys=True,
                                                            separators=(",", ":")).encode()).hexdigest(),
                   "marker": marker}
        fd = os.open(run_dir / "stage-verified.json", os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        with os.fdopen(fd, "w") as out:
            json.dump(receipt, out)
    return {"test_couchdb": True, "http_enqueue": True, "absent_before_delivery": True,
            "worker_delivery": "succeeded", "readback_provider": "devin", "both_turns_match": True}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dendrite", required=True, type=Path)
    parser.add_argument("--run-dir", required=True, type=Path)
    parser.add_argument("--marker", required=True)
    args = parser.parse_args()
    try:
        print(json.dumps(verify(args.dendrite.resolve(), args.run_dir.resolve(), args.marker)))
    except Exception as exc:
        # DB 예외에는 문서 키나 경로가 포함될 수 있으므로 계약 오류 코드만 공개한다.
        reason = str(exc) if type(exc) is ValueError and re.fullmatch("[a-z_]+", str(exc)) else type(exc).__name__
        print(json.dumps({"test_couchdb": False, "error": reason}))
        sys.exit(1)
