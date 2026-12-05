# Isolated single-VM test stack

합성 데이터 전용 격리 스택이다. CouchDB, PostgreSQL/pgvector, Neo4j, Ollama를
loopback 전용 port로 띄운다. 운영 cluster, `neurons-ops`, 실제 데이터와는 연결하지 않는다.

```bash
export ISO_COUCHDB_PASSWORD=... ISO_COUCHDB_SECRET=... ISO_PG_PASSWORD=... ISO_NEO4J_PASSWORD=...
docker compose -f deploy/isolated-vm/compose.yaml up -d --wait
# worker/tests/test_pg_authority_e2e.py 용 no-auth Neo4j (tmpfs, 일회용)
docker compose -f deploy/isolated-vm/compose.yaml --profile e2e up -d --wait neo4j-e2e
```

- 기본 port: CouchDB 25984, PostgreSQL 25432, Neo4j 27474/27687, Neo4j(e2e) 27688, Ollama 21434
- 모든 port는 `127.0.0.1`에만 bind된다. `ISO_*_PORT`로 바꿀 수 있다.
- live-gated worker 테스트: `LBRAIN_TEST_PG_DSN`, `LBRAIN_TEST_NEO4J_URI=bolt://127.0.0.1:27688`
- 로컬 embedding은 `worker/README.md`의 Model2Vec 절차를 따른다. 외부 LLM API는 사용하지 않는다.

## Devin CLI 청크 저장 검증

`verify_devin_capture.py`는 격리된 테스트에서만 사용한다. 실제 `dendrite` CLI로
loopback HTTP ingress에 보내고 `neurons`의 state DB와 `DeliveryExecutor`를 거쳐
실제 CouchDB에서 같은 `conversation_chunk`를 GET한다. 운영 Java/NATS 경로를
검증하는 테스트는 아니다.

준비물은 빈 전용 `RUN_DIR`(권한 `0700`), 테스트 CouchDB(`127.0.0.1:25984`,
사용자 `neurons_test`), Devin provider를 지원하는 `DENDRITE` 실행 파일이다.
DB 비밀번호는 서버측 검증 프로세스에만 `ISO_COUCHDB_PASSWORD`로 전달한다.

1. 새 `DEVINSMOKE` + 소문자 16진수 12자리 마커를 `MARKER`로 정한다.
2. 일반 사용자 설정을 바꾸지 않고 테스트 프로젝트에만 `Stop` hook을 설정한다.
   `transcript-capture --provider devin --project devin-phase1-smoke`를 사용하고
   spool은 `$RUN_DIR/spool`, `DEVIN_SESSIONS_DIR`는 `$RUN_DIR/sessions`로 지정한다.
3. 그 프로젝트에서 새 Devin CLI 세션에 `Reply with exactly: $MARKER`를 보내
   마커만 답하게 한다. `pending` 요청이 정확히 한 건이어야 한다.
4. `neurons/worker`에서 다음 명령을 실행한다.

```bash
uv run --frozen python ../deploy/isolated-vm/verify_devin_capture.py \
  --dendrite "$DENDRITE" --run-dir "$RUN_DIR" --marker "$MARKER"
```

검증기는 마커별 테스트 DB를 사용한다. 청크가 delivery 전에 없었고, 이후
동일 문서에 `provider=devin`, 테스트 프로젝트, 예상 사용자·어시스턴트 문장이
모두 있어야 성공한다. 성공하면 단건 식별 정보와 wire hash를 `RUN_DIR`에
비공개로 남긴다. 운영 전송이나 DB 삭제는 수행하지 않는다.
