# Bulk semantic 재개 전 baseline runbook

## 배경

bulk semantic 배포가 `healthy_baseline_required` 게이트에서 거부될 수 있다.
이 게이트는 공유 baseline을 깨뜨리는 과도 부하 하에서 bulk를 시작하지 않기 위한
것이다. 거부 시 bulk는 실행되지 않은 상태로 두며, 아래 절차로 baseline 건강을
확인한 뒤 새 카운터로 배포한다. 실제 장애 기록과 운영 실측값은 이 문서에 두지
않고 private runbook에 보관한다.

## 재개 전 확인

1. `kubectl -n neurons get jobs`에서 `neurons-session-memory-build`/`neurons-embedding-outbox`가 progress를 갱신하며 완료되는지 확인.
2. `kubectl -n argocd get applications`에서 프로덕션 app이 `Synced/Healthy`인지 확인.
3. CouchDB `/_node/_local/_stats` 요청 레이트가 평상시 baseline 범위인지 확인.
4. `neurons-bulk-semantic-trigger` 이미지가 `ops-<main SHA>`이고 `LIMIT=200`인지 확인.

## 재개 후 관측

- `bulk-semantic-progress.jsonl` 라인 수와 마지막 `status/projected/failed`
- `llm_brain_graph_projection_state`의 `extraction_level='entity', entity_type='Session'` distinct 수
- CouchDB req/s, reads/s
- 새 세션의 `pipeline_progress.v1`이 계속 갱신되는지

## 즉시 중단 조건

- Session-memory-build/embedding-outbox progress가 10분 이상 정지
- CouchDB req/s가 baseline의 3배 이상 지속
- 진행 이벤트가 없는데 CPU/소켓만 증가
- 유료 모델 호출 또는 새 과금 징후

중단 시 replicas 0 PR + Argo hard refresh까지 확인한 뒤 보고한다. stage/job rerun은 사용하지 않는다.

## 게이트 거부 시 일반 절차

- Job 히스토리에 실패로 끝난 Job이 남아 있으면 게이트가 실패로 판정할 수 있다.
  실패 Job을 정리하고(CronJob lastSuccessful은 유효), 최신 성공 Job과 활성 Job
  없음을 확인한 뒤 새 카운터로 배포한다.
- 다음 스케줄 Job이 selection/materialization을 수행하며 활성 상태로 남아 있으면
  게이트가 이를 progressing으로 인정하지 않을 수 있다. 활성 Job의
  `pipeline_progress.v1`이 신선하면 progressing으로 통과하므로, 그 창을 노려
  새 카운터를 실행한다.
- 활성한 session-memory-build Job의 progress 이벤트에 긴 공백이 생기는 구간에서
  게이트가 거부할 수 있다. 이벤트가 신선한 시점에 새 카운터를 트리거한다.
  bulk는 replicas 0을 유지한다.
- 게이트는 완화하지 않고, baseline이 건강한 시점에 새 카운터로 재시도한다.

## 알려진 원인 유형

- selection의 세션당 find_by_session이 progress 공백을 만들 수 있다. paged
  currentness hash + by_type Mango index로 교체되었다(PR #409/#410).
- child_exit는 projected 실패 1건으로 발생할 수 있으며, 원인 코드가 로그에 남지
  않으면 sanitized reason_code 이벤트로 분류한다.
