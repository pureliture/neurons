# neurons-pipeline-freshness checker

이 디렉터리는 `neurons-pipeline-freshness` 점검의 검토용 소스다. 기존 derived
lane 계약은 유지하고, 선택적 raw pipeline health lane은 **이미 승인되고 비식별
집계 snapshot을 읽는 read-only 판정**으로만 분리한다. 현재 저장소에는 server-owned
stage만 수집하는 opt-in sparse producer helper가 있지만, full aggregate producer,
transport, 배포 manifest, 운영 권한, 재처리, 후보 activation은 만들거나 승인하지
않는다.

## 경계와 신호 분리

```text
dendrite/Mac capture 경계
  capture spool gauge + mac_runtime attestation
      │
      ▼
승인된 full aggregate producer/merger/transport(아직 미구현/미승인)
  source_input, capture, ingress, object_store, raw_ledger, raw_ack,
  candidate, interventions 요약만 생성
  ※ server-owned 4개 stage만 수집하는 sparse helper는 repo에 존재
      │  trusted redacted JSON snapshot
      ▼
neurons freshness checker
  derived PG/Kubernetes 판정  ── 독립적인 기존 SQL/Job 신호
  raw_health.py local 판정   ── snapshot을 읽고 checker state만 갱신
      │
      ▼
한 줄 JSON + 종료 코드
```

- `check.py`의 derived lane은 기존 PostgreSQL SQL과 Kubernetes Job/log 관측을
  그대로 사용한다. raw lane은 이 SQL을 대체하지 않으며 새 SQL이나 새 transport를
  추가하지 않는다.
- `raw_health.py`는 subprocess, network, producer 재실행, candidate 실행,
  GC/replay/reprocess를 하지 않는다. 입력 snapshot은 read-only로 읽고, 명시적
  state directory에는 checker가 소유한 bounded episode metadata만 lock 아래 갱신한다.
  recapture/send는 dendrite 또는 별도 승인된 운영 조치의 책임이며 이 checker가
  시작하지 않는다. Mac용 도구, cross-owner full merger, snapshot transport,
  파일 permission, 운영 배포 wiring은 이 저장소 코드만으로 완성되지 않는다.
- 기존 CronJob cadence는 10분(`*/10 * * * *`)이라고 문서화돼 있었다. 이 변경은
  cadence나 운영 wiring을 바꾸지 않는다. 현재 alert grouping 구성은 이 문서에서 단정하지 않는다.
- snapshot의 수치는 trusted aggregate다. raw transcript, payload, 파일명, host,
  session id, document id, dataset id, token은 입력에도 출력에도 둘 수 없다.
  stage aggregate는 같은 producer/scope cohort가 앞으로 진행됐음을 증명할 뿐,
  개별 원본 object를 서로 연결해 증명하거나 모든 backlog가 회복됐음을 보장하지
  않는다.
- `Ready` 조건, Job exit 0, derived pipeline progress, historical quarantine은
  raw object 저장/ledger commit/ack의 증거로 사용하지 않는다. 이들은 “프로세스가
  떴다/끝났다”는 신호일 뿐 실제 원본 durable acceptance를 증명하지 않는다.
  health endpoint를 재시도해 판정하지 않는 이유도 같다. 재시도는 새 write/read
  권한과 부작용을 만들고, 과거 원본의 durable completion을 증명하지 못한다.

## 기존 derived lane 계약

기존 `check.py` 판정은 유지한다.

- 주 신호는 active pod log의 `pipeline_progress.v1` sub-batch event다.
- 짧은 CronJob lane은 최근 성공한 retained Job `completionTime` 또는 CronJob
  `status.lastSuccessfulTime`을 `PIPELINE_CRONJOB_SUCCESS_MAX_MIN`(기본 15분)
  안의 보조 진행 증거로 사용한다. 이 증거는 active Job 부재, startup/pod grace,
  progress signal 부재의 공백만 메운다.
- Job 성공은 queue drain을 증명하지 않는다. DB backlog/dead-letter/chunk 규칙은
  그대로 우선하며, 성공하는 CronJob이 backlog를 비우지 못하면 stall로 남는다.
- RBAC는 기존 batch `jobs` get/list가 기본이다. batch `cronjobs` get/list는 Job
  history가 정리됐을 때 `lastSuccessfulTime` fallback에만 필요한 선택적 강화다.
  승인돼 필요한 경우에만 부여하며 raw lane의 요구사항은 아니고, 없으면 checker는
  graceful degrade한다.
- probe mode(`PIPELINE_PROBE_MODE=probe`)는 DB를 읽지 않고 Kubernetes 관측
  가능성만 판정한다. 기존 UNKNOWN alert 책임은 이 독립 mode에 남는다. 이번 raw
  lane은 probe mode를 변경하지 않고 새 알람이나 schedule도 추가하지 않는다.
- full mode exit은 기존과 같이 정상 0, derived stall 1, misconfigured 2,
  내부 exception 3이다. lane unknown은 JSON에 남고 legacy non-stall exit을 유지한다.
  raw lane opt-in 시에도 derived stall exit 1은 보존한다.

## 선택적 raw health lane

환경 변수 두 개가 모두 있을 때만 full mode에서 한 번 실행한다.

- `PIPELINE_RAW_HEALTH_SNAPSHOT`: 승인된 aggregate snapshot 파일
- `PIPELINE_RAW_HEALTH_STATE_DIR`: 기존에 존재하는 단일 writer state directory

둘 다 없으면 import도 시도하지 않고 기존 동작과 JSON이 유지된다. 하나만 있거나
module import 또는 implementation invocation이 실패하면 fixed `raw_health_unavailable` unknown
요약을 넣는다.
이 wrapper reason은 snapshot 파일 경로 부재와 다르다. opt-in module이 정상 load됐지만
snapshot path가 없으면 raw 결과는 `input_missing`이며 `raw_health_unavailable`이 아니다.
standalone `raw_health.py` CLI는 stalled 1, unknown/recovery_pending 3, 그 외 0으로
종료한다. 통합 full mode에서는 raw `stalled`만 exit을 1로 바꾼다. raw `unknown`, `waiting`,
`recovery_pending`은 derived가 healthy일 때 top-level JSON status를 `unknown`으로
표시하지만 legacy non-stall exit 0은 유지하고, 실제 raw 상태는 `raw_health` 객체에
남긴다. derived DB 또는 Kubernetes 관측 실패 시 opt-in인 경우에만
`derived_observation_unavailable` payload에 raw 결과를 합성한다. opt-out이면 기존
exception wrapper와 종료 동작을 그대로 유지한다.

### 입력 관측 계약

입력 schema는 `neurons_raw_health_observation.v1`이다. 모든 epoch은 strict
integer(bool 불가) nonnegative UTC seconds다. top-level `observed_at`은 future가
아니어야 하고 현재 시각 기준 20분 이내여야 한다. 공통 cohort window는 같은
producer/scope가 관측한 직전 2시간 `(observed_at - 7200, observed_at]`이다. 이
window는 슬롯화된 timestamp를 서로 다른 시각대 데이터와 섞지 않기 위한 경계다.
개별 metric의 `observed_at`도 현재 시각 기준 20분 이내이고 envelope보다 새로울 수
없다. coverage가 불완전하거나 정적으로 unavailable이면 zero fill하지 않고
unknown으로 남는다.

- `source_input`: 종료된 eligible session 수의 요약이다. raw body가 아니다.
- `spool`: Mac capture spool의 instantaneous pending+processing gauge다. 양수면
  `oldest_at`이 있어야 하고 window보다 오래될 수 있다. 0이면 null이어야 한다.
- `mac_runtime`: approved executable path attestation과 현재 exit-127 실패 부재를
  뜻한다. 실제 capture 발생 증명은 아니다.
- `capture`: Mac이 capture를 만들었다는 validated 요약이다.
- `ingress`: receiver가 validated input을 accepted했다는 뜻이지, 단순 readiness나
  HTTP endpoint 생존이 아니다.
- `object_store`: SeaweedFS가 실제 object를 수용했다는 뜻이지 Ready 응답이 아니다.
- `raw_ledger`: PostgreSQL raw ledger에 commit됐다는 뜻이지 write intent가 아니다.
- `raw_ack`: replayed 200이나 status-only request가 아니라, 신뢰된 publishing
  계약상 **새 원본의 최초 durable completion**만 뜻한다.
- `candidate`: dendrite가 미리 승인된 inactive candidate에 대해 수행한 dry-run
  점검의 요약 attestation이다. dendrite에서 온 신선한 증명이어야 하고 24시간
  이내이며 literal true boolean이어야 한다. 신선하지 않으면 activation plan을
  내지 않는다. checker는 candidate path나 명령을 읽거나 실행하지 않는다.
- `interventions`: 외부에서 이미 완료됐다고 승인된 조치의 sanitized attestation이다.
  key는 fault stage여야 하고 값은 `status='completed'`, `completed_at`,
  `observed_at` integer만 사용한다. checker나 어느 소프트웨어도 이 조치를 실행하거나
  승인하지 않으며, event는 외부 완료 attestation 이후의 진행을 검증했다는 뜻일
  뿐이다. invalid/missing attestation은 metric을 unknown으로 만들지 않고 검증된
  조치로도 취급하지 않는다.

### server-side sparse producer helper

`raw-health-server-snapshot`은 server-owned evidence만 수집하는 one-shot
helper다. 출력은 valid sparse `neurons_raw_health_observation.v1`이지만
`ingress`, `object_store`, `raw_ledger`, `raw_ack`만 포함한다. Mac/dendrite가
증명해야 하는 `source_input`, `spool`, `mac_runtime`, `capture`, `candidate`,
`interventions`는 의도적으로 비워 두며, 비워진 coverage는 healthy가 아니라
consumer상 unknown이다. 이 파일만으로 full aggregate producer나 transport가
완성된 것은 아니다.

- `ingress`는 `raw_archive_intent.created_at`의 첫 durable intent 수용 event만
  집계한다. 재시도 lease 갱신은 새 입력으로 세지 않는다.
- `object_store`는 새 object의 수용 evidence만 집계한다. 기본 evidence는
  `raw_object.first_stored_at`이며, 이 값은 S3 acceptance 직후 PG commit transaction에서
  기록되므로 실제 acceptance보다 늦는 보수적 시각이다. PG commit 전 crash로 남은
  bounded pending intent에 대해서만 read-only HEAD의 `Last-Modified`를 보조 evidence로
  합친다. 이미 존재하는 object를 재확인한 duplicate input은 새 object acceptance가
  아니므로 count하지 않는다. 따라서 duplicate-only cohort에서는 object_store zero가
  발생할 수 있고, 이 한계는 rollout review에서 localization 해석 기준으로 승인해야 한다.
- `raw_ledger`는 `source_snapshot.recorded_at`을 사용한다. 이 값은 client가 보낸
  원본 관측 시각(`observed_at`)이 아니라 server가 revision row를 기록한 시각이다.
  migration 이전 row는 추정 backfill을 하지 않아 NULL이며, health aggregate는 이를
  최신 ledger commit 증거로 쓰지 않는다.
- `raw_ack`는 별도 immutable `raw_archive_completion.recorded_at`만 사용한다.
  이 row는 intent protocol로 새 revision이 durable completion에 이르렀을 때만
  source ledger commit과 같은 PG transaction에서 추가된다. manual collect나 직접
  `observe_source`는 raw ledger에는 남지만 client publishing ack로 세지 않는다.
  replayed 200은 새 completion row를 만들지 않고, A→B→A처럼 새 revision이 생기는
  재전송만 새 row를 만든다. migration 이전 completion은 추정하지 않는다.
- PG는 aggregate와 pending candidate가 같은 database snapshot을 보게 하는 read-only
  `REPEATABLE READ` transaction과 bounded statement timeout만 사용한다. pending object
  후보 조회는 기본 100건 상한이며 초과하면 부분값을 채우지 않고 `object_store`를
  unavailable로 둔다. direct S3 측정은 20초 wall-clock budget을 넘기면 같은
  fail-closed 규칙을 적용한다. S3는 object metadata HEAD만 읽고 object/bucket을
  만들거나 수정하지 않는다.
- 출력 파일은 같은 directory의 임시 파일(0600)에 fsync 후 atomic replace하고
  directory fsync까지 성공해야 한다. 최대 32KiB다. PG/S3 연결 또는 권한 실패는
  예외 문구를 echo하지 않고 `permission_denied`/`unavailable` metric으로만 남긴다.
- 실행에는 `RAW_ARCHIVE_PG_DSN`, `RAW_ARCHIVE_S3_ENDPOINT`, `RAW_ARCHIVE_S3_BUCKET`,
  `RAW_ARCHIVE_S3_ACCESS_KEY`, `RAW_ARCHIVE_S3_SECRET_KEY`와 출력 경로가 필요하다.
  최소 PG read scope는 `raw_archive_intent`, `raw_object`, `source_snapshot`,
  `raw_archive_completion`의 SELECT다. 최소 S3 scope는 object metadata HEAD에 필요한
  읽기 권한이며 이 helper는 PUT/DELETE/List API를 호출하지 않는다. 다만 backend가
  absent object의 404를 List-like permission 없이 403으로 숨기면 해당 read model을
  배포 review에서 별도 승인해야 한다. 이 helper는 local output 파일만 쓰며
  checker pod로의 이동, 공유 volume, artifact transport, 주기 실행, ConfigMap/state
  mount는 별도 승인 대상이다.

### 상태 판정

고정 상수는 probe/metric stale 20분, raw lag 70분(60분 grace + 10분 check cadence),
공통 window 2시간, candidate attestation 24시간이다. hard path fault가 snapshot에
신선한 evidence로 반영돼 있다면 checker는 다음 10분 check에서 그 상태를 본다.
evidence publication 자체가 멈추면 20분 stale 경계로 unknown이 된다. end-to-end
검출 시간은 snapshot producer cadence와 transport에 따라 달라진다.

수요와 침묵은 checker의 wall clock이 아니라 관련 관측 시각 기준으로 평가한다.
raw ack cutoff는 `raw_ack.observed_at - 70분`이고, 입력 maturity도 같은 ack
관측 시각 기준으로 계산한다. stage 국소화에서는 각 단계를 볼 때
`min(raw_ack.observed_at, stage.observed_at)`을 기준 시각으로 사용한다. 따라서
15분 전에 읽힌 ack가 있는 관측에서는 지금 막 75분이 된 입력을 아직 stall로
부르지 않고, 다음 신선한 ack 관측에서 grace를 넘었을 때만 stall로 판정한다.

- `progressing`: 승인된 신규 raw ack watermark가 raw lag 안에 있다.
- `waiting`: 입력은 있으나 70분 grace 안이다. healthy/progress도 failure도 아니다.
- `idle`: 입력과 spool이 모두 관측상 없다.
- `stalled`: mature input이 있는데 신규 raw ack가 없다. 공통 cohort window에서
  raw ack가 없거나 마지막 raw ack가 mature oldest input보다 엄격히 이전이면
  최신 입력이 grace 안에 있어도 그 oldest input은 미완료로 확정한다. 국소화된
  stage는 mature upstream 이후 처음 관측된 zero gap일 뿐 인과 진단이 아니다.
  capture가 missing인 채 spool만 mature하면 unknown metric을 건너뛰지 않고
  보수적으로 `raw_ack` symptom에 머문다. capture zero와 mature spool이 함께
  관측되면 queue occupancy가 과거 capture를 증명하므로 capture를 비난하지 않는다.
  `localization`은 `direct_runtime`(명시적 Mac runtime fault),
  `first_observed_gap`(mature upstream 뒤의 검증된 zero gap 또는 상류 4단계가
  모두 mature/verified일 때의 raw ack gap), `unlocalized`(raw ack 침묵은 측정됐지만
  upstream evidence가 부족한 symptom), 또는 null이다. unlocalized raw ack의 action은
  운영자를 ack가 root cause라고 단정하게 보내지 않도록 `inspect_raw_stage_coverage`다.
  owner는 neurons이고 dendrite와 coordinate해야 하며, recovery proof를 위한
  `recheck_stages`에는 계속 `raw_ack`가 남는다.
- `unknown`: envelope/schema/metric이 stale, invalid, missing, permission denied,
  unavailable이거나 state를 사용할 수 없다. 빈 spool에서 마지막 관측 입력과
  같거나 그 뒤의 raw ack watermark가 확인됐지만 aggregate만으로 개별 입력
  완료를 증명할 수 없는 경우, 또는 mature oldest와 grace 안의 newest가 섞인
  cohort에서 raw ack가 oldest input과 같거나 그 뒤에 있어 완료된 입력과 미처리
  입력을 구분할 수 없는 경우에는 stalled로 단정하지 않고
  `input_completion_unproven`으로 분류한다. mature pending spool처럼 실제
  정체를 직접 지지하는 evidence가 있으면 stalled를 유지한다. `waiting`도
  healthy가 아니며 통합 JSON에서는 구분 가능한 raw 상태로 남는다.
- `recovery_pending`: fault 이후 idle/waiting/progressing 신호가 있지만 같은
  fault stage와 ack의 post-detection/post-action 진행이 아직 증명되지 않았다.

### state와 event 보장

state는 단일 lane/단일 episode이며 fixed shape다.

```json
{
  "faults": {"raw_ledger": 1900000000},
  "candidate_planned": false,
  "interventions": {"raw_ledger": 1900000600},
  "last_observed_at": 1900000600,
  "last_fault_at": {"raw_ledger": 1900000000}
}
```

비어 있는 `faults`는 incident가 없다는 뜻이다. `last_observed_at`은 checker가
episode에 반영한 마지막 valid envelope 시각을 기록하는 durable checker metadata다.
snapshot producer가 제공하는 관측 필드가 아니라 checker만 쓰는 metadata다. 따라서 state directory는 read-only
입력 경로가 아니라 checker 소유 metadata만 쓰는 명시적 쓰기 경로다. 반대로 외부
system과 snapshot 자체는 이 checker가 변경하지 않는다.

snapshot/state read는 regular file, 최대 32KiB, bounded JSON nesting으로 제한한다.
state와 lock fixed path는 symlink를 거부하고, state는 명시적 기존 directory의
`raw-health.json`에 lock(`raw-health.lock`, nonblocking flock) 아래 atomic
replace로만 쓴다. 임시 파일 내용을 fsync한 뒤 replace하고, replace 직후에는
상태 directory도 fsync해야 성공으로 보고한다. directory fsync을 포함한 쓰기가
실패하면 가능한 범위에서 이전 state로 되돌려 다음 호출이 transition을 다시
보고할 수 있게 한다. rollback도 실패하면 이번 보고는 tracking unavailable로
남긴다. corrupt state는 절대 다시 쓰지 않는다. 내용이 바뀌지 않으면 파일도
replace하지 않는다.

이전 envelope은 episode를 바꾸지 못한다. valid envelope의 `observed_at`이 state의
`last_observed_at`보다 오래됐으면 checker는 `out_of_order_observation` unknown을
반환하고 state를 그대로 둔다. 그 snapshot이 고장을 보여도 incident를 다시 열지
않고, healthy를 보여도 incident를 닫지 않는다. 같은 시각 envelope의 replay는
idempotent하게 허용한다. invalid/missing envelope은 timestamp를 움직이지 않는다.
healthy-looking 신호도 자동 종료가 아니며, 열린 fault와 raw ack가 detection 또는
attested action 이후에 실제로 움직였다는 같은-stage proof가 있어야 닫힌다.
`faults`는 첫 detection 시각을 유지해 manual attestation 수락 기준으로 사용한다.
`last_fault_at`은 그 첫 detection 시각을 하한으로 유지하면서, 같은 stage의
fault를 실제로 확인한 metric `observed_at`이 더 신선할 때만 그 시각까지 전진한다.
snapshot envelope 시각은 사용하지 않으므로, 이전 fault measurement를 재사용한
새 envelope은 floor를 전진시키지 않는다. 같은 timestamp replay도 floor를 움직이지
않는다. recovery proof는 첫 detection, attested action, 최신 fault observation
모두보다 뒤여야 한다. 최신 fault가 attestation보다 늦어도 저장된 completed
attestation은 지우지 않고 세 시각 중 가장 늦은 쪽을 proof floor로 사용한다.

`tracking_status`는 durable episode tracking의 상태다.

- `available`: valid state를 읽고 이번 보고를 episode 규칙에 반영했다.
- `unavailable`: lock/state를 읽거나 쓸 수 없다. dedupe, event, action, recovery를
  비활성화하고 `incident_open=null`로 둔다. 이 경우에도 snapshot만으로 독립적으로
  분류된 `stalled`는 status/stage/reason을 보존하고 통합 exit 1을 유지한다. 다만
  tracking unavailable에서는 어떤 action도 제시하지 않는다. stall이 아닌 정상 입력은
  `unknown/state_unavailable`로 남는다.
- `unknown`: module/partial env wrapper처럼 implementation tracking 자체를 알 수 없다.

event는 알림 전송 약속이 아니라 durable idempotency 신호다. level이 같은 stalled로
유지되는 동안 매번 반복하지 않고 새 stage, 새 candidate proof, recovery만 기록한다.

- `incident_opened`, `stage_added`
- `candidate_plan_ready`: episode당 한 번이며 현재 보고가 `stalled`이고 stage가
  `mac_runtime`일 때만 낸다. runtime이 ready/unknown인 recovery 중 신선한 proof는
  plan event를 만들지 않는다. proof가 나중에 stale가 되면 fresh proof가 돌아올
  때까지 activation plan을 내지 않지만 event를 다시 emit하지 않는다.
- `progress_resumed`: 외부 조치 attestation 없이 detection 이후 진행이
  자발적으로 확인됐다.
- `recovered`: fault detection 이후의 완료 attestation이 있고, 그 시점과 최신
  confirmed fault observation보다 뒤의 같은 stage/ack 진행이 확인됐다.
  `post_action_verified`에는 검증된 stage가 sorted list로 들어간다. detection
  후지만 attested action 또는 최신 fault observation 전에 움직인 capture/ack은
  post-action recovery로 인정하지 않는다.

`action`은 read-only guidance 또는 approval-required plan의 고정 shape이며 실행
완료를 뜻하지 않는다. Mac candidate activation plan은 `record_previous_target`,
`approve_and_switch_candidate`, `measure_capture_and_raw_ack`,
`restore_previous_target_if_no_progress` 네 단계뿐이고 dendrite owner와 명시적
approval이 필요하다. 실제 send/reprocess/state mutation은 별도 승인 대상이다.

### synthetic 출력 예

```json
{
  "schema_version": "neurons_raw_health.v1",
  "status": "stalled",
  "stage": "raw_ledger",
  "reason": "input_without_raw_ack",
  "localization": "first_observed_gap",
  "observed_at": 1900000000,
  "tracking_status": "available",
  "tracking_reason": null,
  "candidate_verified": false,
  "stages": {
    "raw_ledger": {
      "state": "observed",
      "reason": null,
      "observed_at": 1900000000,
      "count": 0,
      "oldest_at": null,
      "last_at": null
    }
  },
  "interventions": {},
  "events": ["incident_opened"],
  "incident_open": true,
  "action": {
    "owner": "neurons",
    "kind": "inspect_raw_ledger",
    "approval_required": false,
    "stage": "raw_ledger"
  },
  "recheck_stages": ["raw_ledger"],
  "post_action_verified": []
}
```

실제 출력은 모든 stage를 포함한 한 줄 sorted JSON이다. 위 값과 시각은 synthetic
예이며 식별자나 경로를 포함하지 않는다.

## replay 검증

repo root가 아니라 `worker`에서 uv로 실행한다.

```sh
cd worker && uv run pytest -q tests/test_pipeline_freshness_check.py tests/test_pipeline_raw_health.py tests/test_raw_health_snapshot.py
```

raw lane 테스트는 synthetic JSON과 temp state만 사용한다. live incident count,
운영 snapshot, Mac/Server 접근, 실제 PostgreSQL/SeaweedFS 읽기를 사용하지 않는다.

## rollout 전 별도 승인 필요 사항

이 코드만으로 운영 wiring은 바뀌지 않는다. 실제 rollout 전에는 최소한 아래를
분리 승인하고 evidence를 남겨야 한다.

1. live cadence와 stale 20분/raw lag 70분/window 2시간/candidate 24시간 threshold가
   실제 publisher cadence와 맞는지 별도 review한다. 이 코드는 합성 fixture와 같은
   고정값만 사용하며 새 threshold/scoring config을 만들지 않는다.
2. full aggregate producer/merger, snapshot transport, 파일 permission, PG raw/SeaweedFS
   read scope를 별도 승인한다. server-side sparse producer helper는 repo에 있지만
   Mac/dendrite coverage와 cross-owner transport가 없으므로 승인된 full aggregate
   read path는 아직 없다. PG raw와 SeaweedFS 실제 상태는 unknown으로 둔다.
3. two-file ConfigMap packaging(`check.py`, `raw_health.py`), explicit env pair,
   private durable single-writer state mount를 별도 리뷰/승인한다.
4. 기존 10분 schedule과 known-stall wiring을 재사용할지, dedup/event 의미가 기존
   알림 grouping과 맞는지 확인한다. 새 raw alarm이나 schedule은 만들지 않는다.
5. distinct unknown JSON route가 필요하면 별도 승인하고 read-surface policy를
   reconcile한다.
6. previous-link capture/activation, rollback, 단 한 번의 bounded attempt는 명시적
   승인 없이 수행하지 않는다. actual send/reprocess와 state mutation도 별도 승인한다.
7. recovery 판정은 다음 관측에서 같은 stage와 raw ack의 post-detection 또는
   post-action proof가 있어야 한다. 외부 조치 완료 주장만으로 닫지 않는다.
8. `source_snapshot.recorded_at` column, `raw_archive_completion` table, aggregate용
   event timestamp index migration은 새 raw archive worker image가 `ensure_schema`를
   실행할 때 적용된다. image bump, migration 적용 시점, 기존 NULL/missing row를
   health evidence에서 제외하는 transition 기간, rollback/backup evidence는 별도 승인한다.

## legacy 배포 메모(실행 금지)

과거 revision에는 ConfigMap을 직접 apply하는 `kubectl create configmap ... |
kubectl apply -f -` 예가 있었다. 그 명령은 live mutation이므로 이번 변경의 실행
절차가 아니며 여기에 다시 적지 않는다. 배포 이력이 필요하면 이전 README revision을
참조하되, 실제 적용은 위 rollout 승인과 별도 운영 절차가 먼저다.
