# Project Scope Classification ADR

## 상태

Accepted — `project_scope_kind.v1`

## 결정

프로젝트 범위는 `project`와 `project_scope_kind`의 2축으로 표현한다. `project`는 canonical label이고, `project_scope_kind`는 그 label이 어떤 종류의 workspace에서 유래했는지 나타내는 closed vocabulary다.

## 분류와 우선순위

1. `agent_ops`: `.hermes/profiles/<name>` 하위는 `ops-<name>`, `.hermes`는 `ops-hermes`, `.openclaw` 하위는 `ops-openclaw`로 분류한다. `.hermes/profiles/<name>/workspace`도 multi-repo보다 이 규칙이 우선이다.
2. `repo`: 단일 Git repo 또는 worktree다. `.worktrees/<slug>`, `.claude-worktrees/<slug>`, `claude-worktrees/<slug>`는 부모 repo명으로 canonicalize한다.
3. `multi_repo`: `projects-full`, `Projects`/`projects`, `workspace`, `relocated` 같은 multi-repo container root 자체는 `cross-project`로 분류한다. 그 하위 개별 repo는 `repo`가 우선이다.
4. `unscoped`: 홈, `/tmp`, `/private/tmp`, `scratch`, 빈 경로, 근거 없는 provider self-label이다.

`classify_project_scope(raw_path)`는 `(project_scope_kind, canonical_project)`를 반환한다. 기존 label만 있는 데이터는 `infer_project_scope_kind(project)`를 사용한다.

## 누락 방지 원칙

`multi_repo`, `agent_ops`, `unscoped`는 오염 방지를 이유로 삭제하거나 intake 대상에서 전면 제외하지 않는다. 대신 scope를 명시해 검색·우선순위·후속 보정이 가능하게 유지한다. `memory-intake`의 dynamic `--project all`은 `repo` → `multi_repo` → `agent_ops` 순으로 정렬하되 세 scope를 모두 예산 안에 포함한다. 기존 synthetic/canary 제외 계약은 유지한다.

## 호환성

`project_scope_kind`는 additive metadata다. 유효한 closed vocabulary만 보존하고 invalid value는 생략한다. 필드가 없는 legacy document는 그대로 유효하며 `payload_hash`와 identity 계약을 변경하지 않는다.
