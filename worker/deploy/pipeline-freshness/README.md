# neurons-pipeline-freshness checker

`check.py` is the source of truth for the live
`neurons-pipeline-freshness` CronJob (namespace `neurons`, schedule
`*/10 * * * *`). The CronJob runs
`python3 /opt/check/check.py` from the `neurons-pipeline-freshness-script`
ConfigMap on top of the `session-memory-worker` image; nothing in the image
build ships this file, so until now the only copy lived in the cluster.

Deploy path (operator/parent step, not part of the code change):

```sh
kubectl -n neurons create configmap neurons-pipeline-freshness-script \
  --from-file=check.py=worker/deploy/pipeline-freshness/check.py \
  --dry-run=client -o yaml | kubectl apply -f -
```

Re-applying the ConfigMap is enough: mounted files update for Jobs started
after the apply (no image rebuild or pin bump needed). Rollback is applying
the previous ConfigMap revision.

Judgement summary (see the module docstring in `check.py` for the full
contract):

- Primary signal: `pipeline_progress.v1` events in the active pod's logs.
- CronJob lanes additionally accept a recent successful Job completion
  (latest retained succeeded Job `completionTime`, falling back to CronJob
  `status.lastSuccessfulTime`) within `PIPELINE_CRONJOB_SUCCESS_MAX_MIN`
  (default 15) as progress evidence. It only fills gaps where no progress
  evidence exists (no active Job, startup/pod grace, no progress signal);
  hard pod failures and all DB backlog/dead-letter/chunk rules are unchanged.
- Optional RBAC hardening: the jobs-list signal works with the existing
  Role (batch `jobs` get/list). Granting batch `cronjobs` get/list to the
  `neurons-pipeline-freshness` Role additionally enables the
  `lastSuccessfulTime` fallback when Job history is purged
  (`successfulJobsHistoryLimit=0`); the checker degrades gracefully without it.

Tests: `worker/tests/test_pipeline_freshness_check.py`.
