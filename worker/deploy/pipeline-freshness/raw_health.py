"""Local raw-pipeline health observer.

The module consumes one already-approved, already-redacted aggregate snapshot.
It does not query PostgreSQL, object storage, Kubernetes, a Mac, or any network
service, and it never executes a candidate or repair command.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import stat
import tempfile
import time

PROBE_MAX_AGE = 20 * 60
RAW_LAG = 70 * 60
WINDOW_SECONDS = 2 * 60 * 60
CANDIDATE_MAX_AGE = 24 * 60 * 60
MAX_BYTES = 32 * 1024
_MAX_JSON_NESTING = 64
STAGES = ('capture', 'ingress', 'object_store', 'raw_ledger', 'raw_ack')
FAULT_STAGES = ('mac_runtime', *STAGES)

OBSERVATION_SCHEMA = 'neurons_raw_health_observation.v1'
REPORT_SCHEMA = 'neurons_raw_health.v1'
STATE_FILE = 'raw-health.json'
LOCK_FILE = 'raw-health.lock'

METRIC_NAMES = ('source_input', 'spool', 'mac_runtime', *STAGES)
CANDIDATE_PLAN_STEPS = [
    'record_previous_target',
    'approve_and_switch_candidate',
    'measure_capture_and_raw_ack',
    'restore_previous_target_if_no_progress',
]


def _strict_epoch(value) -> bool:
    return type(value) is int and value >= 0


def _unknown_metric(reason: str) -> dict:
    return {
        'state': 'unknown',
        'reason': reason,
        'observed_at': None,
        'count': None,
        'oldest_at': None,
        'last_at': None,
    }


def _all_unknown_stages(reason: str) -> dict:
    return {name: _unknown_metric(reason) for name in METRIC_NAMES}


def _report(
    status: str,
    stage,
    reason: str,
    stages: dict,
    candidate_verified: bool,
    interventions: dict | None = None,
) -> dict:
    return {
        'schema_version': REPORT_SCHEMA,
        'status': status,
        'stage': stage,
        'reason': reason,
        'localization': None,
        'observed_at': None,
        'tracking_status': 'unknown',
        'tracking_reason': None,
        'candidate_verified': candidate_verified,
        'stages': stages,
        'interventions': interventions or {},
        'events': [],
        'incident_open': None,
        'action': None,
        'recheck_stages': [],
        'post_action_verified': [],
    }


def _gross_unknown(reason: str) -> dict:
    return _report('unknown', None, reason, _all_unknown_stages(reason), False)


def _fresh_enough(observed_at, now: int, max_age: int) -> bool:
    return (
        _strict_epoch(observed_at)
        and observed_at <= now
        and now - observed_at <= max_age
    )


def _fresh_metric_observation(observed_at, envelope_at: int, now: int) -> str | None:
    if not _strict_epoch(observed_at) or observed_at > now or observed_at > envelope_at:
        return 'invalid_observation'
    if now - observed_at > PROBE_MAX_AGE:
        return 'stale_observation'
    return None


def _denied_or_unavailable(status: str, observed_at: int) -> dict:
    return {
        'state': status,
        'reason': status,
        'observed_at': observed_at,
        'count': None,
        'oldest_at': None,
        'last_at': None,
    }


def _normalize_aggregate(value, envelope_at: int, now: int) -> dict:
    if value is None:
        return _unknown_metric('not_observed')
    if not isinstance(value, dict):
        return _unknown_metric('invalid_observation')
    status = value.get('status')
    observed_at = value.get('observed_at')
    freshness_error = _fresh_metric_observation(observed_at, envelope_at, now)
    if freshness_error is not None:
        return _unknown_metric(freshness_error)
    if status in ('permission_denied', 'unavailable'):
        return _denied_or_unavailable(status, observed_at)
    if status != 'ok':
        return _unknown_metric('invalid_observation')

    count = value.get('count')
    oldest_at = value.get('oldest_at')
    last_at = value.get('last_at')
    if type(count) is not int or count < 0:
        return _unknown_metric('invalid_observation')

    window_start = envelope_at - WINDOW_SECONDS
    if count > 0:
        if not _strict_epoch(oldest_at) or not _strict_epoch(last_at):
            return _unknown_metric('invalid_observation')
        in_window = (
            window_start < oldest_at <= envelope_at
            and window_start < last_at <= envelope_at
        )
        if not in_window or oldest_at > last_at:
            return _unknown_metric('invalid_observation')
        if oldest_at > observed_at or last_at > observed_at:
            return _unknown_metric('invalid_observation')
    else:
        if oldest_at is not None:
            return _unknown_metric('invalid_observation')
        if last_at is not None:
            if not _strict_epoch(last_at) or last_at > window_start or last_at > observed_at:
                return _unknown_metric('invalid_observation')

    return {
        'state': 'observed',
        'reason': None,
        'observed_at': observed_at,
        'count': count,
        'oldest_at': oldest_at,
        'last_at': last_at,
    }


def _normalize_spool(value, envelope_at: int, now: int) -> dict:
    if value is None:
        return _unknown_metric('not_observed')
    if not isinstance(value, dict):
        return _unknown_metric('invalid_observation')
    status = value.get('status')
    observed_at = value.get('observed_at')
    freshness_error = _fresh_metric_observation(observed_at, envelope_at, now)
    if freshness_error is not None:
        return _unknown_metric(freshness_error)
    if status in ('permission_denied', 'unavailable'):
        return _denied_or_unavailable(status, observed_at)
    if status != 'ok':
        return _unknown_metric('invalid_observation')

    count = value.get('count')
    oldest_at = value.get('oldest_at')
    if type(count) is not int or count < 0:
        return _unknown_metric('invalid_observation')
    if count > 0:
        if not _strict_epoch(oldest_at) or oldest_at > observed_at:
            return _unknown_metric('invalid_observation')
    elif oldest_at is not None:
        return _unknown_metric('invalid_observation')

    return {
        'state': 'observed',
        'reason': None,
        'observed_at': observed_at,
        'count': count,
        'oldest_at': oldest_at,
        'last_at': None,
    }


def _normalize_runtime(value, envelope_at: int, now: int) -> dict:
    if value is None:
        return _unknown_metric('not_observed')
    if not isinstance(value, dict):
        return _unknown_metric('invalid_observation')
    observed_at = value.get('observed_at')
    freshness_error = _fresh_metric_observation(observed_at, envelope_at, now)
    if freshness_error is not None:
        return _unknown_metric(freshness_error)
    status = value.get('status')
    if status not in ('ready', 'entrypoint_missing', 'exit_127', 'permission_denied', 'unavailable'):
        return _unknown_metric('invalid_observation')
    if status == 'ready':
        reason = None
    else:
        reason = status
    return {
        'state': status,
        'reason': reason,
        'observed_at': observed_at,
        'count': None,
        'oldest_at': None,
        'last_at': None,
    }


def _candidate_verified(value, envelope_at: int, now: int) -> bool:
    if not isinstance(value, dict):
        return False
    observed_at = value.get('observed_at')
    if not _fresh_enough(observed_at, now, CANDIDATE_MAX_AGE) or observed_at > envelope_at:
        return False
    return (
        value.get('inactive') is True
        and value.get('entrypoints_ok') is True
        and value.get('dry_run_ok') is True
    )


def _normalize_interventions(value, envelope_at: int, now: int) -> dict:
    if value is None:
        return {}
    if not isinstance(value, dict):
        return {}
    normalized = {}
    for stage, attestation in value.items():
        if stage not in FAULT_STAGES or not isinstance(attestation, dict):
            continue
        if attestation.get('status') != 'completed':
            continue
        completed_at = attestation.get('completed_at')
        observed_at = attestation.get('observed_at')
        if not _strict_epoch(completed_at) or not _strict_epoch(observed_at):
            continue
        if not _fresh_enough(observed_at, now, PROBE_MAX_AGE) or observed_at > envelope_at:
            continue
        if completed_at > observed_at or completed_at > envelope_at:
            continue
        normalized[stage] = {'completed_at': completed_at, 'observed_at': observed_at}
    return normalized


def assess(observation, now: int) -> dict:
    """Classify one trusted aggregate observation without external side effects."""

    if type(now) is not int or now < 0:
        return _gross_unknown('invalid_observation')
    if not isinstance(observation, dict):
        return _gross_unknown('invalid_observation')
    if observation.get('schema_version') != OBSERVATION_SCHEMA:
        return _gross_unknown('invalid_observation')
    envelope_at = observation.get('observed_at')
    if not _strict_epoch(envelope_at) or envelope_at > now:
        return _gross_unknown('invalid_observation')
    if now - envelope_at > PROBE_MAX_AGE:
        return _gross_unknown('stale_observation')

    stages = _all_unknown_stages('not_observed')
    stages['source_input'] = _normalize_aggregate(observation.get('source_input'), envelope_at, now)
    stages['spool'] = _normalize_spool(observation.get('spool'), envelope_at, now)
    stages['mac_runtime'] = _normalize_runtime(observation.get('mac_runtime'), envelope_at, now)
    for name in STAGES:
        stages[name] = _normalize_aggregate(observation.get(name), envelope_at, now)
    candidate = _candidate_verified(observation.get('candidate'), envelope_at, now)
    interventions = _normalize_interventions(observation.get('interventions'), envelope_at, now)

    mac = stages['mac_runtime']
    source = stages['source_input']
    spool = stages['spool']
    ack = stages['raw_ack']

    def mature(obs: dict, as_of: int) -> bool:
        return obs.get('oldest_at') is not None and obs['oldest_at'] <= as_of - RAW_LAG

    def input_completion_unproven() -> bool:
        return (
            source['state'] == 'observed'
            and source['count'] > 0
            and source['last_at'] is not None
            and spool['state'] == 'observed'
            and spool['count'] == 0
            and ack['last_at'] is not None
            and ack['last_at'] >= source['last_at']
        )

    def latest_mature(obs: dict, as_of: int) -> bool:
        return (
            type(obs.get('count')) is int
            and obs['count'] > 0
            and obs.get('last_at') is not None
            and obs['last_at'] <= as_of - RAW_LAG
        )

    def oldest_input_unacknowledged() -> bool:
        return (
            source['state'] == 'observed'
            and source['count'] > 0
            and source['oldest_at'] is not None
            and mature(source, ack_at)
            and (ack['last_at'] is None or ack['last_at'] < source['oldest_at'])
        )

    def result(status: str, stage, reason: str, localization=None) -> dict:
        report = _report(status, stage, reason, stages, candidate, interventions)
        report['observed_at'] = envelope_at
        report['localization'] = localization
        return report

    if mac['state'] in ('entrypoint_missing', 'exit_127'):
        return result('stalled', 'mac_runtime', mac['state'], 'direct_runtime')
    if ack['state'] != 'observed':
        return result('unknown', None, ack['reason'])

    ack_at = ack['observed_at']
    cutoff = ack_at - RAW_LAG
    if ack['last_at'] is not None and ack['last_at'] > cutoff:
        if mac['state'] != 'ready':
            return result('unknown', None, mac['reason'])
        return result('progressing', None, 'recent_raw_ack')
    completion_unproven = input_completion_unproven()
    source_overdue = latest_mature(source, ack_at)
    spool_overdue = mature(spool, ack_at)
    oldest_unacknowledged = oldest_input_unacknowledged()
    mixed_cohort_unproven = (
        source['state'] == 'observed'
        and source['count'] > 0
        and mature(source, ack_at)
        and not source_overdue
        and not oldest_unacknowledged
    )
    if ((source_overdue or spool_overdue) and not completion_unproven) or oldest_unacknowledged:
        stage = 'raw_ack'  # confirmed symptom, not proven root cause
        localization = 'unlocalized'
        if mac['state'] == 'ready':
            upstream = source
            for name in STAGES[:-1]:
                obs = stages[name]
                if obs['state'] != 'observed':
                    break
                as_of = min(ack_at, obs['observed_at'])
                if name == 'capture' and mature(spool, as_of):
                    upstream = spool  # queue occupancy proves past capture; do not blame capture here
                    continue
                if not mature(upstream, as_of):
                    break
                if obs['count'] == 0:
                    stage = name
                    localization = 'first_observed_gap'
                    break
                upstream = obs
            else:
                if mature(upstream, ack_at):
                    localization = 'first_observed_gap'
        return result('stalled', stage, 'input_without_raw_ack', localization)
    if mac['state'] != 'ready' or any(obs['state'] != 'observed' for obs in (source, spool)):
        first_blocking_reason = mac['reason']
        if mac['state'] == 'ready':
            first_blocking_reason = next(
                obs['reason'] for obs in (source, spool) if obs['state'] != 'observed'
            )
        return result('unknown', None, first_blocking_reason)
    if not (source['count'] or spool['count']):
        return result('idle', None, 'no_observed_input_or_spool')
    if completion_unproven or mixed_cohort_unproven:
        return result('unknown', None, 'input_completion_unproven')
    return result('waiting', None, 'input_within_grace')


def _valid_state(state, now: int) -> bool:
    if type(now) is not int or now < 0:
        return False
    if not isinstance(state, dict) or set(state) != {'faults', 'candidate_planned', 'interventions', 'last_observed_at', 'last_fault_at'}:
        return False
    faults = state.get('faults')
    candidate_planned = state.get('candidate_planned')
    interventions = state.get('interventions')
    last_observed_at = state.get('last_observed_at')
    last_fault_at = state.get('last_fault_at')
    if (
        not isinstance(faults, dict)
        or type(candidate_planned) is not bool
        or not isinstance(interventions, dict)
        or not isinstance(last_fault_at, dict)
    ):
        return False
    if set(last_fault_at) != set(faults):
        return False
    if last_observed_at is not None and (not _strict_epoch(last_observed_at) or last_observed_at > now):
        return False
    for stage, detected_at in faults.items():
        if stage not in FAULT_STAGES:
            return False
        if not _strict_epoch(detected_at) or detected_at > now:
            return False
    for stage, latest_at in last_fault_at.items():
        if not _strict_epoch(latest_at) or latest_at > now:
            return False
        if not faults[stage] <= latest_at:
            return False
    for stage, completed_at in interventions.items():
        if stage not in faults:
            return False
        if not _strict_epoch(completed_at) or completed_at > now:
            return False
        if not faults[stage] < completed_at:
            return False
    if candidate_planned and 'mac_runtime' not in faults:
        return False
    return True


def _empty_state() -> dict:
    return {
        'faults': {},
        'candidate_planned': False,
        'interventions': {},
        'last_observed_at': None,
        'last_fault_at': {},
    }


def _select_action(report: dict) -> dict | None:
    status = report.get('status')
    stage = report.get('stage')
    if status == 'stalled':
        if stage == 'mac_runtime':
            if report.get('candidate_verified') is True:
                return {
                    'owner': 'dendrite',
                    'kind': 'plan_candidate_activation',
                    'approval_required': True,
                    'stage': 'mac_runtime',
                    'plan_steps': list(CANDIDATE_PLAN_STEPS),
                }
            return {
                'owner': 'dendrite',
                'kind': 'check_inactive_candidate_attestation',
                'approval_required': False,
                'stage': 'mac_runtime',
            }
        if stage == 'raw_ack' and report.get('localization') == 'unlocalized':
            inspection = ('inspect_raw_stage_coverage', 'neurons')
        else:
            inspection = {
                'capture': ('inspect_capture', 'dendrite'),
                'ingress': ('inspect_receiver', 'neurons'),
                'object_store': ('inspect_object_store', 'neurons'),
                'raw_ledger': ('inspect_raw_ledger', 'neurons'),
                'raw_ack': ('inspect_ack_path', 'neurons'),
            }.get(stage)
        if inspection is not None:
            kind, owner = inspection
            return {
                'owner': owner,
                'kind': kind,
                'approval_required': False,
                'stage': stage,
            }
        return None
    if status == 'unknown':
        return {
            'owner': 'pipeline_observer',
            'kind': 'inspect_observation',
            'approval_required': False,
            'stage': None,
        }
    if status == 'recovery_pending':
        return {
            'owner': 'pipeline_observer',
            'kind': 'measure_same_stages',
            'approval_required': False,
            'stage': None,
            'recheck_stages': list(report.get('recheck_stages') or []),
        }
    return None


def _mark_state_unavailable(report: dict) -> dict:
    unavailable = report.copy()
    preserve_stall = report.get('status') == 'stalled'
    unavailable.update(
        status=report['status'] if preserve_stall else 'unknown',
        stage=report['stage'] if preserve_stall else None,
        reason=report['reason'] if preserve_stall else 'state_unavailable',
        tracking_status='unavailable',
        tracking_reason='state_unavailable',
        events=[],
        incident_open=None,
        action=None,
        recheck_stages=[],
    )
    return unavailable


def advance(report: dict, state: dict, now: int) -> tuple[dict, dict]:
    """Advance the single durable incident lane and attach fixed guidance."""

    if not _valid_state(state, now):
        return _mark_state_unavailable(report), state

    observed_at = report.get('observed_at')
    last_observed_at = state.get('last_observed_at')
    if observed_at is not None and last_observed_at is not None and observed_at < last_observed_at:
        rejected = _gross_unknown('out_of_order_observation')
        rejected['tracking_status'] = 'available'
        rejected['incident_open'] = bool(state['faults'])
        rejected['recheck_stages'] = sorted(state['faults'])
        rejected['action'] = _select_action(rejected)
        return rejected, state

    advanced = report.copy()
    next_state = {
        **state,
        'faults': state['faults'].copy(),
        'interventions': state['interventions'].copy(),
        'last_fault_at': state['last_fault_at'].copy(),
    }
    if observed_at is not None:
        next_state['last_observed_at'] = observed_at
    faults = next_state['faults']
    candidate_planned = next_state['candidate_planned']
    interventions = next_state['interventions']
    last_fault_at = next_state['last_fault_at']
    events = []

    if advanced['status'] == 'stalled':
        stage = advanced['stage']
        if stage not in faults:
            events.append('stage_added' if faults else 'incident_opened')
            faults[stage] = now
        fault_observed_at = advanced['observed_at']
        fault_metric = (advanced.get('stages') or {}).get(stage)
        if isinstance(fault_metric, dict) and _strict_epoch(fault_metric.get('observed_at')):
            fault_observed_at = fault_metric['observed_at']
        last_fault_at[stage] = max(last_fault_at.get(stage, faults[stage]), fault_observed_at)
    for stage, attestation in (advanced.get('interventions') or {}).items():
        completed_at = attestation.get('completed_at') if isinstance(attestation, dict) else None
        if (
            stage in faults
            and _strict_epoch(completed_at)
            and completed_at > faults[stage]
            and completed_at <= now
        ):
            interventions[stage] = max(interventions.get(stage, faults[stage]), completed_at)
    if (
        advanced['status'] == 'stalled'
        and advanced['stage'] == 'mac_runtime'
        and advanced['candidate_verified']
        and not candidate_planned
    ):
        events.append('candidate_plan_ready')
        candidate_planned = True

    stages = advanced['stages']

    def moved(stage, since):
        metric = stages[stage]
        return metric['state'] == 'observed' and metric['last_at'] is not None and metric['last_at'] > since

    floor = {
        stage: max(since, last_fault_at[stage], interventions.get(stage, since))
        for stage, since in faults.items()
    }
    advanced['post_action_verified'] = []
    if faults and advanced['status'] == 'progressing' and moved('raw_ack', max(floor.values())) and all(
        (stages['mac_runtime']['state'] == 'ready' and stages['mac_runtime']['observed_at'] > since and moved('capture', since))
        if stage == 'mac_runtime' else moved(stage, since)
        for stage, since in floor.items()
    ):
        events.append('recovered' if interventions else 'progress_resumed')
        advanced['post_action_verified'] = sorted(interventions)
        faults.clear()
        interventions.clear()
        last_fault_at.clear()
        candidate_planned = False
    elif faults and advanced['status'] in ('progressing', 'idle', 'waiting'):
        advanced.update(status='recovery_pending', reason='post_detection_progress_unproven')

    next_state['candidate_planned'] = candidate_planned
    advanced['events'] = events
    advanced['incident_open'] = bool(faults)
    advanced['recheck_stages'] = sorted(faults)
    advanced['tracking_status'] = 'available'
    advanced['tracking_reason'] = None
    advanced['action'] = _select_action(advanced)
    return advanced, next_state

def _json_nesting_excessive(value) -> bool:
    stack = [(value, 1)]
    while stack:
        node, depth = stack.pop()
        if depth > _MAX_JSON_NESTING:
            return True
        if isinstance(node, dict):
            stack.extend((child, depth + 1) for child in node.values())
        elif isinstance(node, list):
            stack.extend((child, depth + 1) for child in node)
    return False


def _read_bounded_json(path: str, *, no_follow: bool = False) -> tuple[object | None, str | None]:
    flags = os.O_RDONLY | os.O_NONBLOCK
    if no_follow:
        flags |= os.O_NOFOLLOW
    try:
        fd = os.open(path, flags)
    except FileNotFoundError:
        return None, 'input_missing'
    except OSError:
        return None, 'input_unavailable'
    try:
        try:
            info = os.fstat(fd)
        except OSError:
            return None, 'input_unavailable'
        if not stat.S_ISREG(info.st_mode):
            return None, 'input_not_regular'
        chunks = []
        total = 0
        while total <= MAX_BYTES:
            try:
                chunk = os.read(fd, MAX_BYTES + 1 - total)
            except (BlockingIOError, OSError):
                return None, 'input_unavailable'
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
            if total > MAX_BYTES:
                return None, 'input_too_large'
        data = b''.join(chunks)
    finally:
        os.close(fd)
    try:
        decoded = json.loads(data.decode('utf-8'))
    except (ValueError, RecursionError):
        return None, 'malformed_json'
    if _json_nesting_excessive(decoded):
        return None, 'malformed_json'
    return decoded, None


def _same_path(left: str, right: str) -> bool:
    if os.path.realpath(os.path.abspath(left)) == os.path.realpath(os.path.abspath(right)):
        return True
    try:
        left_stat = os.stat(left)
        right_stat = os.stat(right)
    except OSError:
        return False
    return (left_stat.st_dev, left_stat.st_ino) == (right_stat.st_dev, right_stat.st_ino)


def _fsync_directory(state_dir: str) -> None:
    dir_fd = os.open(state_dir, os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)


def _write_state_file_and_sync(state_dir: str, state_path: str, state: dict) -> None:
    temp_name = None
    try:
        with tempfile.NamedTemporaryFile(
            mode='w', encoding='utf-8', dir=state_dir, prefix='.raw-health.', delete=False
        ) as handle:
            temp_name = handle.name
            handle.write(json.dumps(state, sort_keys=True, separators=(',', ':')))
            handle.write('\n')
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_name, state_path)
        temp_name = None
        _fsync_directory(state_dir)
    finally:
        if temp_name is not None:
            try:
                os.unlink(temp_name)
            except OSError:
                pass


def _rollback_state_write(state_dir: str, state_path: str, previous_state: dict, state_exists: bool) -> None:
    try:
        if state_exists:
            _write_state_file_and_sync(state_dir, state_path, previous_state)
        else:
            try:
                os.unlink(state_path)
            except FileNotFoundError:
                pass
            _fsync_directory(state_dir)
    except OSError:
        pass


def _write_state_atomic(
    state_dir: str,
    state_path: str,
    state: dict,
    previous_state: dict,
    state_exists: bool,
) -> bool:
    try:
        _write_state_file_and_sync(state_dir, state_path, state)
        return True
    except OSError:
        _rollback_state_write(state_dir, state_path, previous_state, state_exists)
        return False


def run(snapshot_path, state_dir, now: int) -> dict:
    """Read one snapshot and the durable incident state, then emit one report."""

    snapshot_path = os.fspath(snapshot_path)
    state_dir = os.fspath(state_dir)
    state_path = os.path.join(state_dir, STATE_FILE)
    lock_path = os.path.join(state_dir, LOCK_FILE)

    if _same_path(snapshot_path, state_path) or _same_path(snapshot_path, lock_path):
        return _gross_unknown('input_alias_rejected')

    payload, read_error = _read_bounded_json(snapshot_path)
    if read_error is not None:
        report = _gross_unknown(read_error)
    else:
        report = assess(payload, now)

    if not os.path.isdir(state_dir):
        return _mark_state_unavailable(report)

    lock_flags = os.O_RDWR | os.O_CREAT
    lock_flags |= os.O_NOFOLLOW
    try:
        lock_fd = os.open(lock_path, lock_flags, 0o600)
    except OSError:
        return _mark_state_unavailable(report)

    try:
        try:
            lock_info = os.fstat(lock_fd)
        except OSError:
            return _mark_state_unavailable(report)
        if not stat.S_ISREG(lock_info.st_mode):
            return _mark_state_unavailable(report)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            return _mark_state_unavailable(report)

        state, state_read_error = _read_bounded_json(state_path, no_follow=True)
        state_exists = state_read_error is None
        if state_read_error == 'input_missing':
            state = _empty_state()
        elif state_read_error is not None or not _valid_state(state, now):
            return _mark_state_unavailable(report)

        advanced, next_state = advance(report, state, now)
        if advanced.get('incident_open') is None:
            return advanced
        if next_state != state or not state_exists:
            if not _write_state_atomic(state_dir, state_path, next_state, state, state_exists):
                return _mark_state_unavailable(report)
        return advanced
    finally:
        os.close(lock_fd)

def _internal_error_report() -> dict:
    report = _gross_unknown('internal_error')
    report['incident_open'] = None
    return report


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('snapshot')
    parser.add_argument('state_dir')
    parser.add_argument('--at', type=int)
    args = parser.parse_args(argv)

    now = int(time.time()) if args.at is None else args.at
    try:
        report = run(args.snapshot, args.state_dir, now)
    except Exception:
        report = _internal_error_report()
    print(json.dumps(report, sort_keys=True))
    if report.get('status') == 'stalled':
        return 1
    if report.get('status') in ('unknown', 'recovery_pending'):
        return 3
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
