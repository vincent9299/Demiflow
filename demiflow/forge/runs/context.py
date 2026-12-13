"""Pure, bounded operational context and read-only control/snapshot facts for Forge runs."""
from __future__ import annotations

from contextlib import ExitStack, contextmanager
from pathlib import Path
import re
import base64
import json
from demiflow.forge import project_workspace as ws
import time

from demiflow.execution.host.inspection import (OBSERVATION_COUNT, RunReadError, latest as telemetry_latest,
                                                read_run, series as telemetry_series)
from demiflow.forge.platform import bounded_json, content_digest
from demiflow.forge.runs.authority import LocalAuthority
from demiflow.forge.schema import ForgeError

VERSION = 'demiflow_workbench_run_context_v1'
MAX_BYTES = 65536
MAX_READS = 8
MAX_REFERENCES = 32
MAX_SECONDS = 10


class ObservationResetRequired(ForgeError):
    def __init__(self, reason):
        super().__init__('Observation page must be reset: ' + reason, code='conflict')
        self.reset_required = True
        self.reason = reason


@contextmanager
def _reading(root, run_id, *, deadline=None, cursor=None):
    from demiflow.forge.runs import manager as runs
    with ExitStack() as stack:
        try:
            target = runs.directory(root, run_id)
            reader = stack.enter_context(read_run(target, deadline=deadline))
        except (OSError, ForgeError, RunReadError) as exc:
            if cursor:
                raise ObservationResetRequired('history_unavailable') from exc
            if isinstance(exc, RunReadError):
                raise ForgeError(str(exc), code=exc.code or 'operation_rejected') from exc
            raise
        try:
            yield target, reader
        except RunReadError as exc:
            raise ForgeError(str(exc), code=exc.code or 'operation_rejected') from exc


def context_facts(root, run_id, *, attempt=None, deadline=None):
    """A <=4 KiB projection of native facts. No reconciliation or code execution."""
    if attempt is not None and (type(attempt) is not int or not 1 <= attempt <= 32):
        raise ForgeError('Invalid attempt', code='invalid_request')
    with _reading(root, run_id, deadline=deadline) as (_, reader):
        identity = reader.manifest_identity()
        if (identity['root'] != str(Path(root).absolute()) or identity['run_id'] != run_id
                or type(identity['digest']) is not str
                or not re.fullmatch(r'[0-9a-f]{64}', identity['digest'])
                or type(identity['format']) is not str):
            raise ForgeError('Run context identity differs', code='conflict')
        selected, current = reader.state_projection(attempt)
        result = dict(run_id=run_id, attempt=selected['attempt'], current_attempt=current['attempt'],
                      historical=selected['attempt'] != current['attempt'], seal_digest=identity['digest'],
                      source_format=identity['format'], state=selected)
        bounded_json(result, 4096)
        return result


def control_state(root, run_id):
    from demiflow.forge.runs import manager as runs
    with _reading(root, run_id) as (target, reader):
        summary = reader.runtime_summary()
        if summary is None:
            return runs._load(root, run_id, detail='identity')[0:2]
        if summary['root'] != str(Path(root).absolute()) or summary['run_id'] != run_id:
            raise ForgeError('Run projection identity differs')
        state, _ = reader.state()
        return target, {'state': state, 'managed': True}


def snapshot(root, run_id, *, attempt=None, revision=None):
    from demiflow.forge.runs import manager as runs
    with _reading(root, run_id) as (target, reader):
        summary = reader.runtime_summary()
        if summary is None:
            return dict(
                run_id=run_id,
                availability='unsupported',
                reason='historical_runtime_contract',
            )
        if summary['root'] != str(Path(root).absolute()) or summary['run_id'] != run_id:
            raise ForgeError('Run projection identity differs')
        state, current = reader.state(attempt)
        attempt = state['attempt']
        action_sequence = reader.action_sequence(attempt)
        observation_revision, observation_count, node_sequence = reader.observation_revision(attempt)
        observations = reader.observation_summaries(attempt)
        outputs = []
        for name, spec in summary['outputs'].items():
            projection = reader.output_projection(attempt, spec['action_id'])
            retained = projection['retained_from_attempt']
            status = ('committed' if projection['committed'] else
                      ('writing' if state['status'] in runs.ACTIVE and not projection['failed'] else 'unknown')
                      if projection['has_intent'] else 'not_started')
            training = reader.training_outputs(retained or attempt, spec['action_id'])
            ref = projection['result_ref']
            outputs.append(
                dict(
                    name=name,
                    **spec,
                    status=status,
                    **({'training': training} if training else {}),
                    retained_from_attempt=retained,
                    result=({'ref': ref, 'location_id': spec['location_id']} if ref else None),
                    result_digest=content_digest(ref) if ref else None,
                )
            )
    telemetry = telemetry_latest(target, attempt)
    alive = (
        runs.process_matches(state.get('supervisor'))
        if attempt == current and state['status'] in runs.ACTIVE
        else None
    )
    sample = telemetry.get('sample') or {}
    current_revision = content_digest(
        dict(
            state=state,
            actions=action_sequence,
            nodes=observation_revision,
            training=[output['training'] for output in outputs if 'training' in output],
            telemetry=[sample.get('epoch'), sample.get('sequence')],
            supervisor_alive=alive,
        )
    )
    freshness = dict(telemetry_age_s=telemetry.get('age_s'), supervisor_alive=alive)
    if revision == current_revision:
        return dict(
            run_id=run_id,
            attempt=attempt,
            revision=current_revision,
            unchanged=True,
            freshness=freshness,
        )
    result = dict(
        format='demiflow_forge_runtime_v1',
        availability='available',
        run_id=run_id,
        attempt=attempt,
        current_attempt=current,
        revision=current_revision,
        state=state,
        status=state['status'],
        entry=summary['entry'],
        digest=summary['digest'],
        limits=summary['limits'],
        outputs=outputs,
        observations=observations[:64],
        observations_truncated=len(observations) > 64,
        telemetry=telemetry,
        supervisor_alive=alive,
        freshness=freshness,
        action_sequence=action_sequence,
        node_sequence=node_sequence,
        observation_revision=observation_revision,
        observation_count=observation_count,
    )
    bounded_json(result, 128 * 1024)
    return result


def diagnosis(view):
    """Bounded facts only. Never pass parameters, control paths, model text or raw errors to an Agent."""
    if view.get('availability') != 'available':
        return {'availability': 'unsupported'}
    state, status = view['state'], view['status']
    usage = state.get('usage') or {}
    limits = view['limits']
    blockers = []
    if view['attempt'] != view['current_attempt']:
        blockers.append('historical')
    if status not in {'interrupted', 'failed'} or status == 'failed' and not state.get('recoverable'):
        blockers.append('not_technical_interruption')
    if state.get('cancel_requested_at'):
        blockers.append('cancel_requested')
    if state.get('usage_complete') is not True:
        blockers.append('usage_unconfirmed')
    if state.get('cleanup') != 'complete' or not state.get('execution_stopped'):
        blockers.append('cleanup_or_exit_unconfirmed')
    if any(o['status'] == 'unknown' for o in view['outputs']):
        blockers.append('publication_unconfirmed')
    remaining = {}
    for key, limit, factor in [('elapsed_ms', 'timeout_s', 1000), ('output_bytes', 'max_output_bytes', 1)]:
        if key in usage and limit in limits:
            remaining[key] = max(0, limits[limit] * factor - usage[key])
            if remaining[key] == 0:
                blockers.append('budget_exhausted')
    reason = state.get('reason')
    if reason not in {'cancelled', 'supervisor_stopped', 'supervisor_lost', 'launch_failed', 'owned_processes_unconfirmed',
                      'timeout_budget', 'output_disk_budget', 'memory_budget', 'cpu_budget'}:
        reason = 'unknown'
    error = state.get('error')
    error_type = error.get('type') if isinstance(error, dict) else None
    if not isinstance(error_type, str) or not re.fullmatch(r'[A-Za-z_][A-Za-z_0-9]{0,63}', error_type):
        error_type = None
    actions = []
    if view['attempt'] == view['current_attempt']:
        if status in {'running', 'starting'}:
            actions.append('cancel')
        if status == 'prepared':
            actions.append('start')
        if status != 'prepared' and (state.get('cleanup') == 'pending' or view['supervisor_alive'] is False):
            actions.append('reconcile')
        if not blockers:
            actions.append('resume')
    return dict(availability='available', status=status, revision=view['revision'],
                error_type=error_type, requestable=actions, last_update=state.get('updated_at'),
                wait_reason='unknown', in_flight_requests=None, confirmed_progress=None,
                state_revision=state['revision'], seal_digest=view['digest'], attempt=view['attempt'],
                current_attempt=view['current_attempt'], freshness=view['freshness'], reason=reason,
                returncode=state.get('returncode'), usage_complete=state.get('usage_complete'),
                cleanup=state.get('cleanup'), cost=None, remaining=remaining,
                limits={k: v for k, v in limits.items() if type(v) in (int, float)},
                usage={k: usage[k] for k in ('elapsed_ms', 'output_bytes') if k in usage},
                progress=[{k: n[k] for k in ('node_id', 'state', 'rows_input', 'rows_output', 'calls',
                          'errors', 'elapsed_s') if k in n} for n in view['observations'][:16]],
                observation_revision=view['observation_revision'],
                outputs=[dict(status=o['status'], result_digest=o['result_digest'],
                              retained_from_attempt=o['retained_from_attempt']) for o in view['outputs'][:16]],
                truncated=view['observations_truncated'] or len(view['observations']) > 16 or len(view['outputs']) > 16,
                resume_blockers=blockers, admission_required=True)


def query(root, run_id, *, attempt=None, logs=False, offset=0, max_bytes=MAX_BYTES, authority=None):
    if (type(logs) is not bool or type(offset) is not int or not 0 <= offset < 2**64
            or type(max_bytes) is not int or not 4096 <= max_bytes <= MAX_BYTES):
        raise ForgeError('Invalid context budget or log selector', code='invalid_request')
    from demiflow.forge import operation_budget
    from demiflow.forge.runs import tools
    from demiflow.forge.runs import manager as run_manager
    root = Path(root).absolute()
    authority = authority if authority is not None else LocalAuthority(str(root))
    deadline = time.monotonic() + MAX_SECONDS
    response = dict(format=VERSION, owner='project_run', observed_at=time.time(), atomic_snapshot=False,
                    facts=[], references=[], diagnostics=[], coverage=['run_identity', 'run_state'],
                    excluded=['engineering_document_delivery', 'notebook', 'sql', 'case', 'development_receipts'],
                    budget=dict(bytes=max_bytes, reads=MAX_READS, references=MAX_REFERENCES, seconds=MAX_SECONDS),
                    reads=0, complete=False)

    def check():
        if time.monotonic() >= deadline or response['reads'] >= MAX_READS:
            raise ForgeError('Context deadline/read budget exceeded', code='resource_limit')
        operation_budget.check()
        authority.require(root, 'read')

    with operation_budget.scope(deadline=deadline):
        check()
        facts = context_facts(root, run_id, attempt=attempt, deadline=deadline)
        response['reads'] += 1
        ref = dict(owner='pipeline_run', kind='run_attempt', run_id=run_id, attempt=facts['attempt'],
                   version=facts['state']['revision'], seal_digest=facts['seal_digest'],
                   source_format=facts['source_format'], observed_at=time.time(), historical=facts['historical'])
        response['references'].append(ref)
        response['facts'].append(dict(source=0, value=facts))
        check()
        response['reads'] += 1
        live = snapshot(root, run_id, attempt=facts['attempt'])
        evidence = diagnosis(live)
        if len(bounded_json(evidence, MAX_BYTES)) + len(bounded_json(response, MAX_BYTES)) + 512 <= max_bytes:
            response['operations'] = evidence
            response['coverage'].append('runtime_observations')
        else:
            response['diagnostics'].append(dict(section='operations', reason='budget_exhausted'))
        descriptions = tools.describe()
        if len(bounded_json(descriptions, 24576)) + len(bounded_json(response, MAX_BYTES)) + 1024 <= max_bytes:
            response['tools'] = descriptions
            response['coverage'].append('run_tools')
        else:
            response['diagnostics'].append(dict(section='run_tools', reason='requires_separate_read', operation='run tools'))
        if logs:
            check()
            remaining = max_bytes - len(bounded_json(response, MAX_BYTES)) - 2048
            if remaining < 6:
                response['diagnostics'].append(dict(section='logs', reason='budget_exhausted', next_offset=offset))
            else:
                page = run_manager.logs(root, run_id, attempt=facts['attempt'], offset=offset,
                                        limit=min(4096, remaining // 6))
                response['reads'] += 1
                response['references'].append(dict(ref, kind='run_log_page', observed_at=time.time(), offset=offset,
                                                    next_offset=page['next_offset']))
                response['facts'].append(dict(source=1, value=page))
                response['coverage'].append('run_log_page')
        response['complete'] = not response['diagnostics']
        bounded_json(response, max_bytes)
        return response


def observations(root, run_id, *, attempt, node_id=None, action_id=None, cursor=None, limit=32):
    """One 96KiB occurrence page, pinned to an explicit observation revision."""
    if type(limit) is not int or not 1 <= limit <= 64 or type(attempt) is not int:
        raise ForgeError('Invalid observation page', code='invalid_request')
    for value in (node_id, action_id):
        if value is not None and (type(value) is not str or not 1 <= len(value) <= 64 or any(ord(c) < 32 for c in value)):
            raise ForgeError('Invalid observation selector', code='invalid_request')
    decoded = None
    after = None
    if cursor:
        if type(cursor) is not str or len(cursor) > 2048:
            raise ForgeError('Observation cursor exceeds budget', code='invalid_request')
        try:
            decoded = json.loads(base64.b64decode(cursor, altchars=b'-_', validate=True))
            if type(decoded) is not dict or set(decoded) != {'v', 'binding', 'observation_revision', 'after'} or decoded['v'] != 1:
                raise ValueError('Invalid cursor format')
            after = decoded['after']
            if (type(after) is not list or len(after) != 3 or type(after[0]) is not str
                    or type(after[1]) is not str or type(after[2]) is not int
                    or not 1 <= len(after[0]) <= 64 or not 1 <= len(after[1]) <= 64 or not 0 <= after[2] < OBSERVATION_COUNT):
                raise ValueError('Invalid position')
        except (ValueError, KeyError, TypeError, RecursionError) as exc:
            raise ObservationResetRequired('cursor_invalid') from exc
    with _reading(root, run_id, cursor=cursor) as (target, reader):
        identity = reader.manifest_identity()
        if (identity['root'] != str(Path(root).absolute()) or identity['run_id'] != run_id
                or type(identity['digest']) is not str or len(identity['digest']) != 64):
            if cursor:
                raise ObservationResetRequired('sealed_identity_changed')
            raise ForgeError('Run observation seal belongs to a different project', code='conflict')
        _, control = ws.load_workspace_control(root)
        binding = dict(workspace_id=ws.workspace_id(root, control),
                       project_root_digest=content_digest(str(Path(root).absolute())),
                       run_id=run_id, attempt=attempt, seal_digest=identity['digest'],
                       node_id=node_id, action_id=action_id)
        if decoded is not None and decoded['binding'] != binding:
            raise ObservationResetRequired('cursor_binding_changed')
        if not reader.observations_supported():
            if cursor:
                raise ObservationResetRequired('historical_observation_contract')
            return dict(run_id=run_id, attempt=attempt, observations=[], availability='unsupported',
                        reason='historical_observation_contract', scope='correlated_node_observations', has_more=False)
        try:
            reader.state(attempt)
        except RunReadError as exc:
            if cursor:
                raise ObservationResetRequired('attempt_history_unavailable') from exc
            raise
        revision, count, _ = reader.observation_revision(attempt)
        if decoded is not None and decoded['observation_revision'] != revision:
            raise ObservationResetRequired('observations_changed')
        page_scope = reader.observation_scope(attempt, node_id=node_id, action_id=action_id)
        result = dict(format='demiflow_forge_node_observation_page_v1', run_id=run_id, attempt=attempt,
                      node_id=node_id, action_id=action_id, binding=binding, observation_revision=revision,
                      observations=[], availability='available', scope='correlated_node_observations',
                      cursor=None, has_more=False, coverage='one_page_at_observation_revision',
                      attempt_observation_count=count)
        if page_scope is not None:
            result.update(page_scope)
        rows = result['observations']
        used = len(bounded_json(result, 96 * 1024)) + 2064
        last = after
        for row in reader.observation_rows(attempt, node_id=node_id, action_id=action_id, after=after, limit=limit + 1):
            size = len(bounded_json(row, 16384)) + 1
            if len(rows) == limit or used + size > 96 * 1024:
                result['has_more'] = True
                break
            rows.append(row)
            used += size
            last = [row['action_id'], row['node_id'], row['occurrence']]
        if last:
            encoded = bounded_json(dict(v=1, binding=binding, observation_revision=revision, after=last), 1536)
            result['cursor'] = base64.urlsafe_b64encode(encoded).decode()
            if len(result['cursor']) > 2048:
                raise ForgeError('Observation cursor exceeds encoding budget', code='resource_limit')
        bounded_json(result, 96 * 1024)
        return result


def events(root, run_id, *, attempt=None, cursor=None, limit=100):
    if type(limit) is not int or not 1 <= limit <= 100:
        raise ForgeError('Invalid control event page size', code='invalid_request')
    with _reading(root, run_id) as (target, reader):
        state, _ = reader.state(attempt)
        attempt = state.get('attempt')
        high = reader.control_sequence(attempt)
        if high is None:
            return dict(events=[], availability='unsupported')
        after = 0
        if cursor:
            parts = cursor.split(':')
            if (len(parts) != 3 or parts[:2] != [run_id, str(attempt)]
                    or not parts[2].isdigit() or len(parts[2]) > 20):
                raise ForgeError('Control cursor belongs to a different run or attempt', code='conflict')
            after = int(parts[2])
        if after > high:
            raise ForgeError('Control cursor is outside retained history', code='conflict')
        rows = []
        size = 0
        for sequence, raw in reader.control_events(attempt, after=after, limit=limit):
            size += len(raw.encode())
            if size > 120 * 1024:
                break
            rows.append(dict(sequence=sequence, **json.loads(raw)))
        last = rows[-1]['sequence'] if rows else after
        return dict(
            run_id=run_id, attempt=attempt, events=rows,
            cursor=f'{run_id}:{attempt}:{last}', has_more=last < high,
            gap=False, scope='control_events_only',
        )


def metrics(root, run_id, *, attempt=None, points=600, resolution='raw'):
    with _reading(root, run_id) as (target, reader):
        state, _ = reader.state(attempt)
    return telemetry_series(target, attempt=state.get('attempt'), points=points, resolution=resolution)
