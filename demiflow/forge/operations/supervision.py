"""Explicit supervision of a single top-level execution. Never creates a new run."""
from pathlib import Path
import subprocess
import sys
import time

from demiflow.forge import delegation
from demiflow.forge.runs import manager as runs
from demiflow.forge.runs.context import control_state
from demiflow.forge.schema import ForgeError
from demiflow.forge.workflows import manager as workflows


def identity(root, kind, target, host, action):
    if kind == 'workflow':
        return workflows.supervision_identity(root, target, host, action)
    if kind != 'run':
        raise ForgeError('Expected run or workflow', code='invalid_request')
    host.run_authority(root, action).require(root, action)
    return runs.supervision_identity(root, target)


def view(root, kind, target, *, host):
    root = Path(root).absolute()
    observed = identity(root, kind, target, host, 'read')
    receipt = delegation.read(root, kind, target)
    # Only advertise the combined one-click delegation when both rights still apply.
    receipt['available_actions'] = []
    try:
        domain = host.supervision_domain()
        if receipt['status'] == 'watching':
            if receipt['host'] == domain and observed == (receipt['attempt'], receipt['digest']):
                receipt['available_actions'].append('revoke')
        else:
            for permission in ('run_submit', 'run_control'):
                if kind == 'run':
                    host.run_authority(root, permission).require(root, permission)
                elif identity(root, kind, target, host, permission) != observed:
                    return receipt
            receipt['available_actions'].append('delegate')
    except PermissionError:
        pass
    return receipt


def revoke(root, kind, target, *, host, grant_id, expected_attempt):
    identity(root, kind, target, host, 'read')
    current = delegation.read(root, kind, target)
    if (current.get('id') != grant_id or type(expected_attempt) is not int
            or current.get('attempt') != expected_attempt):
        raise ForgeError('Delegation changed', code='conflict')
    if current['host'] != host.supervision_domain():
        raise PermissionError('Different supervision host')
    if current['status'] == 'revoked':
        return current
    return delegation.update(root, kind, target, grant_id, attempt=expected_attempt, status='revoked')


def delegate(root, kind, target, *, host, expected_attempt, expected, expires_in, max_resumes, reconcile=False):
    root = Path(root).absolute()
    observed = identity(root, kind, target, host, 'read')
    for enabled, action in ((max_resumes, 'run_submit'), (reconcile, 'run_control')):
        if enabled and identity(root, kind, target, host, action) != observed:
            raise ForgeError('Attempt changed', code='conflict')
    if observed != (expected_attempt, expected):
        raise ForgeError('Attempt or digest changed', code='conflict')
    domain = host.supervision_domain()
    receipt = delegation.issue(root, kind, target, attempt=expected_attempt, digest=expected, host=domain,
                           binding=host.supervision_binding(root, kind, target), expires_in=expires_in,
                           max_resumes=max_resumes, reconcile=reconcile)
    script = host.supervision_launcher or Path(__file__).with_name('watch.py')
    subprocess.Popen([sys.executable, '-I', '-B', str(script), domain], cwd=Path(script).parent,
                     stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                     start_new_session=True, close_fds=True)
    return receipt


def step(grant, host):
    """One observation and at most one action. Idle/unchanged reads leave no receipt writes."""
    root, kind, target = Path(grant['root']), grant['kind'], grant['target']
    attempt, ticket = grant['attempt'], grant['id']
    now = time.time()

    def record(**fields):
        return delegation.update(root, kind, target, ticket, attempt=attempt, **fields)

    if grant['expires_at'] <= now:
        return record(status='expired')
    if grant.get('pending'):
        return record(status='blocked', reason='action_unconfirmed')
    if grant['next_at'] > now:
        return
    if host.supervision_domain() != grant['host']:
        raise PermissionError('Supervision host changed')
    if kind == 'run':
        read = host.run_authority(root, 'read')
        read.require(root, 'read')
        _, value = control_state(root, target)
        state = value['state']
        status = state['status']
        if state['attempt'] != attempt:
            return record(status='blocked', reason='attempt_changed')
        if state.get('cancel_requested_at') or status in {'cancelled', 'stopping'}:
            return record(status='stopped', reason='cancel_requested')
        if status in runs.ACTIVE:
            if runs.process_matches(state.get('supervisor')):
                return
            # No worker identity yet may simply mean that the Supervisor is launching.
            if not state.get('supervisor') and now - state.get('started_at', grant['issued_at']) < 30:
                return
        if runs.supervision_identity(root, target) != (attempt, grant['digest']):
            return record(status='blocked', reason='identity_changed')
        if status == 'prepared' and grant.get('prepared') == attempt:
            return runs.start(root, target, expected=grant['digest'], expected_attempt=attempt,
                              authority=host.run_authority(root, 'run_submit'), ticket=ticket)
        if status == 'prepared':
            return
        needs_reconcile = status in runs.ACTIVE
    else:
        view = workflows.supervision_state(root, target, host)
        if (view['current_attempt'], view['digest']) != (attempt, grant['digest']):
            return record(status='blocked', reason='identity_changed')
        if view['stop_requested']:
            return record(status='stopped', reason='cancel_requested')
        status = view['status']
        needs_reconcile = view['needs_reconcile']
        if not needs_reconcile and status not in {'interrupted', 'failed', 'cancelled', 'succeeded'}:
            return
    if status in {'succeeded', 'cancelled'}:
        if kind == 'run' and (state.get('usage_complete') is not True or state.get('cleanup') != 'complete'):
            return record(status='blocked', reason='accounting_or_cleanup_unconfirmed')
        return record(status='finished', reason=status)
    if needs_reconcile:
        if not grant['reconcile'] or grant['last_action'] == 'reconcile':
            return record(status='blocked', reason='reconciliation_required')
        if kind == 'run':
            return runs.reconcile(root, target, expected_attempt=attempt, ticket=ticket,
                                  authority=host.run_authority(root, 'run_control'))
        return workflows.reconcile_workflow_run(root, target, expected_attempt=attempt, ticket=ticket, host=host)
    if not grant['remaining']:
        return record(status='blocked', reason='resume_allowance_exhausted')
    if kind == 'run':
        runs.check_automatic_resume(root, target, attempt)
    elif status != 'interrupted':
        return record(status='blocked', reason='not_technical_interruption')
    if grant['reason'] != 'backoff':
        return record(next_at=now + 2 ** (1 + grant['max_resumes'] - grant['remaining']), reason='backoff')
    if kind == 'run':
        return runs.resume(root, target, expected=grant['digest'], expected_attempt=attempt, ticket=ticket,
                           authority=host.run_authority(root, 'run_submit'))
    return workflows.resume_workflow_run(root, target, expected_attempt=attempt, ticket=ticket, host=host)
