"""Native host admission reaches the ordinary SDK, scheduler and process Worker."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from contextlib import nullcontext
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, RunRef
from demiflow.execution.hosts import remote_session
from demiflow.execution.hosts.endpoints import NativeHostEndpoint
from demiflow.execution.hosts.native_deployment import (
    NativeWorkerDeployment, NativeWorkerHost, native_worker_deployments,
)
from demiflow.execution.hosts.remote_host import observe_host
from demiflow.execution.hosts.run_state import RunResourceState
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from demiflow.execution.seal.sealed_plans import load_execution_plan


_RUN_LIMITS = {'memory_bytes': 256 << 20, 'max_row_bytes': 8192, 'max_batch_bytes': 65536,
               'checkpoint_rows': 2, 'checkpoint_unconfirmed_rows': 4}


def _managed_host(tmp_path):
    shared = tmp_path / 'shared'
    shared.mkdir(exist_ok=True)
    bindings = tmp_path / 'bindings'
    bindings.mkdir(exist_ok=True)
    observation = observe_host('native-test-v1')
    host = remote_session.RemoteHostRef(
        deployment_id=observation.deployment_id, host_id=observation.host_id,
        runtime_revision=observation.runtime_revision, ssh_host='127.0.0.1', ssh_user='worker',
        known_hosts='/unused/known_hosts', identity_file='/unused/id', boot_id=observation.boot_id,
    )
    deployment = NativeWorkerDeployment(host.deployment_id, shared, bindings,
                                        (NativeWorkerHost(host, sys.executable),))
    children = []
    project = Path(__file__).resolve().parents[1]

    def open_local_carrier(reference):
        assert reference == host
        child = subprocess.Popen(
            [sys.executable, '-B', '-m', 'demiflow.execution.hosts.remote_host',
             '--deployment-id', host.deployment_id, '--shared-root', str(shared),
             '--run-bindings-root', str(bindings), '--data-ipv4', '127.0.0.1',
             '--transport-domain', 'test-network'],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=0,
            env={**os.environ, 'PYTHONPATH': str(project), 'DEMIFLOW_RESOURCE_ROOT': str(tmp_path / 'remote-capacity')},
        )
        children.append(child)
        return child

    return deployment, open_local_carrier, children


def _first_action():
    return data.range(2).take_all(max_rows=2, max_bytes=256 << 10)


def _second_action():
    return data.range(32).take_all(max_rows=32, max_bytes=256 << 10)


def _configured_hosts(deployment):
    return ExecutionConfig(worker_host_ref=deployment.reference, workers=1, partitions=1,
                           batch_rows=1, worker_mode='process', memory_bytes=256 << 20)


def _legacy_local_options():
    return _local_execution(workers=1, partitions=1, batch_rows=1,
                                worker_mode='process', memory_bytes=256 << 20)


def test_native_host_deployment_drives_two_actions_through_one_managed_host(tmp_path, monkeypatch):
    deployment, open_local_carrier, children = _managed_host(tmp_path)
    monkeypatch.setattr(remote_session, '_start_transport', open_local_carrier)
    poll = NativeHostEndpoint.poll
    delayed = []

    def poll_with_slow_host_reply(endpoint, *, max_events, deadline_ms):
        if delayed:
            return poll(endpoint, max_events=max_events, deadline_ms=deadline_ms)
        provider = endpoint._connector
        pull = provider.pull

        def slow_first_pull(allocation, *, deadline, admission=None):
            if not delayed:
                delayed.append(allocation)
                time.sleep(.075)
            return pull(allocation, deadline=deadline, admission=admission)

        with monkeypatch.context() as patch:
            patch.setattr(provider, 'pull', slow_first_pull)
            return poll(endpoint, max_events=max_events, deadline_ms=deadline_ms)

    monkeypatch.setattr(NativeHostEndpoint, 'poll', poll_with_slow_host_reply)
    with native_worker_deployments([deployment]), RunContext.start(
            deployment.shared_root / 'run', limits=_RUN_LIMITS, worker_host_ref=deployment.reference
    ) as run, _local_execution(workers=2, partitions=1, worker_mode='process', memory_bytes=256 << 20):
        rows = data.range(4).map(
            lambda row: {'id': row['id'] + 3, 'pid': os.getpid()},
        ).take_all(max_rows=4, max_bytes=256 << 10)
        assert [row['id'] for row in rows] == [3, 4, 5, 6]
        assert all(row['pid'] != os.getpid() for row in rows)
        shuffled = data.range(32).repartition(2, shuffle=True).map(
            lambda row: {'id': row['id'], 'pid': os.getpid()},
        ).take_all(max_rows=32, max_bytes=256 << 10)
        assert sorted(row['id'] for row in shuffled) == list(range(32))
        assert all(row['pid'] != os.getpid() for row in shuffled)
        for action_id in ('action-1', 'action-2'):
            physical = load_execution_plan(run.directory, action_id)['physical']
            assert physical.policy.provider == 'native_remote'
            assert all(entry['status'] == 'acked' for entry in run.journal.execution_commits(action_id))
        assert physical.exchanges
        assert len(children) == 1 and children[0].poll() is None
    assert len(children) == 1 and children[0].poll() is not None
    assert len(delayed) == 1


_CRASH_WITH_ORIGINAL_WORKER = r'''
from contextlib import nullcontext
import json, os, sys
from pathlib import Path
from test_runtime_v3_native_deployment import (
    _configured_hosts, _legacy_local_options, _managed_host, _first_action, _second_action, _RUN_LIMITS,
)
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.hosts import remote_session
from demiflow.execution.hosts.native_deployment import native_worker_deployments
from demiflow.execution.hosts.native_provider import NativeWorkerProvider
from demiflow.execution.pipeline.run_context import RunContext

root, fault, input_style = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
deployment, remote_session._start_transport, _ = _managed_host(root)
reconcile = NativeWorkerProvider.reconcile_claim
finish_publication = DataflowExecution._finish_publication
configured = input_style == 'config'
settings = ({'execution': _configured_hosts(deployment)} if configured
            else {'worker_host_ref': deployment.reference})
local_options = nullcontext() if configured else _legacy_local_options()

def stop(scope, allocation):
    (root / 'scope.json').write_text(json.dumps({'scope': scope, 'allocation': allocation}))
    os._exit(73)

def crash_after_birth(provider, operation, *, deadline):
    if fault == 'before-send' and operation['kind'] == 'ensure_present':
        stop(operation['scope_id'], operation['allocation_id'])
    report = reconcile(provider, operation, deadline=deadline)
    if operation['kind'] == 'ensure_present' and report.get('provider_uid'):
        stop(operation['scope_id'], operation['allocation_id'])
    return report

def crash_after_cut(execution, image):
    if not image.cut.final:
        allocation, worker = next(iter(execution._endpoints.items()))
        stop(worker._scope_id, allocation)
    return finish_publication(execution, image)

with native_worker_deployments([deployment]), RunContext.start(
        deployment.shared_root / 'run', limits=_RUN_LIMITS, **settings
) as run, local_options:
    if fault == 'before-first-action':
        os._exit(73)
    assert _first_action() == [{'id': 0}, {'id': 1}]
    if fault in ('before-send', 'birth'):
        NativeWorkerProvider.reconcile_claim = crash_after_birth
    else:
        DataflowExecution._finish_publication = crash_after_cut
    _second_action()
raise AssertionError('the Driver did not reach the injected crash window')
'''


def _stop_driver(tmp_path, fault, input_style='legacy'):
    project = Path(__file__).resolve().parents[1]
    child = subprocess.run(
        [sys.executable, '-B', '-c', _CRASH_WITH_ORIGINAL_WORKER, str(tmp_path), fault, input_style],
        cwd=project, env={**os.environ, 'PYTHONPATH': os.pathsep.join((str(project), str(project / 'tests')))},
        capture_output=True, text=True, timeout=45,
    )
    assert child.returncode == 73, child.stdout + child.stderr


def test_original_run_can_resume_before_its_first_native_host_contact(tmp_path, monkeypatch):
    _stop_driver(tmp_path, 'before-first-action')
    deployment, open_local_carrier, children = _managed_host(tmp_path)
    monkeypatch.setattr(remote_session, '_start_transport', open_local_carrier)
    directory = deployment.shared_root / 'run'
    journal = RunJournal(directory)
    run_id = journal.recovery_identity()['run_id']
    assert not list(deployment.bindings_root.iterdir())

    with native_worker_deployments([deployment]), RunContext.resume(RunRef(str(directory), run_id)) as run, (
        _local_execution(workers=1, partitions=1, batch_rows=1, worker_mode='process', memory_bytes=256 << 20)
    ):
        assert run.attempt == 2
        assert _first_action() == [{'id': 0}, {'id': 1}]
        published = json.loads((deployment.bindings_root / (run_id + '.json')).read_text())
        assert published['run']['attempt'] == 2 and published['unstarted_hosts'] == []
    assert len(children) == 1 and children[0].poll() is not None
    assert journal.execution_status()['status'] == 'succeeded'


@pytest.mark.parametrize(('fault', 'input_style'), (
    ('before-send', 'legacy'), ('birth', 'legacy'), ('confirmed-cut', 'legacy'), ('confirmed-cut', 'config'),
))
def test_driver_exit_reconciles_original_allocation_before_action_recovery(tmp_path, monkeypatch, fault, input_style):
    _stop_driver(tmp_path, fault, input_style)
    worker = json.loads((tmp_path / 'scope.json').read_text())
    deployment, open_local_carrier, children = _managed_host(tmp_path)
    monkeypatch.setattr(remote_session, '_start_transport', open_local_carrier)
    directory = deployment.shared_root / 'run'
    journal = RunJournal(directory)
    run_id = journal.recovery_identity()['run_id']
    reference = RunRef(str(directory), run_id)
    original = journal.execution_commits('action-1')
    assert original and all(item['status'] == 'acked' for item in original)
    interrupted = journal.execution_commits('action-2')
    assert bool(interrupted) == (fault == 'confirmed-cut')
    assert all(item['status'] == 'acked' for item in interrupted)
    assert [scope['scope_id'] for scope in RunResourceState(journal).unfinished_scopes(run_id)] == [worker['scope']]
    settings = {}
    if input_style == 'config':
        execution = _configured_hosts(deployment)
        stored = journal.recovery_identity()
        assert stored['worker_host_ref'] == stored['execution']['worker_host_ref'] == deployment.reference
        assert stored['native_host_admission'] == 'journal-origin-v1'
        with pytest.raises(RecoveryContractError, match='configuration and Worker deployment differ'):
            RunContext.resume(reference, execution=execution, worker_host_ref='other-host-v1')
        assert journal.execution_status()['attempt'] == 1
        settings = {'execution': execution, 'worker_host_ref': deployment.reference}

    def resume():
        local_options = nullcontext() if input_style == 'config' else _legacy_local_options()
        with native_worker_deployments([deployment]), RunContext.resume(reference, **settings) as run, local_options:
            assert run.attempt == 2
            assert RunResourceState(run.journal).cleanup_complete(worker['scope'])
            assert len(children) == 1 and children[0].poll() is not None
            assert _first_action() == [{'id': 0}, {'id': 1}]
            assert run.journal.execution_commits('action-1') == original
            assert _second_action() == [{'id': value} for value in range(32)]
            assert len(children) == 2 and children[1].poll() is None

    if not interrupted:
        with pytest.raises(DataflowError, match='No committed cut with journal proof'):
            resume()
    else:
        resume()
        assert journal.execution_commits('action-2')[:len(interrupted)] == interrupted

    assert all(child.poll() is not None for child in children)
    assert RunResourceState(journal).unfinished_scopes(run_id) == []
    assert journal.execution_status()['status'] == ('succeeded' if interrupted else 'failed')


def test_unconfirmed_host_closure_cannot_mark_a_run_succeeded(tmp_path, monkeypatch):
    deployment, open_local_carrier, children = _managed_host(tmp_path)
    monkeypatch.setattr(remote_session, '_start_transport', open_local_carrier)

    def reject_closure(session, *, deadline):
        raise DataflowError('UNKNOWN_EFFECT', 'host closure is unconfirmed')

    monkeypatch.setattr(remote_session.HostSession, 'finish_attempt', reject_closure)
    with pytest.raises(DataflowError, match='host closure is unconfirmed'), native_worker_deployments([deployment]), (
        RunContext.start(deployment.shared_root / 'run', limits=_RUN_LIMITS, worker_host_ref=deployment.reference)
    ) as run, _local_execution(workers=1, partitions=1, worker_mode='process', memory_bytes=256 << 20):
        assert _first_action() == [{'id': 0}, {'id': 1}]
    assert run.journal.execution_status()['status'] == 'failed'
    assert len(children) == 1 and children[0].poll() is not None


def test_unknown_native_deployment_ref_is_refused_before_run_initialization(tmp_path):
    run = tmp_path / 'run'
    with pytest.raises(DataflowError, match='Worker deployment is unavailable'), RunContext.start(
            run, worker_host_ref='missing-v1'):
        pytest.fail('run accepted an unknown deployment')
    assert not (run / 'run.sqlite').exists()
