"""Native host admission reaches the ordinary SDK, scheduler and process Worker."""
import os
from pathlib import Path
import subprocess
import sys

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts import remote_session
from demiflow.execution.hosts.native_deployment import (
    NativeWorkerDeployment, NativeWorkerHost, native_worker_deployments,
)
from demiflow.execution.hosts.remote_host import observe_host
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.seal.sealed_plans import load_sealed_plan


def test_native_host_deployment_drives_two_actions_through_one_managed_host(tmp_path, monkeypatch):
    shared = tmp_path / 'shared'
    shared.mkdir()
    bindings = tmp_path / 'bindings'
    bindings.mkdir()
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

    monkeypatch.setattr(remote_session, '_start_transport', open_local_carrier)
    budgets = {'memory_bytes': 256 << 20, 'max_row_bytes': 8192, 'max_batch_bytes': 65536}
    with native_worker_deployments([deployment]), RunContext.start(
            shared / 'run', limits=budgets, worker_host_ref=host.deployment_id) as run, data.local_execution(
            workers=2, partitions=1, worker_mode='process', memory_bytes=256 << 20):
        rows = data.range(4).map(lambda row: {'id': row['id'] + 3, 'pid': os.getpid()}).take_all()
        assert [row['id'] for row in rows] == [3, 4, 5, 6]
        assert all(row['pid'] != os.getpid() for row in rows)
        shuffled = data.range(32).repartition(2, shuffle=True).map(
            lambda row: {'id': row['id'], 'pid': os.getpid()},
        ).take_all()
        assert sorted(row['id'] for row in shuffled) == list(range(32))
        assert all(row['pid'] != os.getpid() for row in shuffled)
        for action_id in ('action-1', 'action-2'):
            physical = load_sealed_plan(run.directory, action_id)['physical']
            assert physical.policy.provider == 'native_remote'
            assert all(entry['status'] == 'acked' for entry in run.journal.execution_commits(action_id))
        assert physical.exchanges
        assert len(children) == 1 and children[0].poll() is None
    assert len(children) == 1 and children[0].poll() is not None


def test_unknown_native_deployment_ref_is_refused_before_run_initialization(tmp_path):
    run = tmp_path / 'run'
    with pytest.raises(DataflowError, match='Worker deployment is unavailable'), RunContext.start(
            run, worker_host_ref='missing-v1'):
        pytest.fail('run accepted an unknown deployment')
    assert not (run / 'run.sqlite').exists()
