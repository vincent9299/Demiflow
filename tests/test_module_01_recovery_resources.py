"""M01 claim/account integration with real process and Ray exit evidence.

The original 15 fixture seeds prior sender/resource history, including an old
unknown census. Physical exit, 08 recovery, account holds and 15 release gates
are production code; no physical proof or verifier is substituted.
"""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import uuid

import demiflow
import pytest

from demiflow.execution.pipeline import run_context
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.hosts.run_state import RunResourceState
from demiflow.resources.contracts import ResourceError
from test_module_15_child_inventory import original, SCOPE, facts
from test_module_15_unit_exit_recovery import recovery
from test_module_08_unit_exit_fact import full_resource_columns


@pytest.fixture(autouse=True)
def own_checkout():
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])


def close_scope_schema(journal, provider):
    full_resource_columns(journal)
    with journal.execution_guard('next') as db:
        for column, default in [('desired_revision','1'), ('observed_revision','1'), ('close_document','NULL')]:
            db.execute('ALTER TABLE resource_scopes ADD COLUMN ' + column + ' DEFAULT ' + default)
        db.execute("UPDATE resource_scopes SET state='CLOSED', document=json_set(document,'$.provider_binding.provider',?)", (provider,))
        # The shared 15 fixture has only census tables; a real claim also
        # hands off 08's (here empty) original cleanup-intent namespace.
        RunResourceState._ensure_tables(db)
        db.execute("UPDATE runtime_sources SET document=json_set(document,'$.coverage','legacy_unknown') WHERE action_id=?",
            (facts.coverage_key('a'),))


def claim(journal, fence):
    deadline = time.monotonic() + 10
    native = RunJournal(journal.directory, attempt=2, _maintenance_deadline=deadline)
    with run_context._stopped_maintenance(native, None, None, deadline) as native:
        return run_context._claim_and_recover(native, journal.recovery_identity(), fence,
            recover_resources=True, preserve_jobs=False, deadline=deadline)


def test_actual_closed_local_unit_recovery_and_sender_gate(original):
    from demiflow.resources.process_unit import ManagedProcessUnit, _save, process_identity
    from demiflow.resources.local import _provider_uid
    service, journal, _, _ = original
    unit = ManagedProcessUnit(journal.directory.with_name(journal.directory.name + '-driver-resources') / 'units')
    fd, inode = unit.acquire_unit(SCOPE, 'a', 'b' * 64, deadline=time.monotonic()+3)
    process = subprocess.Popen([sys.executable, '-B', '-c', 'import time;time.sleep(.1)'])
    physical = {**process_identity(process.pid), 'unit': inode}
    process.wait(timeout=3)
    _save(unit.directory(SCOPE, 'a') / 'process.json', dict(spec_hash='b'*64, identity=physical))
    with journal.execution_guard('fence') as db:
        db.execute("UPDATE resource_allocations SET document=json_set(document,'$.provider_uid',?)", (_provider_uid(physical),))
    service, journal, _ = recovery(original, child_count=0, legacy=True)
    close_scope_schema(journal, 'local')
    try:
        with pytest.raises(ResourceError) as error:
            claim(journal, 'retry-held')
        assert error.value.code == 'CLEANUP_UNCONFIRMED'
        assert not journal.request_senders_exited(run_id='run', prior_attempt=1, bounds=service._bounds)
        assert not (journal.directory / '.dataflow-store').exists()
        os.close(fd)
        fd = None
        claim(journal, 'retry-exited')
        assert journal.request_senders_exited(run_id='run', prior_attempt=1, bounds=service._bounds)
        assert not run_context._RECOVERY_ACCOUNTS
    finally:
        if fd is not None:
            os.close(fd)


@pytest.fixture
def ray_cluster():
    import ray
    assert not ray.is_initialized()
    with tempfile.TemporaryDirectory(prefix='demiflow-m01-ray-', dir='/tmp') as directory:
        ray.init(num_cpus=2, include_dashboard=False, logging_level='ERROR',
            object_store_memory=80 << 20, namespace='m01-' + uuid.uuid4().hex, _temp_dir=directory)
        try:
            yield ray
        finally:
            ray.shutdown()


@pytest.mark.ray
def test_real_ray_timeout_reuses_original_future_after_new_claim(original, ray_cluster, monkeypatch, tmp_path):
    ray = ray_cluster
    from ray.exceptions import GetTimeoutError
    from test_module_08_ray_resources import OriginalUnitShell
    service, journal, _, _ = original
    actor = OriginalUnitShell.options(name='demiflow-worker-a', num_cpus=.1, memory=16 << 20).remote(
        dict(cache=str(tmp_path / 'unit'), allocation_id='a'), 'b'*64, 'boot-a')
    physical = ray.get(actor.identity.remote(), timeout=15)
    placement = dict(actor_id=actor._actor_id.hex(), ray_namespace=ray.get_runtime_context().namespace,
        ray_cluster_id=ray._private.worker.global_worker.node.cluster_id.hex(),
        expected_spec_hash='b'*64, expected_boot_id='boot-a',
        process_unit=physical['process_unit'], node_id=physical['node_id'])
    ray.get(actor.close.remote(), timeout=5)
    ray.kill(actor, no_restart=True)
    until = time.monotonic() + 10
    while ray._private.state.actors(actor._actor_id.hex())['State'] != 'DEAD':
        assert time.monotonic() < until
        time.sleep(.02)
    with journal.execution_guard('fence') as db:
        db.execute("UPDATE resource_allocations SET document=json_set(document,'$.provider_uid',?,'$.placement',json(?))",
            ('ray-' + 'b'*32, json.dumps(placement)))
    service, journal, _ = recovery(original, child_count=0, legacy=True)
    close_scope_schema(journal, 'ray_core')
    def lost_reply(*args, **kwargs):
        raise GetTimeoutError('original probe response not delivered')
    key = (os.getpid(), str(journal.directory.resolve()), 'run')
    try:
        with monkeypatch.context() as fault:
            fault.setattr(ray, 'get', lost_reply)
            with pytest.raises(ResourceError) as error:
                claim(journal, 'ray-unknown')
            assert error.value.code == 'CLEANUP_UNCONFIRMED'
        account = run_context._RECOVERY_ACCOUNTS[key]
        connector = account.journal._resource_recovery_connector
        pending = connector._physical_probes['a']
        future = pending['future']
        assert future is not None and account.pending()
        assert not journal.request_senders_exited(run_id='run', prior_attempt=1, bounds=service._bounds)
        # The next explicit claim gets a fresh deadline, but not a fresh probe,
        # account, file allowance or physical exit authority.
        claim(journal, 'ray-retry')
        assert pending['future'] is None and not connector._physical_probes
        assert not account.pending() and key not in run_context._RECOVERY_ACCOUNTS
        assert journal.request_senders_exited(run_id='run', prior_attempt=1, bounds=service._bounds)
        assert not (journal.directory / '.dataflow-store').exists()
    finally:
        # Failure diagnostics must not abandon our real task or borrowed slots.
        account = run_context._RECOVERY_ACCOUNTS.get(key)
        if account is not None:
            connector = account.journal._resource_recovery_connector
            connector.observe_process_unit('a', dict(fact=physical['process_unit'], node_id=physical['node_id'],
                spec_hash='b'*64, boot_id='boot-a'), deadline=time.monotonic()+10)
            claim(journal, 'ray-test-cleanup')
