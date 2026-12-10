"""Actual probe writes use one original staging grant across physical owners."""
from contextlib import closing
from dataclasses import asdict
import json
import subprocess
import sys
import time

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.objects import RunArtifactStore
from demiflow.execution.storage.staging import (
    StagingLease, execute_host_write_probe, finish_host_write_probe,
    prepare_host_write_probe, recover_staging, staging_paths,
)
from test_module_14_material_closure import put
from test_runtime_v3_artifact_accounting import consumed, store_fixture


def prepare(store):
    challenge = put(store, bytes(range(32)))
    command, owner = prepare_host_write_probe(store, host_id='local', challenge_ref=challenge,
        bounds=store._bounds, deadline=time.monotonic() + 10)
    return challenge, command, owner


def target(store, command):
    with closing(RunArtifactStore(root=store.root, store_id=store.store_id, journal=None,
                                  bounds=store._bounds, readonly=True)) as view:
        return execute_host_write_probe(view, command, host_id='local', deadline=time.monotonic() + 10)


def test_actual_other_process_writes_then_driver_crossreads_and_settles(tmp_path):
    with store_fixture(tmp_path) as (run, store, _):
        challenge, command, owner = prepare(store)
        assert consumed(run) == 64
        original_slots = store.open_file_slots
        payload = dict(root=str(store.root), store_id=store.store_id,
                       bounds=asdict(store._bounds), command=command)
        process = subprocess.run([sys.executable, '-B', '-c', '''
import json,sys,time
from pathlib import Path
from contextlib import closing
from demiflow.execution.contracts.dataflow import Bounds
from demiflow.execution.storage.objects import RunArtifactStore
from demiflow.execution.storage.staging import execute_host_write_probe
p=json.load(sys.stdin)
with closing(RunArtifactStore(root=Path(p['root']),store_id=p['store_id'],journal=None,
        bounds=Bounds(**p['bounds']),readonly=True)) as store:
    result=execute_host_write_probe(store,p['command'],host_id='local',deadline=time.monotonic()+5)
print(json.dumps(result))
'''], input=json.dumps(payload), text=True, capture_output=True, timeout=10)
        assert process.returncode == 0, process.stderr
        result = json.loads(process.stdout)
        _, pending = staging_paths(store.root, store.store_id, command['operation_id'])
        assert pending.read_bytes() == bytes(range(32))
        assert finish_host_write_probe(owner, result, deadline=time.monotonic() + 5) == challenge
        assert finish_host_write_probe(owner, result, deadline=time.monotonic() + 5) == challenge
        assert consumed(run) == challenge.size_bytes
        assert not list(store._staging.iterdir())
        assert store.open_file_slots == original_slots
        store.close()


def test_unknown_probe_retains_charge_and_original_recovery_blocks_late_writer(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        challenge, command, owner = prepare(store)
        target(store, command)  # Simulate losing the successful target reply.
        assert consumed(run) == 64
        path, pending = staging_paths(store.root, store.store_id, command['operation_id'])
        lease = StagingLease.claim(path, owner.inode)
        assert lease is not None
        try:
            recover_staging(port._action, bounds=store._bounds, deadline=time.monotonic() + 5)
            assert consumed(run) == 64 and pending.exists()
        finally:
            lease.close()
        recover_staging(port._action, bounds=store._bounds, deadline=time.monotonic() + 5)
        assert consumed(run) == challenge.size_bytes
        assert not path.exists() and not pending.exists()
        with pytest.raises(FileNotFoundError):
            target(store, command)
        assert not pending.exists() and consumed(run) == challenge.size_bytes
        store.close()


def test_probe_timeout_and_bad_crossread_never_refund_original_grant(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        challenge, command, owner = prepare(store)
        with pytest.raises(DataflowError, match='DEADLINE_EXCEEDED'):
            execute_host_write_probe(store, command, host_id='local', deadline=time.monotonic() - 1)
        assert consumed(run) == 64
        result = target(store, command)
        _, pending = staging_paths(store.root, store.store_id, command['operation_id'])
        pending.write_bytes(b'x' * 32)
        with pytest.raises(DataflowError, match='cross-host read'):
            finish_host_write_probe(owner, result, deadline=time.monotonic() + 5)
        assert consumed(run) == 64
        recover_staging(port._action, bounds=store._bounds, deadline=time.monotonic() + 5)
        assert consumed(run) == challenge.size_bytes
        store.close()


def test_probe_invalid_original_challenge_leaves_no_owner_or_grant(tmp_path):
    with store_fixture(tmp_path) as (run, store, _):
        challenge = put(store, b'not32')
        before = consumed(run)
        with pytest.raises(DataflowError, match='32-byte challenge'):
            prepare_host_write_probe(store, host_id='local', challenge_ref=challenge,
                                     bounds=store._bounds, deadline=time.monotonic() + 5)
        assert consumed(run) == before
        assert not list(store._staging.iterdir())
        store.close()
