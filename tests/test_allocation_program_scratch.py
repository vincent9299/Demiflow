"""Real payload I/O uses only the original allocation/store scratch lifetime."""
from dataclasses import replace
import json
import multiprocessing as mp
import os

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.seal.program_pickle import load_payload
from demiflow.execution.storage.objects import RunArtifactStore
from demiflow.resources.capacity import allocation_envelope, allocation_temporary_file, inherited_envelope
from demiflow.resources.contracts import ResourceError, decode_allocation_envelope
from test_runtime_v3_artifact_accounting import store_fixture


def envelope(root, size=4096, control=None):
    return dict(schema='demiflow.allocation_envelope.v2', allocation_id='original', spec_hash='a'*64,
        cpu_millis=1000, memory_bytes=1<<20, scratch_bytes=size, resource_directory=str(root), control_reserved=control)


def test_envelope_is_closed_frozen_and_legacy_only_observational(tmp_path):
    value = envelope(tmp_path)
    frozen = decode_allocation_envelope(json.dumps(value).encode())
    with pytest.raises(TypeError):
        frozen['scratch_bytes'] = 9000
    old = {k:v for k,v in value.items() if k not in ('schema', 'scratch_bytes', 'control_reserved')}
    with pytest.raises(ResourceError, match='requires allocation envelope v2'):
        decode_allocation_envelope(old)
    assert dict(decode_allocation_envelope(old, allow_legacy=True)) == old
    for field in ('scratch_bytes', 'cpu_millis', 'control_reserved'):
        bad = {**value, field: True}
        with pytest.raises(ResourceError):
            decode_allocation_envelope(bad)
    duplicate = json.dumps(value).replace('"scratch_bytes": 4096', '"scratch_bytes": 4096, "scratch_bytes": 0')
    with pytest.raises(ResourceError):
        decode_allocation_envelope(duplicate.encode())
    with allocation_envelope(value):
        assert inherited_envelope() == frozen


def test_readonly_payload_extent_and_fd_are_released_only_after_real_close(tmp_path):
    from test_program_payload import encoded, loading
    raw, proof = encoded({'payload': b'x' * 100})
    with store_fixture(tmp_path) as (_, writable, _):
        ref = writable.put(iter((raw,)), max_bytes=len(raw), media_type='application/octet-stream')
        store = RunArtifactStore(root=writable.root, store_id=writable.store_id, journal=None,
                                 bounds=writable._bounds, readonly=True)
        original = store.open_file_slots
        try:
            with pytest.raises(DataflowError, match='no original allocation'):
                load_payload(store.read(ref, max_bytes=len(raw)), store=store, payload_ref=ref, bounds=store._bounds, **loading(store, proof))
            with allocation_envelope(envelope(tmp_path / 'allocation', size=len(raw))):
                assert load_payload(store.read(ref, max_bytes=len(raw)), store=store, payload_ref=ref,
                                    bounds=store._bounds, **loading(store, proof)) == {'payload': b'x' * 100}
                with allocation_temporary_file(max_bytes=len(raw), max_io_bytes=32, store=store,
                                               deadline_ms=1000) as stream:
                    stream.write(raw)
                    with pytest.raises(ResourceError, match='extent'):
                        stream.write(b'overflow')
                    with pytest.raises(ResourceError, match='still held'):
                        with allocation_temporary_file(max_bytes=1, max_io_bytes=1, store=store, deadline_ms=1000):
                            pass
                    assert not hasattr(stream, 'fileno')
                assert store.open_file_slots == original
                assert not list((tmp_path / 'allocation' / 'payload-scratch').glob('*.json'))
        finally:
            store.close()


def _child_hold(value, root, bounds, ready, release):
    from demiflow.execution.contracts.dataflow import Bounds
    store = RunArtifactStore(root=root, store_id='local', journal=None, bounds=Bounds(**bounds), readonly=True)
    try:
        with allocation_envelope(value), allocation_temporary_file(
                max_bytes=3072, max_io_bytes=1024, store=store, deadline_ms=10000) as stream:
            stream.write(b'x' * 3072)
            ready.set()
            assert release.wait(8)
    finally:
        store.close()


def test_same_allocation_concurrent_processes_share_the_original_extent(tmp_path):
    from dataclasses import asdict
    with store_fixture(tmp_path) as (_, store, _):
        ctx = mp.get_context('spawn')
        ready, release = ctx.Event(), ctx.Event()
        value = envelope(tmp_path / 'allocation')
        child = ctx.Process(target=_child_hold, args=(value, store.root, asdict(store._bounds), ready, release))
        child.start()
        try:
            assert ready.wait(8) and child.is_alive()
            with allocation_envelope(value):
                with pytest.raises(ResourceError, match='still held'):
                    with allocation_temporary_file(max_bytes=2048, max_io_bytes=1024, store=store, deadline_ms=2000):
                        pass
            assert child.is_alive()
        finally:
            release.set()
            child.join(10)
        assert child.exitcode == 0
        with allocation_envelope(value), allocation_temporary_file(
                max_bytes=4096, max_io_bytes=1024, store=store, deadline_ms=2000) as stream:
            stream.write(b'x' * 4096)


def test_control_family_uses_only_its_slice_and_low_fds_refuse_before_file(tmp_path):
    from demiflow.execution.hosts.capacity import local_capacity
    value = envelope(tmp_path / 'allocation', control=dict(cpu_millis=100, memory_bytes=65536, scratch_bytes=1024))
    with store_fixture(tmp_path) as (_, store, _), allocation_envelope(value):
        _, available = local_capacity()
        assert available == dict(cpu_millis=900, memory_bytes=(1<<20)-65536, scratch_bytes=3072)
        with pytest.raises(ResourceError, match='scratch_bytes'):
            with allocation_temporary_file(max_bytes=2048, max_io_bytes=256, store=store, deadline_ms=1000):
                pass
        store.bind_driver_bounds(replace(store._bounds, max_open_files=3))
        with pytest.raises(DataflowError):
            with allocation_temporary_file(max_bytes=512, max_io_bytes=256, store=store, deadline_ms=1000):
                pass
        assert not list((tmp_path / 'allocation').rglob('*.json'))


def increment(row):
    return {'id': row['id'] + 1}


@pytest.mark.parametrize('mode', ['thread', 'process'])
@pytest.mark.parametrize('terminal_bytes', [4096, 16 << 20])
def test_real_sdk_original_worker_loads_through_writable_scratch(tmp_path, mode, terminal_bytes):
    def run():
        with RunContext.start(tmp_path / 'sdk', execution=ExecutionConfig(worker_mode=mode)):
            return data.range(3).map(increment).take_all(max_rows=3, max_bytes=terminal_bytes)
    if terminal_bytes == 4096:
        with pytest.raises(DataflowError, match='bounded terminal window') as failure:
            run()
        assert failure.value.code == 'BUDGET_EXCEEDED'
    else:
        assert run() == [{'id': 1}, {'id': 2}, {'id': 3}]


def test_real_managed_training_inherits_one_admitted_scratch_grant(tmp_path):
    import lance
    import pyarrow as pa
    from demiflow.execution.hosts.capacity import local_capacity_domain
    from demiflow.execution.pipeline.training_deployment import TrainingDeployment
    from test_training_domain import setup_request
    from test_training_dataset_action import recipe
    from training_action_programs import answer_steps, managed_trainer
    source = tmp_path / 'training.lance'
    lance.write_dataset(pa.table({'x': [1]}), str(source))
    _, binding = setup_request(tmp_path, managed=True)
    binding = replace(binding, provider_options=dict(cpu_millis=100, memory_bytes=16<<20, scratch_bytes=1<<20))
    with local_capacity_domain(str(tmp_path / 'capacity'), scratch_bytes=2<<20):
        with RunContext.start(tmp_path / 'training-run', training=TrainingDeployment('project', binding)):
            fitted = data.read_lance(str(source), version=1).fit(recipe=replace(recipe(), trainer=managed_trainer))
            rows = answer_steps(data.from_items([{'x': 9}]), fitted.select(steps=[1, 3]))
            assert rows.count().take_all(max_rows=1, max_bytes=65536)[0]['count'] == 2
    paths = tuple((tmp_path / 'training-run-driver-resources' / 'units').glob('fit-*/*/envelope.json'))
    assert paths
    grants = [json.loads(p.read_bytes()) for p in paths]
    assert all(g['schema'] == 'demiflow.allocation_envelope.v2' and g['scratch_bytes'] == 1<<20 for g in grants)
    assert not list((tmp_path / 'training-run-driver-resources').rglob('payload-scratch/*.json'))
    for path in paths:
        proof = json.loads((path.parent / 'cleanup.json').read_bytes())
        assert all(proof[k] for k in ('birth_identity_gone', 'unit_stopped', 'descendants_empty'))
