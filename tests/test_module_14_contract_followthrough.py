"""Storage consumers against actual journal, codec, program and terminal owners."""
from contextlib import contextmanager, nullcontext
import time
from types import SimpleNamespace

import pytest

from demiflow.errors import ExecutionConflict
from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.local_boundary import checkpoint_logical_unit_id
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.storage.objects import RunArtifactStore
from demiflow.execution.storage.staging import DriverArtifactPort
from demiflow.planning.dataflow_policy import execution_limits, resolve_runtime_policy


@contextmanager
def original_store(tmp_path):
    """Create actual original ledger and physical store; no authority doubles."""
    journal = RunJournal(tmp_path)
    journal.initialize({}, attempts=True)
    limits = execution_limits(dict(max_control_bytes=64 * 1024**2, timeout_s=60))
    journal.claim_execution(dict(run_id='run', limits=limits), 'fence')
    journal.bind_execution_action('fence', 'action', {})
    policy, bounds = resolve_runtime_policy({}, limits, provider='local')
    run = SimpleNamespace(journal=journal, directory=tmp_path, ref=SimpleNamespace(run_id='run'),
        fence='fence', limits=limits, deadline=time.time() + 60, started=time.monotonic())
    port = DriverArtifactPort(SimpleNamespace(context=run, action_id='action'), bounds=bounds)
    store = RunArtifactStore(root=tmp_path / '.dataflow-store', store_id=policy.store_id,
                             journal=port, bounds=bounds)
    try:
        yield journal, store, bounds
    finally:
        store.close()


def register_cut(journal, bounds):
    unit = dict(stage_id='stage', partition_id='p')
    unit['unit_id'] = checkpoint_logical_unit_id(plan_revision=0, **unit)
    return journal.register_checkpoint_storage('fence', bounds=bounds, binding=dict(
        schema='demiflow.checkpoint_storage.v1', run_id='run', action_id='action',
        attempt=1, fence='fence', cut_id=identity('original-cut'), plan_id=identity('plan'),
        plan_revision=0, physical_digest=identity('physical'), reserved_bytes=4096,
        logical_units=[unit]))


def put(store, raw):
    return store.put(iter((raw,)), max_bytes=len(raw), media_type='application/octet-stream')


def test_checkpoint_view_spends_original_p_then_closed_cut_refuses_without_leaks(tmp_path):
    with original_store(tmp_path) as (journal, store, bounds):
        key = register_cut(journal, bounds)
        slots, charged = store.open_file_slots, journal.storage_admission_usage()
        before = journal.path.read_bytes()
        view = store.for_checkpoint(key)
        assert journal.path.read_bytes() == before
        assert view.root == store.root and not view.readonly
        assert view.allocation_scope_id is None
        assert dict(view.checkpoint_context()) == dict(driver_cut_key=key, action_id='action', bounds=bounds)
        assert store.open_file_slots == slots
        try:
            ref = put(view, b'original checkpoint bytes')
            assert journal.storage_admission_usage() == charged == 4096
            assert journal.storage_usage() == ref.size_bytes
            assert b''.join(store.read(ref, max_bytes=ref.size_bytes)) == b'original checkpoint bytes'
            journal.close_checkpoint_storage('fence', cut_key=key, bounds=bounds)
            after_close = journal.storage_usage()
            with pytest.raises(DataflowError, match='closed'):
                store.for_checkpoint(key)
            with pytest.raises(DataflowError, match='closed'):
                put(view, b'late checkpoint bytes')
            assert journal.storage_usage() == after_close
            assert not journal.pending_dataflow_staging('fence')
            assert store.open_file_slots == slots
        finally:
            view.close()
        # A borrowed view must not close the original physical writer.
        assert b''.join(store.read(put(store, b'ordinary'), max_bytes=8)) == b'ordinary'


def test_checkpoint_view_rejects_foreign_action_and_stale_fence_without_mutation(tmp_path):
    with original_store(tmp_path) as (journal, store, bounds):
        key = register_cut(journal, bounds)
        slots, charged = store.open_file_slots, journal.storage_usage()
        before = journal.path.read_bytes()
        for fence, action in [('fence', 'foreign'), ('stale', 'action')]:
            with pytest.raises((DataflowError, ExecutionConflict)):
                journal.validate_checkpoint_publication(fence, action_id=action, cut_key=key, bounds=bounds)
        assert journal.path.read_bytes() == before
        assert journal.storage_usage() == charged and store.open_file_slots == slots


def test_native_terminal_capture_saves_exact_prefix_using_registered_checkpoint_view(tmp_path):
    import pyarrow as pa
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
    from demiflow.execution.storage.block_capture import capture_record_blocks, restore_record_blocks
    from demiflow.execution.storage.segments import tree_refs

    with original_store(tmp_path) as (journal, store, bounds):
        key = register_cut(journal, bounds)
        view = store.for_checkpoint(key)
        live = TerminalBlocks(SimpleNamespace(store=store, bounds=bounds), 'p')
        capture = saved = None
        try:
            parent = pa.record_batch({'value': list(range(1000))})
            batch = parent.slice(100, 3)
            slots, charged = store.open_file_slots, journal.storage_admission_usage()
            before = journal.path.read_bytes()
            assert live.append_arrow_batch(batch, durable=False) is None
            assert live.retained_bytes >= parent.get_total_buffer_size()
            capture = capture_record_blocks(live, bounds=bounds)
            live.append_arrow_batch(parent.slice(200, 2), durable=False)
            saved = restore_record_blocks(capture, services=SimpleNamespace(store=view, bounds=bounds),
                frame_call=None, blocks_type=TerminalBlocks)
            assert (live.rows, saved.rows) == (5, 3)
            assert journal.path.read_bytes() == before
            assert journal.storage_admission_usage() == charged and store.open_file_slots == slots
            assert journal.storage_usage() == 0
            state = capture.native[0].state
            live.close()
            capture.close()
            assert state.batch is not None
            part, = saved.manifest_partitions()
            assert part['rows'] == 3 and state.batch is None
            ref = ArtifactRef(**part['data_ref'])
            leaves = tuple(tree_refs(view, ref, bounds, leaves_only=True))
            assert len(leaves) == 1
            raw = b''.join(view.read(leaves[0], max_bytes=leaves[0].size_bytes))
            assert pa.ipc.open_stream(raw).read_next_batch().equals(batch)
            assert journal.storage_admission_usage() == charged
            assert journal.storage_usage() == ref.size_bytes + leaves[0].size_bytes
            assert not journal.pending_dataflow_staging('fence')
            assert store.open_file_slots == slots
        finally:
            live.close()
            if capture is not None:
                capture.close()
            if saved is not None:
                saved.close()
            view.close()


def test_program_loader_consumes_actual_writable_store_and_closes_scratch(tmp_path):
    from demiflow.execution.seal.program_pickle import load_payload, stage_payload
    from demiflow.execution.seal.plan import PAYLOAD_MEDIA
    with original_store(tmp_path) as (journal, store, bounds):
        value = {'original': [1, 2, 3]}
        proof = {}
        ref = stage_payload(value, store=store, bounds=bounds, media_type=PAYLOAD_MEDIA, proof=proof)
        slots, charged = store.open_file_slots, journal.storage_usage()
        assert load_payload(store.read(ref, max_bytes=ref.size_bytes), store=store,
                            payload_ref=ref, bounds=bounds, loading_bytes=65536,
                            deadline=time.monotonic() + 10, proof=proof) == value
        assert store.open_file_slots == slots and journal.storage_usage() == charged
        assert not journal.pending_dataflow_staging('fence')


@pytest.mark.parametrize('case', ['original', 'corrupt', 'no_allocation', 'insufficient_scratch',
                                 'insufficient_loading', 'deadline'])
def test_program_loader_readonly_view_uses_bounded_local_scratch_and_no_store_write(tmp_path, case):
    from demiflow.execution.seal.program_pickle import load_payload, stage_payload
    from demiflow.execution.seal.plan import PAYLOAD_MEDIA
    from demiflow.execution.storage.objects import readonly_run_store
    from demiflow.resources.capacity import allocation_envelope

    with original_store(tmp_path) as (journal, writer, bounds):
        value = {'original': [1, 2, 3]}
        proof = {}
        ref = stage_payload(value, store=writer, bounds=bounds, media_type=PAYLOAD_MEDIA, proof=proof)
        loading_bytes = 3 * ref.size_bytes + proof['decode_peak_bytes'] - 1 if case == 'insufficient_loading' else 65536
        deadline = time.monotonic() + (-1 if case == 'deadline' else 10)
        if case == 'corrupt':
            path = writer.root / writer.store_id / 'objects' / ref.digest
            path.write_bytes(b'x' * ref.size_bytes)
        reader = readonly_run_store(tmp_path, store_id=writer.store_id, bounds=bounds)
        slots, charged = reader.open_file_slots, journal.storage_usage()
        before = journal.path.read_bytes()
        resource = tmp_path / 'allocation'
        # An explicit finite local allocation context tests the public scratch
        # consumer. It is not a claim of scheduler admission or physical exit.
        envelope = dict(schema='demiflow.allocation_envelope.v2', allocation_id='original',
            spec_hash='0' * 64, cpu_millis=1000, memory_bytes=65536,
            scratch_bytes=1 if case == 'insufficient_scratch' else 65536,
            control_reserved=None, resource_directory=str(resource))
        scope = nullcontext() if case == 'no_allocation' else allocation_envelope(envelope)
        try:
            with scope:
                if case == 'original':
                    assert load_payload(reader.read(ref, max_bytes=ref.size_bytes), store=reader,
                                        payload_ref=ref, bounds=bounds, loading_bytes=loading_bytes,
                                        deadline=deadline, proof=proof) == value
                else:
                    with pytest.raises(DataflowError) as failed:
                        load_payload(reader.read(ref, max_bytes=ref.size_bytes), store=reader,
                                     payload_ref=ref, bounds=bounds, loading_bytes=loading_bytes,
                                     deadline=deadline, proof=proof)
                    assert failed.value.code == ({'corrupt': 'CORRUPT_ARTIFACT', 'deadline': 'DEADLINE_EXCEEDED'}
                                                 .get(case, 'RESOURCE_INFEASIBLE'))
            assert reader.readonly
            assert reader.open_file_slots == slots and journal.storage_usage() == charged
            assert journal.path.read_bytes() == before
            assert not tuple(resource.glob('payload-scratch/*.json'))
            assert not journal.pending_dataflow_staging('fence')
        finally:
            reader.close()
