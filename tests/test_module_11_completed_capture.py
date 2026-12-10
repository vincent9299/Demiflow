"""Real peer bodies and original native candidate P; no replacement completion."""
from contextlib import contextmanager
from dataclasses import replace
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, PartitionWork, TransferBlock, TransportEndpoint, clone_record, describe_buffer_block
from demiflow.execution.contracts.dataflow_codec import compute_chunk_work_id, compute_participant_id, wire_digest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import encode_frame
from demiflow.execution.exchange.dataflow_transport import PeerBuffers
from demiflow.execution.exchange.local_capture import persist_completed_chunk_boundary, read_saved_boundary
from test_checkpoint_capture_registration import _bound_worker, _register, _amounts
from test_chunk_contract import chunk, policy
from test_chunk_cut_contract import cut
from test_chunk_input import setup_input, drain_all
from test_chunk_physical_candidate import stage, edge
from test_work_completion_contract import completion


def record(row, bounds):
    # Construct the same original Record directly. The unrelated historical
    # test module imports the retired local_execution facade at collection.
    import hashlib
    from demiflow.execution.contracts.dataflow import Record
    from demiflow.execution.contracts.record_codec import row_bytes
    return Record(hashlib.sha256(b'id').hexdigest(), {}, None, row,
                  row_bytes(row, max_bytes=bounds.max_row_bytes), 0)


@contextmanager
def original(tmp_path, *, count=3, format='records'):
    with _bound_worker(tmp_path) as (parent, service, lease, whole, _, worker_store):
        storage, key, _, _ = _register(service, lease, whole, size=128 * 1024)
        store = parent.for_checkpoint(key)
        bounds = service._bounds
        process = service._action.action_id
        endpoint = TransportEndpoint(lease.allocation_id, None, lease.boot_id, 'host', process, None,
                                     ('local_ref', 'local_channel'), ('records', 'record_frames', 'buffer_views'))
        controller = TransportEndpoint(None, 'controller', 'controller-boot', 'host', process, None,
                                       ('local_ref', 'local_channel'), ('records', 'record_frames', 'buffer_views'))
        producer = PeerBuffers(bounds=bounds, endpoint=endpoint, serve=False)
        receiver = PeerBuffers(bounds=bounds, endpoint=controller, serve=False)
        producer.bind_peer(controller, shared_allowed=True)
        receiver.bind_peer(endpoint, shared_allowed=True)
        import numpy as np
        rows = tuple(clone_record(record(dict(id=i, **({'array': np.arange(4)}
            if format == 'buffer_views' else {})), bounds), sequence=i) for i in range(count))
        body = (rows if format == 'records' else describe_buffer_block(rows, bounds=bounds)
                if format == 'buffer_views' else b''.join(encode_frame(row, bounds) for row in rows))
        locator = producer.put(body, format=format, row_count=count,
            encoded_bytes=sum(row.encoded_bytes for row in rows), carriers=('local_channel',), deadline_ms=1000)
        output = TransferBlock('demiflow.transfer_block.v1', '7' * 64, count,
                               sum(row.encoded_bytes for row in rows), None, locator)
        member = chunk()
        action = service._action.action_id
        work = PartitionWork('demiflow.partition_work.v1', compute_chunk_work_id(action, 0,
            whole.stage_id, whole.partition_id, member.domain_id, 0, 0),
            whole.stage_id, whole.partition_id, (), (member.input_ref,), member)
        first = replace(stage(whole.stage_id, 'd' * 64), partitions=(whole.partition_id,))
        last = stage('sink', 'e' * 64)
        spec = edge(first, last, chunk_domain_id=member.domain_id)
        cp = policy(occurrences=('d' * 64, 'e' * 64))
        physical = NS(plan_id=storage['plan_id'], plan_revision=0, bounds=bounds,
            stages=(first, last), splits=(), exchanges=(spec,), chunk_policies={member.domain_id: cp},
            policy=NS(store_id=store.store_id))
        done = completion(run_id=storage['run_id'], action_id=action, attempt=storage['attempt'],
            fence=storage['fence'], plan_id=physical.plan_id, work_id=work.work_id,
            stage_id=work.stage_id, partition_id=work.partition_id, chunk=member,
            allocation_id=lease.allocation_id, boot_id=lease.boot_id,
            participant_id=compute_participant_id(work.stage_id, work.partition_id, work_id=work.work_id),
            completion_reason='chunk_exhausted', channels={spec.channel_id: dict(kind='chunk_output',
                root_ref=output, rows=count, encoded_bytes=output.encoded_bytes,
                domain_id=member.domain_id, split_ordinal=0, chunk_ordinal=0)})
        request = cut(work, cut_id=storage['cut_id'], handoff_completions={work.work_id: done},
            work_assignments={work.work_id: (lease.allocation_id, lease.boot_id, 3)})
        def frame_call(function, *args, retained=0, _frame_retained=0, **kwargs):
            return function(*args, resident_bytes=bounds.max_resident_bytes,
                            retained=retained + max(0, _frame_retained), **kwargs)
        args = dict(cut=request, work=work, physical=physical, store=store, bounds=bounds,
                    transport=receiver, deadline_ms=5000, frame_call=frame_call, maximum_frame_bytes=65536)
        try:
            yield done, args, producer, parent, service
        finally:
            receiver.close(cancelled=True)
            producer.close(cancelled=True)
            store.close()


@pytest.mark.parametrize('count,format', [(0, 'records'), (3, 'records'), (3, 'record_frames'), (3, 'buffer_views')])
def test_original_completed_body_saves_in_existing_p_without_business_ack(tmp_path, count, format):
    from demiflow.execution.contracts.dataflow import CutContribution
    with original(tmp_path, count=count, format=format) as (done, args, producer, parent, service):
        before = wire_digest(done, 'WorkCompletion', args['bounds'])
        usage = _amounts(service._journal)[0]
        ref, local, digest = persist_completed_chunk_boundary(done, **args)
        assert before == wire_digest(done, 'WorkCompletion', args['bounds'])
        assert local['chunk_state']['completed_digest'] == before
        assert _amounts(service._journal)[0] == usage  # Actual writes consume existing P.
        saved = local['chunk_state']['output']
        output = ArtifactRef(**saved['root_ref'])
        assert parent.inspect(output) and saved['rows'] == count
        assert next(iter(done.channels.values()))['root_ref'].peer['key'] in producer._buffers
        args['transport'].drain_releases()
        assert not args['transport']._borrows
        assert count == 0 or producer.retained_bytes > 0
        value = CutContribution(schema='demiflow.dataflow_cut_contribution.v6',
            cut_id=args['cut'].cut_id, participant_id=done.participant_id, boot_id=done.boot_id,
            sources=(), operator_states={}, channels={}, buffers=(), effects=(), sinks={}, final=False,
            work_id=done.work_id, allocation_id=done.allocation_id, assignment_epoch=3,
            local_boundary_ref=ref, chunk=done.chunk)
        checked, actual_digest = read_saved_boundary(value, work=args['work'], graph=NS(nodes=()),
            physical=args['physical'], store=parent, bounds=args['bounds'], completion=done)
        assert checked == local and actual_digest == digest
        reader = setup_input((output,), store=parent, bounds=args['bounds'])
        reader._finite_input.adopt_chunk(reader.services.work)
        try:
            drain_all(reader._finite_input)
            assert [row.inline['id'] for row in reader.records] == list(range(count))
        finally:
            reader._finite_input.close()
            reader.records.clear()


@pytest.mark.parametrize('change', ['cut', 'owner', 'publisher', 'frames', 'logical', 'purpose'])
def test_changed_identity_or_bound_preserves_original_publisher(tmp_path, change):
    with original(tmp_path) as (done, args, producer, parent, service):
        if change == 'cut':
            args['cut'] = replace(args['cut'], handoff_completions={})
        elif change == 'owner':
            done = replace(done, assignment_epoch=4)
        elif change in ('publisher', 'logical'):
            output = dict(next(iter(done.channels.values())))
            root = output['root_ref']
            if change == 'publisher':
                done = replace(done, allocation_id='other')
                args['cut'] = replace(args['cut'], work_assignments={done.work_id: ('other', done.boot_id, 3)},
                                      handoff_completions={done.work_id: done})
            else:
                output.update(root_ref=replace(root, encoded_bytes=root.encoded_bytes + 1),
                              encoded_bytes=root.encoded_bytes + 1)
                done = replace(done, channels={next(iter(done.channels)): output})
            args['cut'] = replace(args['cut'], handoff_completions={done.work_id: done})
        elif change == 'frames':
            args['maximum_frame_bytes'] = 0
        else:
            args['store'] = parent
        with pytest.raises(DataflowError):
            persist_completed_chunk_boundary(done, **args)
        args['transport'].drain_releases()
        assert not args['transport']._borrows and producer.retained_bytes > 0
        assert _amounts(service._journal)[0] == 128 * 1024


@pytest.mark.parametrize('failure', ['deadline', 'put'])
def test_save_failure_keeps_purpose_and_original_body_until_real_reader_exit(tmp_path, monkeypatch, failure):
    import time
    with original(tmp_path) as (done, args, producer, parent, service):
        if failure == 'put':
            monkeypatch.setattr(args['store'], 'put', lambda *a, **k: (_ for _ in ()).throw(OSError('write failed')))
            expected = OSError
        else:
            call, now = args['frame_call'], time.monotonic
            def frame_call(*a, **k):
                result = call(*a, **k)
                monkeypatch.setattr(time, 'monotonic', lambda: now() + 10)
                return result
            args['frame_call'] = frame_call
            expected = DataflowError
        with pytest.raises(expected):
            persist_completed_chunk_boundary(done, **args)
        monkeypatch.undo()
        args['transport'].drain_releases()
        assert not args['transport']._borrows
        assert producer.retained_bytes > 0
        assert args['store'].checkpoint_context()['bounds'] == args['bounds']


@pytest.mark.parametrize('failure', ['frame_bound', 'frame_callback'])
def test_failed_future_traceback_does_not_keep_an_extra_borrow_after_saver_exit(tmp_path, failure):
    from concurrent.futures import ThreadPoolExecutor
    with original(tmp_path, format='buffer_views') as (done, args, producer, parent, service):
        if failure == 'frame_bound':
            args['maximum_frame_bytes'] = 0
        else:
            call = args['frame_call']
            def frame_call(function, *a, **kw):
                if function.__name__ == 'frame_parts':
                    raise DataflowError('BUDGET_EXCEEDED', 'actual original physical window')
                return call(function, *a, **kw)
            args['frame_call'] = frame_call
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(persist_completed_chunk_boundary, done, **args)
        assert isinstance(result.exception(), DataflowError)
        args['transport'].drain_releases()
        assert not args['transport']._borrows
        assert producer.retained_bytes > 0
