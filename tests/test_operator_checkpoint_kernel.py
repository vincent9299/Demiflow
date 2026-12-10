"""Real kernel/call membership retains exact positions beside original Records."""
from dataclasses import asdict
import threading
import time

import pytest

from demiflow.execution.contracts import state_codec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint import (
    UNIT_SCHEMA, CANDIDATE_SCHEMA, MANIFEST_SCHEMA, operator_stream_id,
)
from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls
from demiflow.execution.kernels.operator import IMAGE_MEDIA_TYPE, OperatorKernel
from test_module_09_kernel_work_binding import bound_services
from test_runtime_v3_k import InputPort, program, rec, spec


def calls():
    bounds = bound_services().bounds
    return ConcurrentCalls(2, check_stop=lambda: None, bounds=bounds,
                           resident_limit=bounds.max_resident_bytes)


def token(position):
    return ('e' * 64, position)


def test_same_record_in_two_calls_retires_only_the_call_that_really_drained():
    queue, gate, entered = calls(), threading.Event(), threading.Event()
    record = rec({'same': 'object'}, sequence=901)
    def slow(slot):
        entered.set()
        assert gate.wait(3)
        return iter(())
    try:
        assert list(queue.submit(slow, scope=lambda _: 'a'*64, input=record, input_tokens=[token(80)])) == []
        assert entered.wait(1)
        assert list(queue.submit(lambda _: iter(()), scope=lambda _: 'b'*64,
                                 input=record, input_tokens=[token(81)])) == []
        deadline = time.monotonic() + 2
        while len(queue.jobs) == 2 and time.monotonic() < deadline:
            assert list(queue.poll(wait_for=True)) == []
        assert queue.pending_input_tokens() == (token(80),)
        image = queue.snapshot()
        assert image[0]['input'] is record
        assert record.sequence == 901 and 'checkpoint' not in record.source_position
        assert image[0]['input_tokens'] == (token(80),)
        gate.set()
        assert list(queue.finish()) == []
        assert queue.pending_input_tokens() == ()
    finally:
        gate.set()
        queue.close(timeout=3)


def test_restored_batch_call_preserves_duplicate_members_and_positions():
    queue = calls()
    record = rec({'same': 1})
    batch = (record, record)
    image = [{'slot': 0, 'input': batch, 'scope': 'a'*64, 'emitted': 1, 'ordinal': 5,
              'input_tokens': (token(2), token(4))}]
    seen = []
    try:
        queue.restore(image, slots=[1], compute=lambda _, members: seen.append(members) or iter(members), defer=True)
        assert queue.pending_input_tokens() == (token(2), token(4))
        assert not seen
        queue.activate_restored()
        assert list(queue.finish()) == [record]
        assert seen == [batch] and queue.pending_input_tokens() == ()
    finally:
        queue.close(timeout=2)


def batch_kernel(svc=None, *, flush_interval=None):
    svc = svc or bound_services(programs={'fn': program(lambda rows: [{'members': [r['v'] for r in rows]}])})
    declaration = spec('MapBatchesOp', {'program': 'fn', 'batch_size': 3, 'batch_format': 'rows',
                       'concurrency': 1, 'flush_interval': flush_interval},
                       inputs=[InputPort('input', 'incremental')])
    kernel = OperatorKernel(declaration, services=svc, partition_id='p0')
    kernel.bind_operator_inputs()
    return kernel


def stream():
    return dict(producer_unit_id='d'*64, edge_id='incoming', output_port='main',
                target_partition='p0', route_epoch=0)


def kernel_head(kernel, raw, *, pending=((0, 2),), withdrawn=False):
    svc = kernel._services
    ref = svc.store.put(iter((raw,)), max_bytes=len(raw), media_type=IMAGE_MEDIA_TYPE)
    unit = dict(schema=UNIT_SCHEMA, run_id='run', action_id='action', plan_revision=1,
                occurrence_id=kernel._occurrence, partition_id='p0', scope_kind='partition', scope_id='p0')
    candidate = dict(schema=CANDIDATE_SCHEMA, unit=unit, version=1, expected_version=0,
        origin=dict(attempt=1, fence='fence', work_id=svc.work.work_id,
                    allocation_id='worker', boot_id='boot', assignment_epoch=1))
    manifest = dict(schema=MANIFEST_SCHEMA, candidate=candidate,
        inputs=[dict(stream=stream(), input_port='input', represented=list(pending), completed=[], pending=list(pending))],
        outputs=[], state_refs={'kernel': asdict(ref)}, source_cursor=None,
        completion=dict(reason='demand_satisfied', evidence_refs=[asdict(ref)]) if withdrawn else None)
    kernel._bind_operator_restore(ref, unit=unit, manifest=manifest)
    return ref


def test_timed_partial_batch_keeps_exact_members_and_relative_deadline_on_restore():
    from dataclasses import replace
    from demiflow.execution.kernels.operator_image_budget import operator_image_memory
    from demiflow.execution.worker.checkpoint_budget import _closed_row_sizes
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    svc = bound_services(programs={'fn': program(lambda rows: [{'members': [r['v'] for r in rows]}])})
    svc.bounds = replace(svc.bounds, max_row_bytes=4096, max_resident_bytes=64 << 20)
    clock = [100]
    svc.clock_ms = lambda: clock[0]
    source, target = batch_kernel(svc, flush_interval=1), batch_kernel(svc, flush_interval=1)
    policy, _ = resolve_runtime_policy({}, {}, provider='local')
    frame, body, codec, _ = _closed_row_sizes(bounds=svc.bounds, policy=policy)
    memory = operator_image_memory(source.spec, occurrence_id=source._occurrence, partition_id='p0',
        bounds=svc.bounds, record_bytes=frame, record_memory_bytes=body + codec)
    assert memory is not None
    source.start()
    key = operator_stream_id(stream())
    try:
        for position in (0, 1):
            assert list(source.push('input', rec({'v': position}), input_token=(key, position))) == []
        clock[0] = 400
        raw = source.snapshot(capture_bytes=memory.image_bytes, capture_workspace=memory.workspace_bytes)
        assert state_codec.loads(raw, max_bytes=svc.bounds.max_state_bytes)['batch_remaining_ms'] == 700
        clock[0] = 5000
        target.restore(kernel_head(target, raw))
        target.start()
        clock[0] = 5699
        assert list(target.poll()) == []
        assert not target.poll_ready()
        assert target.pending_input_tokens() == ((key, 0), (key, 1))
        clock[0] = 5700
        assert target.poll_ready() and not target.poll_ready(allow_batch=False)
        output = list(target.poll())
        assert len(output) == 1 and list(output[0].inline['members']) == [0, 1]
        assert target.pending_input_tokens() == ()
        assert not target.poll_ready()
    finally:
        source.close()
        target.close()


def test_partial_batch_restore_uses_exact_duplicate_positions_then_finishes_full_batch():
    from dataclasses import replace
    from demiflow.execution.kernels.operator_image_budget import operator_image_memory
    from demiflow.execution.worker.checkpoint_budget import _closed_row_sizes
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    svc = bound_services(programs={'fn': program(lambda rows: [{'members': [r['v'] for r in rows]}])})
    svc.bounds = replace(svc.bounds, max_row_bytes=4096, max_resident_bytes=64 << 20)
    source = batch_kernel(svc)
    policy, _ = resolve_runtime_policy({}, {}, provider='local')
    frame, body, codec, _ = _closed_row_sizes(bounds=svc.bounds, policy=policy)
    memory = operator_image_memory(source.spec, occurrence_id=source._occurrence, partition_id='p0',
        bounds=svc.bounds, record_bytes=frame, record_memory_bytes=body + codec)
    assert memory is not None and memory.pending_inputs == 3
    source.start()
    target = batch_kernel(source._services)
    record = rec({'v': 7}, sequence=900)
    key = operator_stream_id(stream())
    try:
        for position in (0, 1):
            assert list(source.push('input', record, input_token=(key, position))) == []
        assert source.pending_input_tokens() == ((key, 0), (key, 1))
        raw = source.snapshot(capture_bytes=memory.image_bytes, capture_workspace=memory.workspace_bytes)
        assert len(raw) <= memory.image_bytes
        target.restore(kernel_head(target, raw))
        target.start()
        assert target.pending_input_tokens() == ((key, 0), (key, 1))
        output = list(target.push('input', rec({'v': 8}), input_token=(key, 2)))
        output.extend(target.finish('input'))
        assert len(output) == 1 and list(output[0].inline['members']) == [7, 7, 8]
        assert target.pending_input_tokens() == ()
        assert source.pending_input_tokens() == ((key, 0), (key, 1))
    finally:
        source.close()
        target.close()


def test_changed_pending_position_rejects_before_adopting_or_running_restored_batch():
    source = batch_kernel()
    source.start()
    target = batch_kernel(source._services)
    key = operator_stream_id(stream())
    try:
        for position in (0, 1):
            list(source.push('input', rec({'v': position}), input_token=(key, position)))
        image = state_codec.loads(source.snapshot(), max_bytes=source._services.bounds.max_state_bytes)
        image['operator_inputs']['batch'][1] = (key, 9)
        raw = state_codec.dumps(image, max_bytes=source._services.bounds.max_state_bytes)
        with pytest.raises(DataflowError, match='pending inputs differ'):
            target.restore(kernel_head(target, raw))
        assert not target._restored and target._batch == [] and not target._started
    finally:
        source.close()
        target.close()


@pytest.mark.parametrize('timed', [False, True])
def test_measured_partial_batch_admits_actual_original_members_under_default_limits(timed):
    from dataclasses import replace
    from demiflow.execution.kernels.operator_image_budget import operator_image_memory
    from demiflow.execution.worker.checkpoint_budget import _closed_row_sizes
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    svc = bound_services(programs={'fn': program(lambda rows: [{'members': [r['v'] for r in rows]}])})
    svc.bounds = replace(svc.bounds, max_row_bytes=16 << 20, max_state_bytes=16 << 20,
        max_resident_bytes=256 << 20)
    source, target = (batch_kernel(svc, flush_interval=60 if timed else None) for _ in range(2))
    policy, _ = resolve_runtime_policy({}, {}, provider='local')
    frame, body, codec, _ = _closed_row_sizes(bounds=svc.bounds, policy=policy)
    arguments = dict(occurrence_id=source._occurrence, partition_id='p0', bounds=svc.bounds,
        record_bytes=frame, record_memory_bytes=body + codec)
    assert operator_image_memory(source.spec, **arguments) is None
    memory = operator_image_memory(source.spec, **arguments, format_capacity_bytes=1 << 20)
    assert memory is not None and memory.workspace_bytes == 1 << 20
    for kernel in (source, target):
        kernel.bind_operator_inputs(state_workspace_bytes=memory.workspace_bytes)
    source.start()
    key = operator_stream_id(stream())
    record = rec({'v': 7}, sequence=900)
    try:
        for position in (0, 1):
            assert list(source.push('input', record, input_token=(key, position))) == []
        raw = source.snapshot(capture_bytes=memory.image_bytes, capture_workspace=memory.workspace_bytes)
        target.restore(kernel_head(target, raw))
        target.start()
        assert target.pending_input_tokens() == ((key, 0), (key, 1))
        result = list(target.push('input', rec({'v': 8}), input_token=(key, 2)))
        result.extend(target.finish('input'))
        assert len(result) == 1 and list(result[0].inline['members']) == [7, 7, 8]
        assert not target.pending_input_tokens()
    finally:
        source.close()
        target.close()


def test_measured_partial_batch_oversize_fails_before_packing_or_retry(monkeypatch):
    source = batch_kernel()
    source.bind_operator_inputs(state_workspace_bytes=16 << 10)
    source.start()
    key = operator_stream_id(stream())
    try:
        list(source.push('input', rec({'v': 'x' * 4096}), input_token=(key, 0)))
        def forbidden(*args, **kwargs):
            pytest.fail('Oversized original batch allocated its packed image')
        monkeypatch.setattr(state_codec, '_encode_value', forbidden)
        with pytest.raises(DataflowError) as failure:
            source.snapshot(capture_bytes=state_codec.measured_image_byte_bound(16 << 10),
                capture_workspace=16 << 10)
        assert failure.value.code == 'BUDGET_EXCEEDED'
        assert source.pending_input_tokens() == ((key, 0),)
    finally:
        source.close()


@pytest.mark.parametrize('changed', [False, True])
def test_withdrawn_final_batch_keeps_only_original_unfinished_members(changed):
    source = batch_kernel()
    source.start()
    target = batch_kernel(source._services)
    key = operator_stream_id(stream())
    try:
        for position in (0, 1):
            list(source.push('input', rec({'v': position}), input_token=(key, position)))
        image = state_codec.loads(source.snapshot(), max_bytes=source._services.bounds.max_state_bytes)
        if changed:
            image['operator_inputs']['batch'][1] = (key, 9)
        raw = state_codec.dumps(image, max_bytes=source._services.bounds.max_state_bytes)
        # The third input's withdrawn call has already exited; its original
        # unfinished position remains in the head beside this inert half-batch.
        ref = kernel_head(target, raw, pending=((0, 3),), withdrawn=True)
        if changed:
            with pytest.raises(DataflowError, match='pending inputs differ'):
                target.restore(ref)
            assert not target._restored and not target._batch
        else:
            target.restore(ref)
            assert not target._started
            target.start()
            assert target.pending_input_tokens() == ((key, 0), (key, 1))
            assert target._emitted == 0
    finally:
        source.close()
        target.close()


def test_withdrawn_final_image_cannot_restore_an_executable_call():
    source = batch_kernel()
    source.start()
    target = batch_kernel(source._services)
    key = operator_stream_id(stream())
    try:
        image = state_codec.loads(source.snapshot(), max_bytes=source._services.bounds.max_state_bytes)
        image['inflight_calls'] = [dict(input=rec({'v': 1}), input_tokens=((key, 0),))]
        raw = state_codec.dumps(image, max_bytes=source._services.bounds.max_state_bytes)
        with pytest.raises(DataflowError, match='withdrawn.*invocation'):
            target.restore(kernel_head(target, raw, pending=((0, 1),), withdrawn=True))
        assert not target._restored and not target._started
    finally:
        source.close()
        target.close()


def test_replay_batch_positions_disambiguate_duplicate_record_objects():
    from demiflow.execution.kernels.batch_membership import member, select_replay_batch
    kernel = batch_kernel()
    kernel.start()
    key = operator_stream_id(stream())
    repeated, first = rec({'v': 2}), rec({'v': 1})
    # Raise only this unit-test batch limit so three original positions remain
    # pending; the actual business batch selection below requests two of them.
    kernel._max_batch = 4
    try:
        for position, record in enumerate((repeated, first, repeated)):
            list(kernel.push('input', record, input_token=(key, position)))
        selected = select_replay_batch(kernel._batch,
            [member(first, kernel._services.bounds), member(repeated, kernel._services.bounds)],
            kernel._services.bounds, indices=True)
        assert selected == (1, 0)
        batch, positions = kernel._take_batch(selected)
        assert batch == (first, repeated) and positions == ((key, 1), (key, 0))
        assert kernel._batch == [repeated] and kernel.pending_input_tokens() == ((key, 2),)
        assert list(kernel._invoke_batch(batch, input_tokens=positions))[0].inline['members'] == (1, 2)
    finally:
        kernel.close()


@pytest.mark.parametrize('tokens', [(token(1), token(1)), (token(True),), (token(2**63),)])
def test_invalid_input_membership_never_starts_callback(tokens):
    queue = calls()
    try:
        with pytest.raises(DataflowError):
            list(queue.submit(lambda _: pytest.fail('invalid position reached business'),
                scope=lambda _: 'a'*64, input=tuple(rec({'i': i}) for i in range(len(tokens))), input_tokens=tokens))
        assert not queue.jobs
    finally:
        queue.close(timeout=1)
