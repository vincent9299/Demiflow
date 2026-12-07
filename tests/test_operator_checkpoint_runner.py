"""Original fused runner tokens and per-unit capture with real user kernels."""
from types import SimpleNamespace
import threading
import time
from contextvars import copy_context

import pytest

from demiflow.execution.contracts import state_codec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.operator_progress import OperatorInputProgress
from demiflow.execution.worker.operator_output import OperatorOutputBuffer
from demiflow.execution.worker.operator_unit import OperatorUnitBinding
from test_operator_checkpoint_handoff import runner_for
from test_operator_checkpoint_worker import controller, slot, receive
from test_runtime_v3_k import rec


@pytest.mark.parametrize('kind', ['kernel', 'source', 'delivery', 'input_handoff'])
def test_original_capacity_yield_returns_to_control_without_reentering_iterator(kind):
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    released, visited = [], []
    def blocked():
        visited.append('waiting')
        yield 0
        assert released, 'A capacity yield was retried before control could release space'
        visited.append('resumed')
        yield 1
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner._work_binding = ('original-work', 1)
    runner.e = SimpleNamespace(_work_binding=runner._work_binding, _graph=SimpleNamespace(edges=[]))
    runner.services = SimpleNamespace(check_stop=lambda: None)
    runner._enter_node = runner._leave_node = lambda occurrence: None
    runner._busy_owner = 'operator'
    owner = SimpleNamespace(binding=runner._work_binding, occurrence='operator', source='source',
        command={'edge_id': 'edge'}, context=copy_context(), iterator=blocked(), done=False)
    setattr(runner, '_active_' + kind, owner)
    advance = getattr(runner, '_advance_' + kind)
    try:
        assert advance(max_records=8, deadline=time.monotonic()+5) == 0
        assert visited == ['waiting'] and getattr(runner, '_active_' + kind) is owner
        released.append(True)
        assert advance(max_records=1, deadline=time.monotonic()+5) == 1
        assert visited == ['waiting', 'resumed'] and not owner.done
    finally:
        owner.context.run(owner.iterator.close)


def bind(runner, kernels, *, rows=2, sources=None):
    controls, workspace, wake, received = controller(size=runner.bounds.max_resident_bytes, bounds=runner.bounds)
    units = {}
    def admit(size):
        assert workspace.hold_queue(size)
    for name, kernel in kernels.items():
        source = (sources or {}).get(name)
        key = None
        if source is not None:
            from test_operator_checkpoint_contract import unit
            key = dict(unit(name), scope_kind='source', scope_id=source[1].split_id)
        local = slot(name, bounds=runner.bounds, unit_value=key)
        local.capture_bytes = 64 << 10
        progress = OperatorInputProgress(local.unit, bounds=runner.bounds, max_streams=2, max_ranges=16,
            max_pending=4, admit=admit)
        outputs = OperatorOutputBuffer(unit_id=local.unit_id, bounds=runner.bounds,
            memory_bytes=runner.bounds.max_resident_bytes, max_rows=32,
            frame_call=runner._frame_call, workspace=workspace)
        binding = units[name] = OperatorUnitBinding(slot=local, inputs=progress, outputs=outputs, kernel=kernel)
        if source is None:
            local.capture = lambda candidate, unit=binding: SimpleNamespace(value=(
                unit.capture_inputs(), state_codec.loads(unit.kernel.snapshot(), max_bytes=runner.bounds.max_state_bytes)))
        else:
            from demiflow.execution.sources.source_readers import capture_source_state
            local.capture = lambda candidate, reader=source[0]: capture_source_state(reader, bounds=runner.bounds)
            local.persist = lambda handle, **kwargs: (handle.cursor, handle.pending_records)
            local.close_capture = lambda handle: handle.close()
        controls.add(local)
        if kernel is not None:
            kernel.start()
    runner.bind_operator_units(units, rows_per_edge=rows)
    return controls, workspace, wake, received, units


def incoming():
    return dict(producer_unit_id='e'*64, edge_id='incoming', output_port='out', target_partition='p0', route_epoch=0)


def cleanup(controls, workspace, units):
    controls.stop(deadline=controls.deadline)
    for unit in units.values():
        if unit.kernel is not None:
            unit.kernel.close()
        unit.outputs.close()
        workspace.release_queue(unit.inputs.reserved_bytes)
    assert workspace.query() == workspace.limit


def test_empty_kernel_polls_do_not_create_checkpoint_progress():
    from demiflow.execution.worker.dataflow_graph_runner import _KernelContinuation
    runner, (first, _), kernels = runner_for(lambda row: iter((row,)), lambda row: iter((row,)), start=False)
    runner._work_binding = None
    controls, workspace, wake, _, units = bind(runner, kernels)
    owner = None
    try:
        wake.clear()
        for _ in range(5):
            owner = _KernelContinuation(runner, first, kernels[first])
            assert list(owner.iterator) == []
            owner.done = True
            owner.close()
        assert units[first].safe() and not units[first].slot.dirty
        assert not controls.schedule(), 'Empty polling created an unchanged checkpoint'
        assert not wake.is_set()
    finally:
        if owner is not None:
            owner.close()
        cleanup(controls, workspace, units)


def test_pending_call_polls_stay_clean_but_real_end_marks_input_completed():
    from demiflow.execution.worker.dataflow_graph_runner import _KernelContinuation
    from test_operator_checkpoint_kernel import calls
    entered, release = threading.Event(), threading.Event()
    def business(row):
        entered.set()
        assert release.wait(3)
        return iter(())
    runner, (first, _), kernels = runner_for(business, lambda row: iter((row,)), start=False)
    runner._work_binding = None
    controls, workspace, wake, _, units = bind(runner, kernels)
    kernel, unit = kernels[first], units[first]
    kernel._calls = calls()  # Original call queue; original push installs its input token.
    owner = None
    def poll():
        nonlocal owner
        owner = _KernelContinuation(runner, first, kernel)
        assert list(owner.iterator) == []
        owner.done = True
        owner.close()
    try:
        assert list(runner._push_steps(first, 'input', rec({'v': 1}),
            input_position=(incoming(), 0))) == []
        assert entered.wait(1) and kernel.pending_input_tokens()
        generation = unit.slot.generation
        for _ in range(5):
            poll()
        assert unit.slot.generation == generation
        future = kernel._calls.jobs[0][2]
        release.set()
        future.result(timeout=2)
        wake.clear()
        poll()
        assert unit.slot.generation > generation and wake.is_set()
        progress, = unit.capture_inputs()
        assert progress['completed'] == ((0, 1),) and progress['pending'] == ()
    finally:
        release.set()
        if owner is not None:
            owner.close()
        cleanup(controls, workspace, units)


def test_full_local_output_preserves_safe_boundary_before_accepting_next_input():
    called = []
    def business(row):
        called.append(row)
        yield row
    runner, (first, _), kernels = runner_for(business, lambda row: iter((row,)), start=False)
    controls, workspace, _, _, units = bind(runner, kernels)
    unit = units[first]
    unit.outputs.max_rows = 1
    frozen = second = None
    try:
        list(runner._push_steps(first, 'input', rec({'id': 0}), input_position=(incoming(), 0)))
        assert unit.safe() and unit.outputs.needs_save and len(called) == 1
        second = runner._push_steps(first, 'input', rec({'id': 1}), input_position=(incoming(), 1))
        for _ in range(3):
            assert next(second) == 0
            assert unit.safe() and len(called) == 1
        # A local immutable handoff makes room. Business can resume while the
        # frozen originals still exist: no physical save/confirmation is faked.
        with unit.slot.lock:
            frozen = unit.outputs.capture()
            unit.outputs.accept(frozen)
        list(second)
        assert len(called) == 2 and unit.safe() and frozen.rows
    finally:
        if second is not None:
            second.close()
        if frozen is not None:
            frozen.close()
        cleanup(controls, workspace, units)


@pytest.mark.parametrize(('output', 'entry'), ((False, 'input'), (True, 'input'), (True, 'poll')))
def test_local_dependency_wait_drains_original_upstream_call_before_retry(output, entry):
    from demiflow.execution.worker.dataflow_graph_runner import _KernelContinuation
    from test_operator_checkpoint_kernel import calls
    entered, release = threading.Event(), threading.Event()
    seen = []
    def upstream(row):
        entered.set()
        assert release.wait(3)
        return iter((row,)) if output else iter(())
    def downstream(row):
        seen.append(row['v'])
        return iter(())
    runner, (first, second), kernels = runner_for(upstream, downstream, start=False)
    runner._work_binding = None
    controls, workspace, _, _, units = bind(runner, kernels, rows=1)
    kernels[first]._calls = calls()
    units[second].outputs.max_rows = 1
    units[second].outputs.append(rec({'prior': True}),
        streams=[dict(incoming(), producer_unit_id=units[second].slot.unit_id)])
    frozen = []
    def progress():
        # Model the downstream save waiting for its producer's own legal
        # boundary. No downstream result or upstream completion is fabricated.
        if units[first].safe() and not frozen:
            with units[second].slot.lock:
                handle = units[second].outputs.capture()
                units[second].outputs.accept(handle)
                frozen.append(handle)
    runner._checkpoint_wait_notification = progress
    iterator = owner = None
    try:
        assert list(runner._push_steps(first, 'input', rec({'v': 1}),
            input_position=(incoming(), 0))) == []
        assert entered.wait(1) and kernels[first].pending_input_tokens()
        release.set()
        if entry == 'poll':
            deadline = time.monotonic() + 2
            while not kernels[first]._calls.jobs[0][1].qsize() and time.monotonic() < deadline:
                time.sleep(.001)
            assert kernels[first]._calls.jobs[0][1].qsize() == 1
            owner = _KernelContinuation(runner, first, kernels[first])
            iterator = owner.iterator
        else:
            iterator = runner._push_steps(second, 'input', rec({'v': 0}),
                input_position=(incoming(), 0))
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            count = next(iterator, None) if owner is None else owner.context.run(next, iterator, None)
            if count is None:
                break
            time.sleep(.001)  # Let the original callback enqueue its END.
        assert frozen, 'A blocked downstream prevented the existing upstream call from retiring'
        assert seen == ([1] if entry == 'poll' else [0, 1] if output else [0])
        if owner is not None:
            owner.done = True
            owner.close()
        assert not kernels[first].pending_input_tokens()
        assert units[first].capture_inputs()[0]['completed'] == ((0, 1),)
        assert runner._active_graph is None
    finally:
        release.set()
        if iterator is not None and owner is None:
            iterator.close()
        if owner is not None:
            owner.close()
        for handle in frozen:
            handle.close()
        cleanup(controls, workspace, units)


def test_real_runner_captures_upstream_while_downstream_callback_holds_its_own_lock():
    entered, release = threading.Event(), threading.Event()
    def slow(row):
        entered.set()
        assert release.wait(4)
        yield row
    runner, (first, second), kernels = runner_for(lambda row: iter((row,)), slow, start=False)
    controls, workspace, wake, received, units = bind(runner, kernels)
    errors = []
    original = rec({'expensive': 'original'}, sequence=999)
    iterator = runner._push_steps(first, 'input', original, input_position=(incoming(), 80))
    def execute():
        try:
            list(iterator)
        except BaseException as error:
            errors.append(error)
    business = threading.Thread(target=execute)
    business.start()
    try:
        assert entered.wait(2)
        assert units[first].safe() and not units[second].safe()
        assert controls.schedule()
        receive(controls, wake)
        assert len(received) == 1
        candidate, (inputs, image) = received[0]
        assert candidate['unit']['occurrence_id'] == first
        assert inputs[0]['completed'] == ((80, 81),) and image['output_cursor'] == 1
        output, = units[first].outputs.rows
        assert output[1] == 0 and output[2].sequence == 999
        controls.confirm(candidate)
        release.set()
        business.join(3)
        assert not business.is_alive() and not errors
        with units[second].slot.lock:
            delivered, = units[second].capture_inputs()
        assert delivered['completed'] == ((0, 1),) and delivered['pending'] == ()
        assert delivered['stream']['producer_unit_id'] == units[first].slot.unit_id
    finally:
        release.set()
        business.join(3)
        iterator.close()
        cleanup(controls, workspace, units)


def test_real_runner_zero_outputs_absorbs_input_and_duplicate_never_reinvokes_business():
    invoked = []
    def reject(row):
        invoked.append(row)
        return iter(())
    runner, (first, second), kernels = runner_for(reject, lambda row: iter((row,)), start=False)
    controls, workspace, _, _, units = bind(runner, kernels)
    original = rec({'v': 7}, sequence=999)
    try:
        assert list(runner._push_steps(first, 'input', original, input_position=(incoming(), 9))) == []
        with units[first].slot.lock:
            captured, = units[first].capture_inputs()
        assert captured['completed'] == ((9, 10),) and units[second].capture_inputs() == ()
        with pytest.raises(DataflowError, match='already absorbed'):
            list(runner._push_steps(first, 'input', original, input_position=(incoming(), 9)))
        assert len(invoked) == 1
    finally:
        cleanup(controls, workspace, units)


def test_failed_or_cancelled_original_iterator_cannot_advance_input():
    runner, (first, _), kernels = runner_for(lambda row: (row for _ in range(9)), lambda row: iter((row,)), start=False)
    controls, workspace, _, _, units = bind(runner, kernels)
    iterator = runner._push_steps(first, 'input', rec({'v': 1}), input_position=(incoming(), 0))
    try:
        assert next(iterator) == 1
        assert not units[first].safe()
        iterator.close()
        assert not units[first].safe()
        with pytest.raises(DataflowError, match='active continuation'):
            units[first].capture_inputs()
    finally:
        iterator.close()
        cleanup(controls, workspace, units)


def test_fused_expansion_tracks_logical_positions_separately_from_repeated_record_sequences():
    seen = []
    def expand(row):
        return (row for _ in range(9))
    def consume(row):
        seen.append(row)
        return iter(())
    runner, (first, second), kernels = runner_for(expand, consume, start=False)
    controls, workspace, _, _, units = bind(runner, kernels, rows=1)
    try:
        list(runner._push_steps(first, 'input', rec({'v': 7}, sequence=999), input_position=(incoming(), 3)))
        first_input, = units[first].capture_inputs()
        second_input, = units[second].capture_inputs()
        assert first_input['completed'] == ((3, 4),)
        assert second_input['completed'] == ((0, 9),) and len(seen) == 9
        assert [row[1] for row in units[first].outputs.rows] == list(range(9))
    finally:
        cleanup(controls, workspace, units)


def test_actual_final_batch_keeps_pending_membership_until_original_finish_iterator_closes():
    from demiflow.execution.kernels.operator import OperatorKernel
    from demiflow.execution.worker.dataflow_graph_runner import _KernelContinuation
    from test_runtime_v3_k import spec, InputPort
    runner, (first, _), kernels = runner_for(
        lambda rows: [{'members': [row['v'] for row in rows]}], lambda row: iter((row,)), start=False)
    kernels[first].close()
    kernel = kernels[first] = OperatorKernel(spec('MapBatchesOp', dict(occurrence_id=first,
        program=first, batch_size=3, batch_format='rows'), inputs=[InputPort('input', 'incremental')]),
        services=runner.services, partition_id='p0')
    runner.e._kernels[(first, 'p0')] = kernel
    runner._work_binding = None
    controls, workspace, wake, _, units = bind(runner, kernels)
    owner = None
    try:
        for ordinal in (0, 1):
            list(runner._push_steps(first, 'input', rec({'v': ordinal}, sequence=999), input_position=(incoming(), ordinal)))
        pending, = units[first].capture_inputs()
        assert pending['represented'] == pending['pending'] == ((0, 2),) and pending['completed'] == ()
        runner._finished_ports = set()
        owner = _KernelContinuation(runner, first, kernel, port='input', edge_id='incoming')
        assert next(owner.iterator) == 1
        assert not units[first].safe()
        wake.clear()  # The pump may have consumed the earlier output wake.
        list(owner.iterator)
        # The producer's actual finish iterator has closed before its queued
        # downstream completes; the remaining outer owner only holds routing.
        assert units[first].safe() and owner.results is None
        assert runner._finished_ports == {'incoming'}
        assert wake.is_set()
        owner.done = True
        owner.close()
        completed, = units[first].capture_inputs()
        assert completed['completed'] == ((0, 2),) and completed['pending'] == ()
        assert units[first].outputs.rows[0][2].inline['members'] == (0, 1)
    finally:
        if owner is not None:
            owner.close()
        cleanup(controls, workspace, units)


def test_real_source_cursor_and_output_are_capturable_before_slow_downstream_finishes(tmp_path):
    from demiflow.data.sources import RangeSource
    from demiflow.execution.contracts.dataflow import SourceSnapshot, SourceSplit
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.sources.source_readers import RangeReader
    from demiflow.execution.worker.dataflow_graph_runner import _SourceContinuation
    from test_worker_checkpoint_capture import Files
    entered, release = threading.Event(), threading.Event()
    def slow(row):
        entered.set()
        assert release.wait(4)
        return iter(())
    runner, (source, _), kernels = runner_for(lambda row: iter((row,)), slow, start=False)
    kernels[source].close()
    kernels[source] = None
    del runner.e._kernels[(source, 'p0')]
    runner.e._node_specs[source].kind = 'source'
    runner.e._source_run = None
    runner._work_binding = None
    runner._source_rows_since_cut = 0
    runner._after_source_accept = lambda record, *, source: None
    services = SimpleNamespace(store=Files(tmp_path), bounds=runner.bounds, assignment=None,
        check_stop=lambda: None, programs={source: SimpleNamespace(value=RangeSource(5))})
    snapshot = SourceSnapshot(source, 'RangeSource', {'count': 5}, True, 'seek', None)
    locator = {'start': 0, 'end': 5}
    split = SourceSplit(identity([source, locator]), source, locator, {'next': 0}, None, 'local')
    reader = RangeReader(snapshot, services=services)
    reader.open(split, None)
    controls, workspace, wake, received, units = bind(runner, kernels, sources={source: (reader, split)})
    owner = _SourceContinuation(runner, source, split.split_id, reader, None)
    errors = []
    def execute():
        try:
            list(owner.iterator)
            owner.done = True
            owner.close()
        except BaseException as error:
            errors.append(error)
    business = threading.Thread(target=execute)
    business.start()
    try:
        assert entered.wait(2)
        assert units[source].safe() and reader.pending_record is None
        assert controls.schedule()
        receive(controls, wake)
        candidate, (cursor, pending) = received[0]
        assert cursor.next_sequence == 1 and cursor.offset['next'] == 1
        assert pending == () and cursor.pending_refs == ()
        assert units[source].outputs.rows[0][2].inline == {'id': 0}
        controls.confirm(candidate)
        release.set()
        business.join(3)
        assert not business.is_alive() and not errors
    finally:
        release.set()
        business.join(3)
        owner.close()
        reader.close()
        cleanup(controls, workspace, units)
