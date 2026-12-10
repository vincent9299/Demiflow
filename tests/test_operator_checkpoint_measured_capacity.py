"""Original default limits admit actual UDF rows in bounded checkpoint windows."""
import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.contracts.operator_checkpoint_spec import INPUT_CAPACITY_SCHEMA
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from test_operator_checkpoint_execution import operator_store_capability
from operator_checkpoint_measured_fixture import mapped
from operator_checkpoint_state_fixture import RunningTotal, HookTotal, TypedHookTotal, total_function


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_default_resources_run_unknown_udf_without_changing_data_limits(
        tmp_path, monkeypatch, operator_store_capability, mode):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    with RunContext.start(tmp_path/'run', execution=ExecutionConfig(
            workers=1, partitions=1, worker_mode=mode)) as run:
        original = dict(run.limits)
        actual = data.range(7).map(mapped, concurrency=1, node_concurrency=1).take_all(
            max_rows=10, max_bytes=1 << 20)
        assert actual == [{'id': i, 'value': 2*i} for i in range(7)]
        assert dict(run.limits) == original
        assert original['memory_bytes'] == 256 << 20
        physical = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')['physical']
        assert physical.bounds.max_row_bytes == original['max_row_bytes'] == 16 << 20
        assert physical.operator_checkpoint['schema'] == INPUT_CAPACITY_SCHEMA
        capacities = {unit['limits']['format_capacity_bytes']
            for unit in physical.operator_checkpoint['units'].values()}
        assert len(capacities) == 1 and 0 < capacities.pop() <= 32 << 20
        from dataclasses import replace
        from demiflow.execution.contracts.dataflow import thaw_json
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.planning.operator_checkpoints import validate_operator_checkpoint_resources
        sealed = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')
        # Seven original source/one-result map outputs can form at most three
        # disjoint binary heights. A terminal contributes no output forest;
        # only any remote input producers contribute its root allowance.
        for occurrence, unit in physical.operator_checkpoint['units'].items():
            assert unit['limits']['replay_root_count'] <= 3
        changed = thaw_json(physical.operator_checkpoint)
        for unit in changed['units'].values():
            unit['limits']['input_resident_bytes'] += 1
        with pytest.raises(DataflowError, match='original owner proofs'):
            validate_operator_checkpoint_resources(sealed['graph'], replace(physical, operator_checkpoint=changed))
        changed = thaw_json(physical.operator_checkpoint)
        for unit in changed['units'].values():
            unit['limits']['replay_root_count'] += 1
        with pytest.raises(DataflowError, match='original owner proofs'):
            validate_operator_checkpoint_resources(sealed['graph'], replace(physical, operator_checkpoint=changed))
        changed = thaw_json(physical.operator_checkpoint)
        for unit in changed['units'].values():
            unit['limits']['format_capacity_bytes'] //= 2
        with pytest.raises(DataflowError, match='original owner proofs'):
            validate_operator_checkpoint_resources(sealed['graph'], replace(physical, operator_checkpoint=changed))


def test_saved_original_must_fit_its_cold_reader_before_confirmation(tmp_path):
    from demiflow.execution.checkpoint.operator_validation import validate_saved_operator_manifest
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.operator_checkpoint import (
        INLINE_MANIFEST_SCHEMA, encode_operator_manifest, operator_manifest_media,
    )
    from demiflow.execution.contracts.operator_runtime import compact_operator_runtime
    from _operator_ledger_fixture import prepared
    from test_operator_checkpoint_compact import runtime
    from test_operator_checkpoint_journal import participants, output, saved_value, cursor
    with prepared(tmp_path, data.range(1)) as (execution, _):
        ledger, members = participants(execution)
        source, _ = members['source']
        emitted, _, _, _ = output(execution, source, [0], payload=lambda _: {'value': 'x' * 2048})
        value = saved_value(source, outputs=[emitted], cursor=cursor(source, 1))
        value.update(schema=INLINE_MANIFEST_SCHEMA, runtime=compact_operator_runtime(
            runtime(source_window_usage=[]), finished=False, bounds=execution._bounds))
        raw = encode_operator_manifest(value, bounds=execution._bounds)
        reference = execution._store.put(iter((raw,)), max_bytes=len(raw),
            media_type=operator_manifest_media(value))
        spec = dict(state_adapter='source', limits=dict(output_streams=1, output_ranges=1,
            output_segments=1, output_rows=1, format_capacity_bytes=4096))
        with pytest.raises(DataflowError) as failed:
            validate_saved_operator_manifest(reference, store=execution._store,
                bounds=execution._bounds, unit_spec=spec)
        assert failed.value.code == 'BUDGET_EXCEEDED'
        spec['limits']['format_capacity_bytes'] = 1 << 20
        assert validate_saved_operator_manifest(reference, store=execution._store,
            bounds=execution._bounds, unit_spec=spec)['outputs'][0]['coverage'] == ((0, 1),)
        # Validation alone must not advance the durable producer head.
        from demiflow.execution.contracts.operator_checkpoint import operator_unit_id
        assert ledger.head(operator_unit_id(source['unit'], bounds=execution._bounds)) is None


def test_terminal_forest_that_cannot_fit_does_not_retry_a_fixed_window(tmp_path):
    from types import SimpleNamespace
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.record_codec import encode_frame
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
    from demiflow.execution.worker.operator_terminal import capture_operator_terminal
    from test_operator_checkpoint_storage import worker_store
    from test_runtime_v3_d import make_record
    with worker_store(tmp_path, kind='terminal', dataset=data.range(1)) as (
            execution, ledger, candidate, work, client, _, wire):
        bounds = execution._bounds
        services = SimpleNamespace(store=execution._store, bounds=bounds,
            work=work, assignment=client._root._grant_assignment, check_stop=lambda: None)
        def frame_call(function, *args, retained=0, _frame_retained=0, **kwargs):
            return function(*args, resident_bytes=bounds.max_resident_bytes,
                retained=retained + _frame_retained, **kwargs)
        blocks = TerminalBlocks(services, work.partition_id, partitioned=False, frame_call=frame_call)
        occurrence = candidate['unit']['occurrence_id']
        node = ledger.nodes[occurrence]
        unit = SimpleNamespace(kernel=None, safe=lambda: True,
            outputs=SimpleNamespace(limits={'format_capacity_bytes': 2048}))
        runner = SimpleNamespace(bounds=bounds, services=services,
            _operator_units={occurrence: unit}, e=SimpleNamespace(_node_specs={occurrence: node}),
            _terminal_spec=node.kernel, _terminal_blocks=blocks)
        try:
            record = make_record(0, {'column' * 300: 1}, bounds)
            blocks.append(record, encode_frame(record, bounds))
            with pytest.raises(DataflowError, match='Terminal forest exceeds') as failed:
                capture_operator_terminal(runner, occurrence)
            assert failed.value.code == 'BUDGET_EXCEEDED'
            assert failed.value.context['capture_required_bytes'] > failed.value.context['capture_limit_bytes']
            assert not runner._capture_cleanup_roots
            assert blocks.rows == 1
        finally:
            blocks.close()


def test_impossible_output_frame_fails_before_writing_candidate_material(tmp_path):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.storage.operator_records import OperatorRecordWriter
    from test_operator_checkpoint_storage import worker_store
    from test_runtime_v3_d import make_record
    with worker_store(tmp_path) as (execution, _, _, work, _, store, _):
        writer = OperatorRecordWriter(store, bounds=execution._bounds,
            partition_id=work.partition_id, check_stop=lambda: None, max_frame_bytes=512)
        try:
            record = make_record(0, {'value': '\x00' * 100}, execution._bounds)
            with pytest.raises(DataflowError, match='sealed reader capacity') as failed:
                writer.append(0, record)
            assert failed.value.code == 'BUDGET_EXCEEDED'
            assert writer.failed and not writer.positions
            assert writer.blocks.rows == 0 and writer.blocks._tail is None
        finally:
            writer.close()


@pytest.mark.parametrize('boundary', ['frame', 'channel', 'exact', 'historical'])
def test_finite_frame_checks_original_capacity_before_any_append(boundary):
    from types import SimpleNamespace as NS
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.record_codec import frame_parts
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    from test_runtime_v3_d import make_record
    from test_runtime_v3_x import make_bounds
    bounds = make_bounds(max_row_bytes=16384, max_batch_bytes=32768)
    record = make_record(0, {'value': '\x00' * 1000}, bounds)
    target = 't' * 128
    size, parts = frame_parts(record, bounds, target=target)
    expected = b''.join(parts)
    assert len(expected) == size and size > 1024
    limits = {'progress_revision': 3 if boundary == 'historical' else 4,
              'format_capacity_bytes': size - 1024 - (boundary == 'frame')}
    if boundary == 'historical':
        limits['format_capacity_bytes'] = 1
    appended, opened = [], []
    def append(value, chunks, *, size):
        appended.append((value, b''.join(chunks), size))
    def frame(function, *args, **kwargs):
        result = function(*args, **kwargs)
        opened.append(result[1])
        return result
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.bounds, runner._checkpoint_window = bounds, None
    runner._operator_units = {'producer': NS(outputs=NS(limits=limits))}
    runner._frame_call = frame
    runner._finite_buffer = lambda spec: NS(bytes=0, append_parts=append)
    spec = NS(mode='finite_sealed', storage_bytes=size - (boundary == 'channel'))
    if boundary in ('frame', 'channel'):
        with pytest.raises(DataflowError, match='sealed reader capacity|reserved storage') as failed:
            runner._publish(record, edge=NS(producer='producer'), spec=spec, target=target)
        assert failed.value.code == 'BUDGET_EXCEEDED' and not appended
        assert list(opened[0]) == []  # Rejected frame has released its encoder.
    else:
        runner._publish(record, edge=NS(producer='producer'), spec=spec, target=target)
        assert appended == [(record, expected, size)]


@pytest.mark.parametrize(('mode', 'batches'), [('thread', False), ('process', True)])
def test_default_udf_iterator_close_preserves_confirmed_demand_on_reopen(
        tmp_path, monkeypatch, operator_store_capability, mode, batches):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    from test_operator_checkpoint_terminal_batches import heads
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    config = ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    def pipeline():
        source = data.range(4096).map(mapped, concurrency=1, node_concurrency=1)
        return source.iter_batches(batch_size=4, batch_format='pyarrow') if batches else source.iter_rows()
    with pytest.raises(RuntimeError, match='after original consumer-close publication'):
        with RunContext.start(tmp_path / 'run', execution=config) as run:
            reference = run.ref
            iterator = pipeline()
            try:
                first = next(iterator)
                assert (first.to_pylist() if batches else [first]) == [mapped({'id': i})
                    for i in range(4 if batches else 1)]
            finally:
                iterator.close()
            physical = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')['physical']
            assert physical.operator_checkpoint['schema'] == INPUT_CAPACITY_SCHEMA
            assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'
            raise RuntimeError('after original consumer-close publication')
    source, = [head for head in heads(run) if head['source_cursor']]
    assert source['completion']['reason'] == 'demand_satisfied'
    assert not source['source_cursor']['end_of_input']
    position = source['source_cursor']['next_sequence']
    def forbidden(*args, **kwargs):
        raise AssertionError('Published consumer-close results must not recompile or start new source work')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=config):
        values = list(pipeline())
        recovered = [row for batch in values for row in batch.to_pylist()] if batches else values
        assert 0 < len(recovered) <= position < 4096
        assert recovered == [mapped({'id': i}) for i in range(len(recovered))]


@pytest.mark.parametrize(('mode', 'actor'), [
    ('thread', RunningTotal), ('process', total_function),
    ('thread', HookTotal), ('process', TypedHookTotal)])
def test_default_state_capacity_recovers_original_state_and_consumed_prefix(
        tmp_path, monkeypatch, operator_store_capability, mode, actor, execution=None, unfused=False):
    import json
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.contracts.operator_checkpoint_spec import INPUT_CAPACITY_SCHEMA
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    from test_operator_checkpoint_state import hold_source_after
    from demiflow.execution.kernels import image_pack
    original_images = image_pack.snapshot_kernel_images
    def no_duplicate_state(images, **kwargs):
        assert not images, 'Physical release must reuse independent final state authority'
        return original_images(images, **kwargs)
    monkeypatch.setattr(image_pack, 'snapshot_kernel_images', no_duplicate_state)
    from test_operator_checkpoint_remote import independent_unfused
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow',
        independent_unfused if unfused else compile_operator_checkpoint_dataflow)
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent state recovery requested a common cut or recompilation')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    original, selected = dataflow.DataflowExecution._pump_once, []
    def interrupt(owner, **kwargs):
        result = original(owner, **kwargs)
        with owner._action.context.journal._connection() as db:
            found = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE "
                "json_extract(head,'$.state_refs.kernel') IS NOT NULL "
                "AND json_extract(head,'$.inputs[0].completed[0][1]')>0 "
                "AND json_extract(head,'$.completion') IS NULL LIMIT 1").fetchone()
        if found:
            selected.append(json.loads(found[0]))
            raise RuntimeError('interrupt confirmed default semantic state')
        return result
    def pipeline():
        return data.range(11).map(actor() if actor is total_function else actor,
            concurrency=1, node_concurrency=1, callable_scope='stage').take_all(
                max_rows=12, max_bytes=1 << 20)
    config = execution or ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    if unfused:
        # A legal default layout may finish its finite source before the
        # stateful cohort starts. Do not pause that source waiting for a
        # downstream head. Exercise one original small buffering candidate
        # to observe a nonfinal state head in either transport layout.
        from demiflow.execution.worker import operator_plan
        original_limits = operator_plan.operator_checkpoint_limits
        def narrow(*args, **kwargs):
            return original_limits(*args, **{**kwargs, 'output_rows': 1})
        monkeypatch.setattr(operator_plan, 'operator_checkpoint_limits', narrow)
        release_source = lambda: None
    else:
        release_source = hold_source_after(monkeypatch, 2, max_grant_rows=2)
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    with pytest.raises(RuntimeError, match='interrupt confirmed default semantic state'):
        with RunContext.start(tmp_path/'run', execution=config) as run:
            reference = run.ref
            assert run.limits['memory_bytes'] == 256 << 20
            assert run.limits['max_state_bytes'] == 16 << 20
            pipeline()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(timeout=10)
        assert not finalizer.is_alive()
    assert selected and run._lease is None
    sealed = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')
    assert sealed['physical'].operator_checkpoint['schema'] == INPUT_CAPACITY_SCHEMA
    release_source()
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=config):
        assert pipeline() == [dict(id=i, total=i*(i+1)//2, count=i+1) for i in range(11)]


def test_borrowed_state_becomes_detached_once_in_the_complete_image():
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.kernels.operator_state import snapshot_auto_state, restore_auto_state
    from demiflow.execution.kernels.task_scope import snapshot_resident_function, restore_resident_function
    limit = 1 << 20
    owner = RunningTotal()
    owner({'id': 3})
    borrowed = snapshot_auto_state(owner, max_bytes=limit, detach=False)
    expected = snapshot_auto_state(owner, max_bytes=limit)
    raw = state_codec.dumps(borrowed, max_bytes=limit)
    assert state_codec.loads(raw, max_bytes=limit) == expected
    owner({'id': 7})
    restored = state_codec.loads(raw, max_bytes=limit)
    target = RunningTotal()
    restore_auto_state(target, restored, max_bytes=limit, adopt=True)
    assert target({'id': 2}) == dict(id=2, total=5, count=2)
    assert owner.seen == [3, 7]
    assert state_codec.loads(raw, max_bytes=limit) == expected
    function = total_function()
    function({'id': 3})
    original = snapshot_resident_function(function, max_bytes=limit)
    raw = state_codec.dumps(snapshot_resident_function(function, max_bytes=limit, detach=False), max_bytes=limit)
    function({'id': 7})
    recovered = total_function()
    restore_resident_function(recovered, state_codec.loads(raw, max_bytes=limit), max_bytes=limit, adopt=True)
    assert recovered({'id': 2}) == dict(id=2, total=5, count=2)
    assert function({'id': 0}) == dict(id=0, total=10, count=3)
    assert state_codec.loads(raw, max_bytes=limit) == original


def test_semantic_image_must_fit_cold_reconstruction_before_confirmation(tmp_path):
    from dataclasses import asdict
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.operator_checkpoint import (
        INLINE_MANIFEST_SCHEMA, encode_operator_manifest, operator_manifest_media, operator_unit_id)
    from demiflow.execution.contracts.operator_runtime import compact_operator_runtime
    from demiflow.execution.checkpoint.operator_validation import validate_saved_operator_manifest
    from demiflow.execution.kernels.operator import IMAGE_MEDIA_TYPE, _fixed_batch_image_template
    from test_operator_checkpoint_storage import worker_store
    from test_operator_checkpoint_journal import saved_value
    from test_operator_checkpoint_compact import runtime
    with worker_store(tmp_path) as (execution, ledger, candidate, work, client, store, wire):
        bounds = execution._bounds
        image = _fixed_batch_image_template()
        image['state'] = {'mode': 'hooks', 'value': [None]*3000}
        raw = state_codec.dumps(image, max_bytes=bounds.max_state_bytes)
        peak = state_codec.image_decode_workspace(raw)
        assert peak > 2*len(raw)
        image_ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=IMAGE_MEDIA_TYPE)
        value = saved_value(candidate, states={'kernel': asdict(image_ref)})
        value.update(schema=INLINE_MANIFEST_SCHEMA, runtime=compact_operator_runtime(
            runtime(), finished=False, bounds=bounds))
        encoded = encode_operator_manifest(value, bounds=bounds)
        reference = store.put(iter((encoded,)), max_bytes=len(encoded), media_type=operator_manifest_media(value))
        spec = dict(state_adapter='kernel', limits=dict(output_streams=1, output_ranges=1,
            output_segments=1, output_rows=1, format_capacity_bytes=1 << 20,
            image_bytes=len(raw), image_workspace_bytes=2*len(raw)))
        with pytest.raises(DataflowError) as failed:
            validate_saved_operator_manifest(reference, store=store, bounds=bounds, unit_spec=spec)
        assert failed.value.code == 'BUDGET_EXCEEDED'
        spec['limits']['image_workspace_bytes'] = peak
        assert validate_saved_operator_manifest(reference, store=store, bounds=bounds,
            unit_spec=spec)['state_refs']['kernel'] == asdict(image_ref)
        assert ledger.head(operator_unit_id(candidate['unit'], bounds=bounds)) is None
