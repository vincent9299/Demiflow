"""Original finite readers resume from the operator's represented input prefix."""
from dataclasses import replace
import json
from pathlib import Path

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_file_sources import limits
from test_operator_checkpoint_finite_sealed import independent_finite


def force_original_finite_edges(monkeypatch, *, source_only=False):
    from demiflow.planning import dataflow_place
    from demiflow.execution.action_driver import dataflow
    original = dataflow_place.plan_exchanges
    def finite(graph, stages, **kwargs):
        proposed, exchanges = original(graph, stages, **kwargs)
        if kwargs.get('exchange_overrides') is not None:
            return proposed, exchanges
        # Exercise another legal original transport through the full planner,
        # including its normal placement, storage, scopes and sealing checks.
        source_edges = {edge.edge_id for edge in graph.edges if edge.producer in graph.sources}
        exchanges = tuple(replace(edge, mode='finite_sealed', scope_id='scope-' + edge.edge_id,
            storage_bytes=kwargs['bounds'].max_spill_bytes)
            if not source_only or edge.edge_id in source_edges else edge for edge in exchanges)
        return original(graph, stages, **{**kwargs, 'exchange_overrides': exchanges})
    monkeypatch.setattr(dataflow_place, 'plan_exchanges', finite)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_finite)


@pytest.mark.parametrize(('mode', 'workers', 'restore', 'narrow_window'), [
    ('thread', 3, False, True), ('process', 1, True, True), ('thread', 1, False, False)])
def test_scalar_finite_reader_skips_saved_inputs_without_reinvoking_paid_work(
        tmp_path, monkeypatch, operator_store_capability, mode, workers, restore, narrow_window):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    force_original_finite_edges(monkeypatch)
    def forbidden(*args, **kwargs):
        raise AssertionError('Finite row reader requested a common cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    from demiflow.execution.worker import operator_plan
    original_limits = operator_plan.operator_checkpoint_limits
    def narrow(*args, **kwargs):
        return original_limits(*args, **{**kwargs, 'output_rows': 1})
    # The planner normally tries this same bounded window under pressure.
    # Use it deterministically to exercise a partial head, not capture timing.
    if narrow_window:
        monkeypatch.setattr(operator_plan, 'operator_checkpoint_limits', narrow)
    count = 11
    audit = str(tmp_path / 'calls.jsonl')
    def paid(row):
        import uuid
        import time
        time.sleep(.1)  # Leave an actual unfinished call beside the saved prefix.
        result = dict(id=row['id'], answer=uuid.uuid4().hex)
        with open(audit, 'a') as stream:
            stream.write(json.dumps(result) + '\n')
        return result
    def pipeline():
        return data.range(count).map(paid, concurrency=1, node_concurrency=1).take_all(
            max_rows=count, max_bytes=1048576)
    declared = {**limits(), 'max_batch_bytes': 32 << 20, 'max_state_bytes': 2 << 20,
                'max_control_bytes': 32 << 20}
    execution = ExecutionConfig(workers=workers, partitions=1, worker_mode=mode)
    selected = []
    pump = dataflow.DataflowExecution._pump_once
    def interrupt(owner, **kwargs):
        result = pump(owner, **kwargs)
        occurrence, = [node.occurrence_id for node in owner._graph.nodes if node.kernel.kind == 'MapOp']
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        for head in heads:
            if head['candidate']['unit']['occurrence_id'] == occurrence and head['completion'] is None:
                consumed = sum(end - start for item in head['inputs'] for start, end in item['completed'])
                if 0 < consumed < count:
                    selected.append(head)
                    raise RuntimeError('interrupt saved finite row input')
        return result
    if restore:
        with pytest.raises(RuntimeError, match='saved finite row input') as failure:
            with RunContext.start(tmp_path / 'run', limits=declared, execution=execution) as run:
                reference = run.ref
                with monkeypatch.context() as patch:
                    patch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
                    pipeline()
        finalizer = getattr(run, '_drain_finalizer', None)
        if finalizer is not None:
            finalizer.join(10)
        assert selected and run._lease is None, getattr(failure.value, '__notes__', ())
        through = selected[-1]['inputs'][0]['completed'][-1][1]
        before = [json.loads(line) for line in Path(audit).read_text().splitlines()]
        monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
        with RunContext.resume(reference, execution=execution):
            result = pipeline()
        after = [json.loads(line) for line in Path(audit).read_text().splitlines()]
        for row in before:
            if row['id'] < through:
                assert after.count(row) == 1
                assert sum(item['id'] == row['id'] for item in after) == 1
                assert result[row['id']] == row
    else:
        with RunContext.start(tmp_path / 'run', limits=declared, execution=execution):
            result = pipeline()
    assert [row['id'] for row in result] == list(range(count))


@pytest.mark.parametrize('default_resources', [False, True])
def test_finite_partial_batch_resumes_original_members_without_refeeding_them(
        tmp_path, monkeypatch, operator_store_capability, default_resources):
    import threading
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.worker.finite_input import FiniteInputDrain
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    force_original_finite_edges(monkeypatch)
    release, reached, saved = threading.Event(), threading.Event(), []
    step, pump = FiniteInputDrain._step_frame, dataflow.DataflowExecution._pump_once
    def paused(reader, owner, edge, entry, position):
        result = yield from step(reader, owner, edge, entry, position)
        if reader.runner.e._node_specs[edge.consumer].kernel.kind == 'MapBatchesOp' and reader._selected == 2:
            # Delay original finite input between rows at a real safe boundary.
            # The Saver remains free; cancellation still drains this reader.
            reached.set()
            while not release.wait(.01):
                reader._services.check_stop()
        return result
    def interrupt(owner, **kwargs):
        result = pump(owner, **kwargs)
        with owner._action.context.journal._connection() as db:
            row = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE "
                "(json_extract(head,'$.state_refs.kernel') IS NOT NULL OR json_extract(head,'$.kernel') IS NOT NULL) AND "
                "json_array_length(head,'$.inputs[0].pending')>0 LIMIT 1").fetchone()
        if row is not None:
            saved.append(json.loads(row[0]))
            raise RuntimeError('interrupt saved finite partial batch')
        return result
    def batch(rows):
        return [dict(members=[row['id'] for row in rows])]
    def pipeline():
        return data.range(8).map_batches(batch, batch_size=3, batch_format='rows').take_all(
            max_rows=4, max_bytes=1048576)
    def forbidden(*args, **kwargs):
        raise AssertionError('Finite batch requested a common cut or recompilation')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode='thread')
    declared = None if default_resources else {**limits(), 'max_batch_bytes': 32 << 20, 'max_state_bytes': 2 << 20,
                'max_control_bytes': 32 << 20}
    try:
        with pytest.raises(RuntimeError, match='saved finite partial batch'):
            with RunContext.start(tmp_path / 'run', limits=declared, execution=execution) as run:
                reference = run.ref
                with monkeypatch.context() as patch:
                    patch.setattr(FiniteInputDrain, '_step_frame', paused)
                    patch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
                    pipeline()
    finally:
        release.set()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert reached.is_set() and run._lease is None
    assert saved[0]['inputs'][0]['pending'] == [[0, 2]]
    assert not saved[0]['inputs'][0]['completed']
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=execution):
        assert pipeline() == [dict(members=[0, 1, 2]), dict(members=[3, 4, 5]), dict(members=[6, 7])]


@pytest.mark.parametrize('routing', ['hash', 'broadcast'])
def test_finite_reader_uses_selected_target_ordinals_across_original_producers(
        tmp_path, monkeypatch, operator_store_capability, routing):
    from collections import Counter
    from test_operator_checkpoint_routing import routed_plan
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    routed_plan(monkeypatch, routing)
    force_original_finite_edges(monkeypatch)
    declared = {**limits(), 'max_batch_bytes': 32 << 20, 'max_state_bytes': 2 << 20,
                'max_control_bytes': 32 << 20}
    with RunContext.start(tmp_path / 'run', limits=declared,
            execution=ExecutionConfig(workers=5, partitions=2, worker_mode='thread')) as run:
        rows = data.range(9).select_columns(['id']).take_all(max_rows=18, max_bytes=1048576)
        assert Counter(row['id'] for row in rows) == Counter({i: 2 if routing == 'broadcast' else 1 for i in range(9)})
        physical = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')['physical']
        assert all(edge.mode == 'finite_sealed' for edge in physical.exchanges)
        assert any(edge.routing == routing and len(edge.consumer_partitions) == 2 for edge in physical.exchanges)
        with run.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        assert all(head['completion'] is not None for head in heads)
        for head in heads:
            for item in head['inputs']:
                assert not item['pending'] and item['represented'] == item['completed']
                assert len(item['completed']) <= 1
                assert not item['completed'] or item['completed'][0][0] == 0


@pytest.mark.parametrize('kind', ['empty_output', 'early_take'])
@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_finite_scalar_input_preserves_zero_output_and_demand_completion(
        tmp_path, monkeypatch, operator_store_capability, kind, mode):
    from demiflow.execution.checkpoint import operator_finite
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    force_original_finite_edges(monkeypatch)
    validate, checked = operator_finite.validate_finite_completion, []
    def verify(facts, exact, **kwargs):
        if exact.get('unused_inputs'):
            changed = thaw_json(exact)
            changed['unused_inputs'][0]['coverage']['ranges'][0][1] += 1
            with pytest.raises(DataflowError, match='saved original producer material'):
                validate(facts, changed, **kwargs)
            changed = thaw_json(exact)
            changed['inputs'][0]['coverage']['ranges'] = []
            changed['unused_inputs'][0]['coverage']['ranges'][0][0] = 0
            with pytest.raises(DataflowError, match='saved input progress'):
                validate(facts, changed, **kwargs)
            edge = next(edge for edge in kwargs['graph'].edges if edge.edge_id == kwargs['spec'].edge_id)
            changed_facts = {**facts, edge.consumer: {**facts[edge.consumer],
                'completion': {'reason': 'source_exhausted'}}}
            with pytest.raises(DataflowError, match='confirmed local stop'):
                validate(changed_facts, exact, **kwargs)
            checked.append(True)
        return validate(facts, exact, **kwargs)
    monkeypatch.setattr(operator_finite, 'validate_finite_completion', verify)
    declared = {**limits(), 'max_batch_bytes': 32 << 20, 'max_state_bytes': 2 << 20,
                'max_control_bytes': 32 << 20}
    with RunContext.start(tmp_path / 'run', limits=declared,
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode=mode)):
        if kind == 'empty_output':
            assert data.range(7).filter(lambda row: False).take_all(max_rows=7, max_bytes=1048576) == []
        else:
            assert data.range(7).select_columns(['id']).take(3) == [dict(id=i) for i in range(3)]
    if kind == 'early_take':
        assert checked


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_finite_take_recovers_confirmed_stop_without_consuming_unused_material(
        tmp_path, monkeypatch, operator_store_capability, mode):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.journal.operator_checkpoints import OperatorCheckpointJournal
    from demiflow.execution.contracts.operator_checkpoint import operator_candidate_id
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    force_original_finite_edges(monkeypatch)
    confirm, saved = OperatorCheckpointJournal.confirm, OperatorCheckpointJournal.saved
    interrupted = []
    def after(ledger, candidate_id, result):
        if result and not interrupted:
            with ledger.journal._connection() as db:
                found = db.execute('SELECT head FROM runtime_operator_checkpoints WHERE head_candidate_id=?',
                    (candidate_id,)).fetchone()
            head = None if found is None else json.loads(found[0])
            if head is not None and head['completion'] is not None and head['completion']['reason'] == 'demand_satisfied':
                interrupted.append(head)
                raise RuntimeError('lost finite stop confirmation')
        return result
    def confirm_reply(ledger, candidate_id, **kwargs):
        if interrupted:
            raise RuntimeError('lost finite stop confirmation')
        return after(ledger, candidate_id, confirm(ledger, candidate_id, **kwargs))
    def saved_reply(ledger, manifest, **kwargs):
        if interrupted:
            raise RuntimeError('lost finite stop confirmation')
        result = saved(ledger, manifest, **kwargs)
        return after(ledger, operator_candidate_id(manifest['candidate'], bounds=ledger.bounds), result)
    monkeypatch.setattr(OperatorCheckpointJournal, 'confirm', confirm_reply)
    monkeypatch.setattr(OperatorCheckpointJournal, 'saved', saved_reply)
    declared = {**limits(), 'max_batch_bytes': 32 << 20, 'max_state_bytes': 2 << 20,
                'max_control_bytes': 32 << 20}
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    def pipeline():
        return data.range(7).select_columns(['id']).take(3)
    with pytest.raises(DataflowError, match='UNKNOWN_EFFECT: Original operator checkpoint request'):
        with RunContext.start(tmp_path/'run', limits=declared, execution=execution) as run:
            reference = run.ref
            pipeline()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
        assert not finalizer.is_alive()
    assert interrupted and run._lease is None
    monkeypatch.setattr(OperatorCheckpointJournal, 'confirm', confirm)
    monkeypatch.setattr(OperatorCheckpointJournal, 'saved', saved)
    def forbidden(*args, **kwargs):
        raise AssertionError('Finite stop recovery recompiled the original pipeline')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=execution) as resumed:
        assert pipeline() == [dict(id=i) for i in range(3)]
        with resumed.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        terminal, = [head for head in heads if 'terminal' in head['state_refs']]
        assert terminal['completion']['reason'] == 'demand_satisfied'
        assert terminal['inputs'][0]['completed'] == [[0, 3]]
        assert terminal['inputs'][0]['represented'] == [[0, 3]]
        assert not terminal['inputs'][0]['pending']


@pytest.mark.parametrize('mode', ['thread', 'process'])
@pytest.mark.parametrize('interrupt', [False, True])
def test_stopping_an_active_expansion_keeps_its_original_finite_input_pending(
        tmp_path, monkeypatch, operator_store_capability, mode, interrupt):
    from operator_checkpoint_state_fixture import slow_finite_expansion
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.journal.operator_checkpoints import OperatorCheckpointJournal
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    force_original_finite_edges(monkeypatch, source_only=True)
    declared = {**limits(), 'max_batch_bytes': 32 << 20, 'max_state_bytes': 2 << 20,
                'max_control_bytes': 32 << 20}
    execution = ExecutionConfig(workers=3, partitions=1, worker_mode=mode)
    saved, confirm = OperatorCheckpointJournal.saved, OperatorCheckpointJournal.confirm
    stopped = []
    def after(result, head):
        if result and head['completion'] is not None and any(item['pending'] for item in head['inputs']):
            stopped.append(head)
            raise RuntimeError('lost finite expansion stop reply')
        return result
    def saved_reply(ledger, manifest, **kwargs):
        if stopped:
            raise RuntimeError('lost finite expansion stop reply')
        return after(saved(ledger, manifest, **kwargs), manifest)
    def confirm_reply(ledger, candidate_id, **kwargs):
        if stopped:
            raise RuntimeError('lost finite expansion stop reply')
        result = confirm(ledger, candidate_id, **kwargs)
        if result:
            with ledger.journal._connection() as db:
                raw, = db.execute('SELECT head FROM runtime_operator_checkpoints WHERE head_candidate_id=?',
                                  (candidate_id,)).fetchone()
            return after(result, json.loads(raw))
        return result
    def pipeline():
        return data.range(7).flat_map(slow_finite_expansion).take(2)
    expected = [{'id': 0, 'copy': i} for i in range(2)]
    if interrupt:
        with monkeypatch.context() as fault:
            fault.setattr(OperatorCheckpointJournal, 'saved', saved_reply)
            fault.setattr(OperatorCheckpointJournal, 'confirm', confirm_reply)
            with pytest.raises(DataflowError, match='UNKNOWN_EFFECT: Original operator checkpoint request'):
                with RunContext.start(tmp_path/'run', limits=declared, execution=execution) as run:
                    reference = run.ref
                    pipeline()
            finalizer = getattr(run, '_drain_finalizer', None)
            if finalizer is not None:
                finalizer.join(10)
                assert not finalizer.is_alive()
            assert run._lease is None and stopped
        def forbidden(*args, **kwargs):
            raise AssertionError('Finite expansion stop recovery recompiled')
        monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
        from demiflow.execution.kernels.operator import OperatorKernel
        push = OperatorKernel.push
        def resumed_push(kernel, *args, **kwargs):
            assert kernel.spec.kind != 'FlatMapOp', 'Confirmed stopped expansion was invoked again'
            return push(kernel, *args, **kwargs)
        monkeypatch.setattr(OperatorKernel, 'push', resumed_push)
        with RunContext.resume(reference, execution=execution) as run:
            assert pipeline() == expected
    else:
        with RunContext.start(tmp_path/'run', limits=declared, execution=execution) as run:
            assert pipeline() == expected
    with run.journal._connection() as db:
        heads = [json.loads(row[0]) for row in db.execute(
            'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
    pending = [item for head in heads for item in head['inputs'] if item['pending']]
    assert pending and all(item['represented'] != item['completed'] for item in pending)


def test_finite_authorized_drain_releases_only_closed_transport_after_real_handoff():
    import time
    from types import SimpleNamespace
    from demiflow.execution.worker.finite_input import FiniteInputDrain
    closed = []
    runner = SimpleNamespace(services=None, _active_input_handoff=object(),
        _paused=True, _closed_inputs={'stopped'}, _finished_inputs=set(), _drained_inputs=set())
    runner._input_drained = lambda *key: runner._drained_inputs.add(key)
    reader = FiniteInputDrain(runner)
    reader._entries = {'live': [{'producer': 'p'}], 'stopped': [{'producer': 'p'}, {'producer': 'q'}]}
    reader._states = {'stopped': {'positions': {'p': 2, 'q': 0}}}
    reader._active = ('stopped', 'p')
    reader._stream = SimpleNamespace(close=lambda: closed.append(True))
    assert reader.drain_closed(max_records=1, deadline=time.monotonic()+1) == 0
    assert not closed and not runner._drained_inputs
    runner._active_input_handoff = None
    assert reader.drain_closed(max_records=1, deadline=time.monotonic()+1) == 1
    assert runner._drained_inputs == {('stopped', 'p')}
    assert reader.drain_closed(max_records=1, deadline=time.monotonic()+1) == 1
    assert reader.drain_closed(max_records=1, deadline=time.monotonic()+1) == 0
    assert closed == [True] and not runner._finished_inputs
    assert runner._drained_inputs == {('stopped', 'p'), ('stopped', 'q')}
    assert reader._states['stopped']['positions'] == {'p': 2, 'q': 0}


def test_unstarted_restore_retry_releases_completion_hold_before_another_birth():
    from types import SimpleNamespace
    from test_module_07_real_completion_owners import actual_completion_owners
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    graph, physical, stage, work, proof, budget, owner, execution, _ = actual_completion_owners()
    execution._graph, execution._physical = graph, physical
    execution._control_residency = owner
    execution._services = SimpleNamespace(journal_service=object())
    execution._endpoints = {'allocation': object()}
    def pending(*args, **kwargs):
        assert budget.usage()['completion'] == proof.peak_bytes
        assert owner._completion_reservations[work.work_id]['epoch'] is None
        raise DataflowError('CAPACITY_PENDING', 'Original restore workspace is busy',
            retryable=True, context={'operator_dispatch_capacity_pending': True})
    execution._prepare_work_restore = pending
    try:
        for birth in ('first', 'next'):
            lease = SimpleNamespace(allocation_id='allocation', boot_id=birth)
            assert DataflowExecution._dispatch_work(execution, lease, stage, work) is False
            assert not owner._completion_reservations and budget.usage()['completion'] == 0
            assert not execution._phase_work_assignments and not execution._work_restore_refs
    finally:
        owner.close()
    assert not any(budget.usage().values())
