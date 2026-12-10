"""Missing historical counts stay unknown and frontier reads use original control room."""
from collections import deque
from dataclasses import replace
from types import SimpleNamespace as Value

import pytest

from demiflow.execution.action_driver.control_residency import DriverControlResidency, _RETAINED_FIELDS
from demiflow.execution.contracts.dataflow_codec import compute_participant_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity, document
from demiflow.execution.journal.dataflow_operator_observations import restore_node_metrics, _observation_totals
from demiflow.execution.journal.run_telemetry import committed_graph_metrics, observe_stream_progress
from demiflow.execution.scheduler.control_budget import ControlBudget
from test_module_15_typed_closures import stored, put


def execution_for(store, bounds, *, capacity=1 << 20, tracked=True):
    stages = tuple(Value(stage_id=identity(name), partitions=('p0',), occurrences=(name,))
                   for name in ('source', 'map'))
    execution = Value(_action=Value(action_id='action', _track_input_progress=tracked),
        _physical=Value(stages=stages), _store=store, _bounds=replace(bounds, max_state_bytes=128 << 10),
        _graph=Value(nodes=tuple(Value(occurrence_id=name, kernel=Value(configuration={}))
            for name in ('source', 'map')), terminals=('map',)), _polled_events=deque())
    for field in _RETAINED_FIELDS:
        setattr(execution, field, {})
    execution._chunk_gc_cursor = None
    execution._unavailable_node_metric_bases = set()
    execution._observation_labels = {'map': 'map'}
    execution._services = Value(diagnostics=False)
    budget = ControlBudget(capacity_bytes=capacity, completion_bytes=capacity // 4)
    execution._control_residency = DriverControlResidency(execution, budget)
    from contextlib import contextmanager
    def snapshot():
        return dict(physical=execution._physical,graph=execution._graph,node_metrics=execution._node_metrics,
            unavailable_node_metric_bases=execution._unavailable_node_metric_bases,
            restored_metric_output_baseline=execution._restored_metric_output_baseline,
            labels=execution._observation_labels,metadata={'diagnostics_availability':'disabled'})
    @contextmanager
    def borrowed(*,labels):
        yield {**snapshot(),'labels':labels}
    execution.observation_snapshot=borrowed
    execution.snapshot=snapshot
    execution._control_residency.action_id='action'
    return execution, budget


def restore(execution,image):
    original=execution._control_residency
    result=restore_node_metrics(image,action_id='action',graph=execution._graph,physical=execution._physical,
        store=execution._store,bounds=execution._bounds,control=original,
        track_input_progress=execution._action._track_input_progress)
    assert result['action_id']=='action' and result['control_owner'] is original
    with pytest.raises(TypeError):
        result['node_metrics']['foreign']={}
    execution._node_metrics={k:dict(v) for k,v in result['node_metrics'].items()}
    execution._restored_chunk_metric_rows={k:dict(v) for k,v in result['restored_chunk_metric_rows'].items()}
    execution._unavailable_node_metric_bases=set(result['unavailable_node_metric_bases'])
    execution._restored_metric_output_baseline=result['restored_metric_output_baseline']


def image_for(execution, ref, *, chunk=False):
    contributions, specs = [], {}
    for stage in execution._physical.stages:
        work_id = identity(['work', stage.stage_id])
        work = Value(work_id=work_id, stage_id=stage.stage_id, partition_id='p0', chunk=object() if chunk else None)
        specs[work_id] = work
        participant = compute_participant_id(stage.stage_id, 'p0', work_id=work_id if chunk else None)
        contributions.append(Value(participant_id=participant, work_id=work_id, cut_id='cut',
            operator_states={identity(['worker-frontier', 'p0']): ref} if ref else {}))
    return Value(schema='demiflow.dataflow_recovery_image.v6' if chunk else 'demiflow.dataflow_recovery_image.v5',
        contributions=tuple(contributions), cut=Value(work_specs=specs, cut_id='cut', final=False),
        resume_work_ids=tuple(specs))


@pytest.mark.parametrize('missing', (False, True))
def test_original_colocated_frontier_read_once_without_invented_history(tmp_path, monkeypatch, missing):
    with stored(tmp_path) as (_, store, bounds):
        execution, budget = execution_for(store, bounds)
        metrics = {} if missing else {'source': {'rows_input': 99, 'rows_output': 128},
                                      'map': {'rows_input': 88, 'rows_output': 126}}
        ref = put(store, document({'schema': 'demiflow.worker-frontier.v3', 'metrics': metrics}), 'application/json')
        image = image_for(execution, ref)
        reads, original = [], store.read
        def read(ref, **kwargs):
            assert budget.usage()['control'] > execution._control_residency._retained.size
            reads.append(ref)
            return original(ref, **kwargs)
        monkeypatch.setattr(store, 'read', read)
        try:
            restore(execution, image)
            assert reads == [ref]
            assert budget.usage()['control'] == execution._control_residency._retained.size
            if missing:
                assert execution._node_metrics == {}
                assert execution._unavailable_node_metric_bases == {('source', 'p0'), ('map', 'p0')}
                assert _observation_totals(execution.snapshot(), ('map',))['emitted'] is None
                execution._node_metrics[('map', 'p0')] = {'rows_input': 2, 'rows_output': 3}
                assert _observation_totals(execution.snapshot(), ('map',)) == {
                    'in': 2, 'input_scope': 'attempt', 'emitted': None}
                assert observe_stream_progress(execution, Value(metrics={}), labels=execution._observation_labels) == 5
            else:
                assert execution._node_metrics[('map', 'p0')] == {'rows_input': 0, 'rows_output': 126}
                assert not execution._unavailable_node_metric_bases
                assert execution._restored_metric_output_baseline == 254
                assert _observation_totals(execution.snapshot(), ('map',))['emitted'] == 126
                assert observe_stream_progress(execution, Value(metrics={}), labels=execution._observation_labels) == 0
                execution._node_metrics[('map', 'p0')] = {'rows_input': 2, 'rows_output': 129}
                assert observe_stream_progress(execution, Value(metrics={}), labels=execution._observation_labels) == 5
        finally:
            execution._control_residency.close()
        assert budget.usage()['control'] == 0


@pytest.mark.parametrize('frontier_present', (False, True))
def test_resume_chunk_has_exact_empty_cache_and_no_inferred_cumulative_prefix(tmp_path, frontier_present):
    with stored(tmp_path) as (_, store, bounds):
        execution, budget = execution_for(store, bounds)
        metrics = {'source': {'rows_input': 0, 'rows_output': 4}, 'map': {'rows_input': 4, 'rows_output': 3}}
        ref = put(store, document({'schema': 'demiflow.worker-frontier.v3', 'metrics': metrics}),
                  'application/json') if frontier_present else None
        image = image_for(execution, ref, chunk=True)
        try:
            restore(execution, image)
            assert set(execution._restored_chunk_metric_rows) == set(image.resume_work_ids)
            assert execution._unavailable_node_metric_bases == {('source', 'p0'), ('map', 'p0')}
            for work_id, work in image.cut.work_specs.items():
                occurrence = next(s.occurrences[0] for s in execution._physical.stages if s.stage_id == work.stage_id)
                assert execution._restored_chunk_metric_rows[work_id] == (
                    {(occurrence, 'p0'): metrics[occurrence]['rows_output']} if frontier_present else {})
            assert _observation_totals(execution.snapshot(), ('map',))['emitted'] is None
        finally:
            execution._control_residency.close()
        assert budget.usage()['control'] == 0


def test_control_refusal_precedes_any_frontier_read(tmp_path, monkeypatch):
    with stored(tmp_path) as (_, store, bounds):
        execution, budget = execution_for(store, bounds, capacity=128 << 10)
        ref = put(store, document({'schema': 'demiflow.worker-frontier.v3', 'metrics': {}, 'old': 'x'*100000}),
                  'application/json')
        monkeypatch.setattr(store, 'read', lambda *a, **k: pytest.fail('frontier read before control admission'))
        try:
            with pytest.raises(DataflowError) as error:
                restore(execution, image_for(execution, ref))
            assert error.value.code == 'BUDGET_EXCEEDED'
            assert execution._node_metrics == {}
            assert budget.usage()['control'] == execution._control_residency._retained.size
        finally:
            execution._control_residency.close()
        assert budget.usage()['control'] == 0


def test_chunk_final_projection_cannot_promote_active_window_to_complete_prefix():
    stage = Value(stage_id='stage', partitions=('p0',), occurrences=('node',))
    physical = Value(stages=(stage,))
    work = Value(work_id='a'*64, stage_id='stage', partition_id='p0', chunk=object())
    contribution = Value(work_id=work.work_id, cut_id='cut',
        participant_id=compute_participant_id('stage', 'p0', work_id=work.work_id))
    image = Value(schema='demiflow.dataflow_recovery_image.v6',
        cut=Value(final=True, cut_id='cut', work_specs={work.work_id: work}), contributions=(contribution,))
    graph = Value(nodes=(Value(occurrence_id='node', kernel=Value(configuration={'graph_observe': True})),))
    store = Value(read=lambda *a, **k: pytest.fail('retired chunk frontier reopened'))
    assert committed_graph_metrics(graph, physical, image, store, bounds=None,
                                    live_rows={('node', 'p0'): 17}) == {}
