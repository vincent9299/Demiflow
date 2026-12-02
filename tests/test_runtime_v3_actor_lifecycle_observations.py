"""Actual actor hooks cross worker teardown; declarations never imply completion."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from pathlib import Path
import pytest
from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext


@pytest.mark.parametrize('phase', ['success', 'start', 'call_and_close', 'close', 'cancel', 'empty', 'stale_boot'])
def test_real_process_hooks_survive_cleanup_and_preserve_failures(tmp_path, monkeypatch, phase):
    import os
    from _worker_event_fixtures import emit, events
    marker = str(tmp_path/'hooks')
    trace = str(tmp_path/'hook-events')
    injected = []
    if phase == 'stale_boot':
        from dataclasses import replace
        from demiflow.execution.contracts.dataflow_codec import _thaw_json
        from demiflow.execution.hosts.endpoints import _EndpointBase
        accept = _EndpointBase._check_event_identity
        def stale(endpoint, event):
            # work_finished precedes close; the original release receipt is
            # emitted only after the real kernel and actor have left work.
            if (event.kind == 'work_released' and not injected and Path(marker).exists()
                    and 'closed' in Path(marker).read_text().splitlines()):
                injected.append((event.allocation_id, event.boot_id, event.work_id))
                event = replace(event, boot_id='stale-boot', payload=_thaw_json(event.payload))
            return accept(endpoint, event)
        monkeypatch.setattr(_EndpointBase, '_check_event_identity', stale)
    class Actor:
        def __init__(self):
            with open(marker, 'a') as f: f.write('created\n')
            emit(trace, 'created')
        async def astart(self):
            with open(marker, 'a') as f: f.write('started\n')
            if phase == 'start':
                emit(trace, 'start_failed')
                raise ValueError('actual start failure')
            emit(trace, 'started')
        async def __call__(self, row):
            emit(trace, 'called')
            if phase == 'call_and_close': raise ValueError('actual call failure')
            if phase == 'cancel':
                import asyncio
                raise asyncio.CancelledError('actual callback cancellation')
            return row
        async def aclose(self):
            with open(marker, 'a') as f: f.write('closed\n')
            if phase in {'close', 'call_and_close'}:
                emit(trace, 'close_failed')
                raise LookupError('actual close failure')
            emit(trace, 'closed')
    def execute():
        with RunContext.start(tmp_path/'run'), _local_execution(workers=4, worker_mode='process'):
            return data.from_items([] if phase == 'empty' else [{'x':1}]).map(Actor, concurrency=1).take_all(max_rows=1_000_000, max_bytes=1024**3)
    if phase in {'success', 'empty'}:
        assert execute() == ([] if phase == 'empty' else [{'x':1}])
    elif phase == 'call_and_close':
        with pytest.raises(ValueError, match='actual call failure'):
            execute()
    elif phase == 'stale_boot':
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        with pytest.raises(DataflowError, match='FENCED'):
            execute()
        assert len(injected) == 1
    elif phase == 'start':
        with pytest.raises(ValueError, match='actual start failure'):
            execute()
    elif phase == 'cancel':
        import asyncio
        with pytest.raises(asyncio.CancelledError, match='actual callback cancellation'):
            execute()
    else:
        # The common work boundary propagates the sole real close failure;
        # there is no retired per-actor report/cleanup aggregation owner.
        with pytest.raises(LookupError, match='actual close failure'):
            execute()
    observed = events(trace)
    if phase == 'empty':
        assert not observed and not Path(marker).exists()
        return
    assert Path(marker).read_text().splitlines() == ['created','started','closed']
    assert observed and len({item['pid'] for item in observed}) == 1
    assert all(item['pid'] != os.getpid() for item in observed)
    from collections import Counter
    facts = Counter(item['event'] for item in observed)
    assert facts['created'] == 1
    assert facts['started'] == (0 if phase == 'start' else 1)
    assert facts['start_failed'] == (1 if phase == 'start' else 0)
    assert facts['called'] == (0 if phase == 'start' else 1)
    assert facts['closed'] == (0 if phase in {'close','call_and_close'} else 1)
    assert facts['close_failed'] == (1 if phase in {'close','call_and_close'} else 0)


def test_declared_payload_limits_are_not_silently_shrunk():
    from demiflow.execution.compiler_support.payload_limits import stream_limits
    from demiflow.execution.seal.plan_facts import operation_facts
    from demiflow.forge.pipeline_policy import limits_with
    async def batch(rows): return rows
    flow = data.from_items([{'x':1}]).flat_map(lambda row:[row,row]).map_batches(
        batch, batch_size=2, concurrency=1, queue_depth=1, batch_format='rows')
    facts = [operation_facts(op) for op in flow._plan.operations]
    limits = limits_with()
    with pytest.raises(ValueError, match='fixed residency'):
        stream_limits(facts, limits, adjustable_fields=())
    admitted = stream_limits(facts, limits)
    assert admitted['memory_bytes'] == limits['memory_bytes']
    assert admitted['max_row_bytes'] < limits['max_row_bytes']
    assert admitted['max_batch_bytes'] < limits['max_batch_bytes']


def test_invalid_run_limits_reach_original_admission_validation(root):
    from demiflow.forge.schema import ForgeError
    from demiflow.forge.runs import manager as runs

    with pytest.raises(ForgeError, match='Invalid run argument: limits'):
        runs.prepare(root, 'flows/questions.py:select', params='flows/select_a.json', limits=[{}])


from test_forge_runs import base, root


@pytest.mark.parametrize('overrides,fixed,adjusted,supported', [
    ({'max_row_bytes':12*1024**2}, 'max_row_bytes', 'max_batch_bytes', True),
    ({'max_row_bytes':16*1024**2}, 'max_row_bytes', 'max_batch_bytes', False),
    ({'max_batch_bytes':16*1024**2}, 'max_batch_bytes', 'max_row_bytes', True),
    ({'max_batch_bytes':16*1024**2,'memory_bytes':128*1024**2}, 'max_batch_bytes', 'max_row_bytes', False),
])
def test_partial_default_payload_budget_is_sealed_and_executed(root, overrides, fixed, adjusted, supported):
    from demiflow.forge.schema import ForgeError
    from demiflow.forge.runs import manager as runs

    from demiflow.forge.pipeline_policy import limits_with
    from test_forge_runs import custom, execute, rows
    operators = '''from typing import TypedDict
class Input(TypedDict):
    case_id: str | None
class Output(TypedDict):
    case_id: str
def transform(row: Input) -> list[Output]:
    return [{'case_id': str(row['case_id'])+'-a'}, {'case_id': str(row['case_id'])+'-b'}]
async def batch(rows: list[Output]) -> list[Output]:
    return rows
'''
    flow = '''from demiflow.lance import LanceWriteSpec
from operators.custom import transform,batch
def run(*,source,target):
    result=data.read_lance(source['uri'], version=source['version'], columns=['case_id']).flat_map(transform).map_batches(batch,batch_size=2,batch_format='rows',concurrency=1,queue_depth=1).materialize()
    return result.write(LanceWriteSpec(target['uri'],mode='create'),mode='create').run()
'''
    # Retain the original four folded-stream boundary obligations independently.
    # Unified execution admits the actual sealed physical graph instead of
    # treating that historical topology estimate as a second admission owner.
    from demiflow.execution.compiler_support.payload_limits import stream_limits
    from demiflow.execution.seal.plan_facts import operation_facts
    async def component_batch(values): return values
    component = data.from_items([{'case_id': 'probe'}]).flat_map(lambda row: [row, row]).map_batches(
        component_batch, batch_size=2, batch_format='rows', concurrency=1, queue_depth=1)
    facts = [operation_facts(op) for op in component._plan.operations]
    declared = limits_with(overrides)
    adjustable = {'max_row_bytes', 'max_batch_bytes'} - overrides.keys()
    if supported:
        legacy = stream_limits(facts, declared, adjustable_fields=adjustable)
        assert legacy[fixed] == overrides[fixed] and legacy[adjusted] < declared[adjusted]
    else:
        with pytest.raises(ValueError, match='fixed residency'):
            stream_limits(facts, declared, adjustable_fields=adjustable)
        assert not list((root/'data').glob('runs/*/*.lance'))
        assert not (root/'data/target.lance').exists()
    prepared = custom(root, flow, operators=operators, limits=overrides)
    _, sealed = runs._load(root, prepared['run_id'])
    caps = sealed['manifest']['limits']
    assert caps[fixed] == overrides[fixed]
    assert caps[adjusted] == declared[adjusted]
    assert caps['max_row_bytes'] <= caps['max_batch_bytes']
    assert caps['memory_bytes'] == limits_with(overrides)['memory_bytes']
    result = execute(root, prepared)
    assert result['status'] == 'succeeded', result
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    for action_id in ('action-1', 'action-2'):
        physical = load_execution_plan(runs.directory(root, prepared['run_id']), action_id)['physical']
        assert physical.bounds.max_row_bytes == caps['max_row_bytes']
        assert physical.bounds.max_batch_bytes == caps['max_batch_bytes']
        assert physical.bounds.max_resident_bytes == caps['memory_bytes']
        assert physical.residency.simultaneous_groups
    import lance
    source = lance.dataset(str(root/'data/candidates.lance'), version=3).to_table(columns=['case_id']).to_pylist()
    expected = sorted(str(row['case_id'])+suffix for row in source for suffix in ('-a','-b'))
    assert sorted(row['case_id'] for row in rows(root,result)) == expected
