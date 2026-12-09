"""Verified document reading keeps its algorithm and state in the common map."""
import asyncio
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.collect.reading import PromptContext, ReadDocuments, read_documents
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.compiler_support.dataflow_native import describe_operator
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from demiflow.operator_llm.parser import parse_prompt_pack
from demiflow.operator_llm.tokens import CharacterBudget
from demiflow.planning.dataflow_registry import operator_registry
from test_agentmap_async import api_call, resource, PACK
from test_search_predicate_state import binding, _Counter, _HookCounter
from document_read_fixture import inputs, should_read, RecoveringPredicate


def context():
    return PromptContext(parse_prompt_pack(PACK).prompt_definitions['enrich'],
                         CharacterBudget(60000), inputs)


def actor(**options):
    return ReadDocuments('request', 'reading', context(), **options)


@pytest.mark.parametrize('mode', ['thread', 'process'])
@pytest.mark.parametrize('reuse_workers', [0, 2])
def test_real_map_matches_same_direct_algorithm_and_skipped_row(tmp_path, resource, mode, reuse_workers):
    request = api_call(resource)['arguments']['request']
    expected = asyncio.run(read_documents(request, context=context()))
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(worker_mode=mode)):
        rows = data.from_items([{'request': request, 'skip': False},
                              {'request': None, 'skip': True}]).map(
            actor(reuse_workers=reuse_workers, reuse_worker_max_tasks=1,
                  when=should_read), concurrency=1).take_all(
                      max_rows=2, max_bytes=1024**2)
    assert rows[0]['reading'] == expected
    assert rows[1] == {'request': None, 'skip': True}
    assert expected['materials'] and expected['readings']


def test_passive_common_map_keeps_read_effect_and_actual_pool_bound():
    operation = data.from_items([]).map(actor(reuse_workers=2), concurrency=1)._plan.operations[-1]
    facts = describe_operator(operation, bounds=resolve_runtime_policy({}, {}, provider='local')[1])['variant']
    assert type(operation).__name__ == 'MapOp'
    assert facts.name == 'verified_read' and facts.state == 'none'
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    spec = compile_kernel_spec(operation, program_ref=None, bounds=resolve_runtime_policy({}, {}, provider='local')[1])
    assert spec.effect == 'replayable_external' and spec.resource_role == 'io'
    assert spec.configuration['execution_contract']['snapshot_mode'] == 'none'
    assert spec.configuration['execution_contract']['pending_image']['snapshot_pending'] is False
    operation = data.from_items([]).map(actor(reuse_workers=3), concurrency=1)._plan.operations[-1]
    with pytest.raises(DataflowError, match='map document concurrency'):
        describe_operator(operation, bounds=resolve_runtime_policy({}, {}, provider='local')[1])['variant']
    operation = data.from_items([]).map(actor(reuse_workers=3), concurrency=2)._plan.operations[-1]
    assert describe_operator(operation, bounds=resolve_runtime_policy({}, {}, provider='local')[1])['variant'].state == 'none'
    stateful = data.from_items([]).map(actor(when=_Counter()), concurrency=1)._plan.operations[-1]
    assert describe_operator(stateful, bounds=resolve_runtime_policy({}, {}, provider='local')[1])['variant'].state == 'adapter'
    assert not hasattr(data.Dataset, 'read_documents')
    assert not {'ReadDocumentsOp', 'read_documents'} & set(operator_registry())


@pytest.mark.parametrize('option,value,match', [
    ('context', None, 'PromptContext'), ('document_concurrency', 0, 'positive'),
    ('timeout_s', float('inf'), 'finite'), ('max_bytes', True, 'positive'),
    ('reuse_workers', -1, 'nonnegative'), ('reuse_worker_max_tasks', 8193, '8192'),
])
def test_reader_declaration_rejects_invalid_original_limits(option, value, match):
    values = dict(request='request', output='reading', context=context())
    values[option] = value
    with pytest.raises((TypeError, ValueError), match=match):
        ReadDocuments(**values)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', [_Counter, _HookCounter])
async def test_original_when_state_is_saved_and_restored_by_same_kernel_owner(kind):
    value = actor(when=kind())
    restrictions = []
    value.bind_state(binding(restrictions), 4096)
    assert not value.when({})
    image = await value.snapshot_state()
    assert value.when({})
    await value.restore_state(image)
    assert value.when.count == 1 and value.when({})
    assert not restrictions
    with pytest.raises(DataflowError, match='owner or adapter'):
        await value.restore_state(dict(image, schema='foreign'))


def test_mutable_input_builder_is_not_claimed_recoverable():
    calls = [0]
    def mutable(row, reading):
        calls[0] += 1
        return {'payload': reading}
    value = ReadDocuments('request', 'reading', replace(context(), build_inputs=mutable))
    operation = data.from_items([]).map(value)._plan.operations[-1]
    assert describe_operator(operation, bounds=resolve_runtime_policy({}, {}, provider='local')[1])['variant'].state == 'nonrecoverable'
    restrictions = []
    value.bind_state(binding(restrictions), 4096)
    assert restrictions and calls == [0]


def test_nonfinal_ack_restores_original_when_progress_without_restarting_rows(tmp_path, monkeypatch):
    import json
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.action_driver import dataflow
    saved = []
    original = dataflow.DataflowExecution._pump_once
    def stop_after_ack(execution, **kwargs):
        result = original(execution, **kwargs)
        with execution._action.context.journal._connection() as db:
            head = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE "
                "(json_extract(head,'$.state_refs.kernel') IS NOT NULL OR json_extract(head,'$.kernel') IS NOT NULL) "
                "AND json_extract(head,'$.inputs[0].completed[0][1]')>0 "
                "AND json_extract(head,'$.completion') IS NULL LIMIT 1").fetchone()
        if head and not saved:
            count = json.loads(head[0])['inputs'][0]['completed'][0][1]
            assert 0 < count < 8
            saved.append(count)
            raise RuntimeError('confirmed-read-when-crash')
        return result
    def forbidden(*args, **kwargs):
        pytest.fail('Document reader recovery requested a global cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', stop_after_ack)
    from test_operator_checkpoint_state import hold_source_after
    release_source = hold_source_after(monkeypatch, 2, max_grant_rows=2)
    def dataset():
        return data.from_items([{'id': n, 'request': api_call()['arguments']['request']}
                                for n in range(8)]).map(
            actor(when=RecoveringPredicate(tmp_path / 'restores')), concurrency=1, queue_depth=1)
    with pytest.raises(RuntimeError, match='confirmed-read-when-crash'):
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=1, partitions=1),
                limits={'checkpoint_unconfirmed_rows': 1, 'checkpoint_unconfirmed_bytes': 65536,
                        'max_row_bytes': 65536, 'max_batch_bytes': 131072}) as run:
            dataset().materialize()
    assert len(saved) == 1
    release_source()
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    with RunContext.resume(run.ref):
        rows = dataset().materialize().take_all(max_rows=8, max_bytes=1024**2)
    assert [row['id'] for row in rows if 'reading' in row] == [1, 3, 5, 7]
    assert [json.loads(line) for line in (tmp_path / 'restores').read_text().splitlines()] == [
        {'count': saved[0]}]
