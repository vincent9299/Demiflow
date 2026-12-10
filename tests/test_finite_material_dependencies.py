"""Finite algorithms preserve the real input materials needed by their output."""
import hashlib

import pytest

from demiflow import data
from demiflow.data.aggregate import AggregateFnV2, Count
from demiflow.data.plan import CallableSpec
from demiflow.execution.contracts.dataflow import ArtifactRef, LoadedProgram, clone_record
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels import relational
from demiflow.execution.kernels.aggregate import finish_aggregate
from test_runtime_v3_k import rec, services, spec


def material(index):
    digest = hashlib.sha256(str(index).encode()).hexdigest()
    return ArtifactRef(digest, 1, 'original', digest, 'application/octet-stream')


def row(value, index):
    return clone_record(rec(value, sequence=index), material_refs=(material(index),))


@pytest.mark.parametrize('how', ['inner', 'left', 'semi', 'anti'])
@pytest.mark.parametrize('stored', [False, True])
def test_join_materials_follow_emitted_pair_not_discarded_build_rows(how, stored):
    from demiflow.execution.contracts.dataflow import REF_CARRIER
    left = [row({'k': 1, 'left': 'a'}, 1), row({'k': 2, 'left': 'b'}, 2)]
    right = [row({'k': 1, 'right': 'c'}, 3), row({'k': 9, 'right': 'd'}, 4)]
    configuration = dict(on=['k'], how=how)
    if stored:
        configuration['output_carrier'] = REF_CARRIER
    output = list(relational.join_partitions(iter(left), iter(right),
        spec=spec('join', configuration), services=services()))
    expected = ({1, 3},) if how == 'inner' else ({1, 3}, {2}) if how == 'left' else ({1},) if how == 'semi' else ({2},)
    assert {frozenset(record.material_refs) for record in output} == {
        frozenset(material(i) for i in members) for members in expected}


def test_finite_group_batches_reset_materials_at_exact_batch_and_key_boundaries():
    ordered = ((key, {'k': key, 'value': str(i)}, row({'k': key}, i))
               for i, key in enumerate(['a', 'a', 'a', 'b']))
    output = list(relational.batch_ordered_groups(ordered,
        spec=spec('groups', {'on': ['k'], 'max_rows': 2}), services=services()))
    assert [record.material_refs for record in output] == [
        (material(0), material(1)), (material(2),), (material(3),)]
    assert [record.inline['group_last'] for record in output] == [False, True, True]


def test_reducer_lookahead_does_not_attach_next_groups_materials():
    declaration = CallableSpec.create(lambda state, value: value, fn_args=(None,))
    svc = services(programs={'fold': LoadedProgram('callable', declaration, '0' * 64)})
    ordered = ((key, {'k': key, 'value': str(i)}, row({'k': key}, i))
               for i, key in enumerate(['a', 'a', 'b']))
    output = list(relational.reduce_ordered_groups(ordered,
        spec=spec('reduce', {'on': ['k'], 'reducer_program': 'fold'}), services=svc))
    assert [record.material_refs for record in output] == [(material(0), material(1)), (material(2),)]


class OriginalValue(AggregateFnV2):
    def __init__(self):
        super().__init__('original', lambda: None, on='value', ignore_nulls=True)

    def aggregate_block(self, block):
        return block[-1]['value']

    def combine(self, old, new):
        return new


def aggregate_output(aggregate, count):
    policy = spec('AggregateOp', {'aggregate_names': [aggregate.name]})
    svc = services(programs={'occ-AggregateOp': LoadedProgram('aggregate', (aggregate,), '0' * 64)})

    class Port:
        eoi = True
        def bounded_order_records(self, *args, **kwargs):
            return (row({'value': str(i)}, i) for i in range(count)), None

    return finish_aggregate(Port(), spec=policy, services=svc)


def test_custom_aggregate_keeps_bounded_original_dependencies_and_count_proves_none():
    output = aggregate_output(OriginalValue(), 3)
    assert output.inline == {'original': '2'}
    assert output.material_refs == tuple(material(i) for i in range(3))
    with pytest.raises(DataflowError, match='material reference budget'):
        aggregate_output(OriginalValue(), 65)
    count = aggregate_output(Count(), 65)
    assert count.inline == {'count()': 65} and count.material_refs == ()


@pytest.mark.parametrize('operation', ['join', 'region', 'reduce', 'aggregate'])
def test_public_finite_output_protects_actual_materials_in_confirmed_closure(tmp_path, monkeypatch, operation):
    from demiflow.execution.kernels import dataflow as kernel
    from demiflow.execution.pipeline.local_kernel import local_execution
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.storage.gc import _Trace
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    original = kernel._output_record
    materials = []

    def attach(record_id, position, value, sequence, service, **kwargs):
        if value.get('attach'):
            body = ('original:' + value['value']).encode()
            ref = service.store.put([body], max_bytes=len(body), media_type='application/octet-stream')
            materials.append(ref)
            kwargs['material_refs'] = (ref,)
        return original(record_id, position, value, sequence, service, **kwargs)

    monkeypatch.setattr(kernel, '_output_record', attach)
    with RunContext.start(tmp_path / 'run') as run, local_execution(workers=4, partitions=1, worker_mode='thread'):
        source = data.from_items([{'k': 1, 'value': 'one'}, {'k': 1, 'value': 'two'}]).map(
            lambda value: {**value, 'attach': True})
        if operation in ('join', 'region'):
            result = source.join(data.from_items([{'k': 1, 'right': 2}]), on='k')
            if operation == 'region':
                result = result.join(data.from_items([{'k': 1, 'third': 3}]), on='k')
        elif operation == 'reduce':
            result = source.reduce_by_key('k', lambda state, value: value)
        else:
            result = source.aggregate(OriginalValue())
        output = result.take_all(max_rows=3, max_bytes=65536)
        assert len(output) == (2 if operation in ('join', 'region') else 1)
        assert len(materials) == 2
        _, bounds = resolve_runtime_policy({}, run.limits, provider='local')
        closure = _Trace(run.journal, bounds).walk()
        assert all((ref.store_id, ref.digest) in closure for ref in materials)
