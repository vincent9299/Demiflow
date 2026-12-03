"""A rejected group output retains its exact original pending input and identity."""
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.operator import OperatorKernel


def kernel(*, partition='p0', work='a' * 64):
    from test_runtime_v3_k import services, spec
    value = OperatorKernel.__new__(OperatorKernel)
    value._services = services()
    value._services.work = NS(work_id=work, partition_id=partition)
    value._spec = spec('StreamGroupBatchesOp', {'output': 'items'})
    value._partition_id, value._occurrence, value._emitted = partition, 'group', 0
    value._groups = {'key': [{'key': 'value', 'id': 1}]}
    value._group_base = {'key': {'key': 'value'}}
    value._group_bytes = {'key': 40}
    value._group_materials = {'key': [()]}
    value._group_buffer_bytes, value._group_retained_bytes, value._timer_deadline = 40, 80, 123
    return value


def test_group_output_failure_preserves_original_rows_materials_and_timer(monkeypatch):
    from demiflow.execution.kernels import dataflow
    owner = kernel()
    rows, materials = owner._groups['key'], owner._group_materials['key']
    original = dataflow._output_record
    def fail(*args, **kwargs):
        raise DataflowError('BUDGET_EXCEEDED', 'output cannot fit')
    monkeypatch.setattr(dataflow, '_output_record', fail)
    with pytest.raises(DataflowError, match='output cannot fit'):
        next(owner._emit_group('key', last=False))
    assert owner._groups['key'] is rows and owner._group_materials['key'] is materials
    assert owner._group_bytes == {'key': 40} and owner._group_buffer_bytes == 40
    assert owner._timer_deadline == 123 and owner._emitted == 0
    monkeypatch.setattr(dataflow, '_output_record', original)
    output, = owner._emit_group('key', last=False)
    assert len(output.inline['items']) == 1 and not owner._groups and not owner._group_materials
    assert owner._group_buffer_bytes == 0 and owner._timer_deadline is None


def test_group_identity_distinguishes_work_partition_and_key_and_ignores_epoch():
    def output(owner, key='key'):
        return next(owner._emit_group(key, last=False)).record_id
    one, repeat = kernel(), kernel()
    one._services.assignment_epoch, repeat._services.assignment_epoch = 1, 8
    original = output(one)
    assert output(repeat) == original
    assert output(kernel(partition='p1')) != original
    assert output(kernel(work='b' * 64)) != original
    other = kernel()
    for mapping in (other._groups, other._group_base, other._group_bytes, other._group_materials):
        mapping['other'] = mapping.pop('key')
    assert output(other, 'other') != original


def test_missing_work_or_exhausted_cursor_cannot_remove_a_group():
    owner = kernel()
    owner._services.work = None
    with pytest.raises(DataflowError, match='original logical work'):
        next(owner._emit_group('key', last=False))
    assert owner._group_buffer_bytes == 40 and 'key' in owner._groups
    owner._services.work = NS(work_id='a' * 64, partition_id='p0')
    owner._emitted = 2**63 - 1
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        next(owner._emit_group('key', last=False))
    assert owner._group_buffer_bytes == 40 and 'key' in owner._groups
