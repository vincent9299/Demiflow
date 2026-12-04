"""Grouping policy stays with operators; the original key codec is unchanged."""
from itertools import groupby
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.relational_keys import group_key as encode_key
from demiflow.operators.relational import group_key, group_key_row
from demiflow.operators.ordering import field_sort_key, repartition_sort_key


def test_missing_group_column_selects_null_without_mutating_the_business_row():
    row = {'value': 'kept'}
    assert group_key_row(row, ('k',)) == {'k': None}
    assert group_key(row, ('k',)) == group_key({'k': None}, ('k',)) == encode_key({'k': None}, ('k',))
    assert row == {'value': 'kept'}
    values = [True, 1, 1.0, 0.0, -0.0, b'1', '1', [1], (1,)]
    encoded = [group_key({'k': value}, ('k',)) for value in values]
    assert len(set(encoded)) == len(values)
    assert encoded == [encode_key({'k': value}, ('k',)) for value in values]


def test_grouped_repartition_uses_same_null_selection_while_plain_sort_requires_a_key():
    configuration = dict(keys=['k'], num_blocks=2, sort=True)
    assert repartition_sort_key({}, configuration) == repartition_sort_key({'k': None}, configuration)
    with pytest.raises(DataflowError, match='sort key field missing'):
        field_sort_key({}, ('k',), False)


def test_actual_group_run_sort_preserves_rows_and_combines_only_equal_selected_keys(tmp_path):
    from demiflow.execution.kernels.relational import _ordered_group_rows
    from test_module_12_followthrough import _output_store
    from test_runtime_v3_k import rec, rid, spec
    rows = [{'value': 'missing'}, {'k': 2, 'value': 'two'}, {'k': None, 'value': 'null'},
            {'k': True, 'value': 'bool'}, {'k': 1, 'value': 'int'}]
    with _output_store(tmp_path) as (run, store, _):
        services = SimpleNamespace(store=store, bounds=store._bounds, check_stop=run.check_stop)
        records = [rec(row, record_id=rid(str(i)), sequence=i) for i, row in enumerate(rows)]
        ordered = _ordered_group_rows(iter(records), ('k',), spec('reduce', {'on': ['k']}), services)
        try:
            result = list(ordered)
        finally:
            ordered.close()
        groups = [[row['value'] for _, row, _ in members] for _, members in groupby(result, key=lambda value: value[0])]
        assert sorted(sorted(group) for group in groups) == [['bool'], ['int'], ['missing', 'null'], ['two']]
        assert sorted((record.sequence, row) for _, row, record in result) == list(enumerate(rows))
        store.close()
