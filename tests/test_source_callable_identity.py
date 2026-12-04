"""Task identity uses the original program description, including captured data."""
from functools import partial
from types import MappingProxyType

import pytest

from demiflow.data.datasource import Datasource, ReadTask
from demiflow.data.records import FileRecords
from demiflow.data.sources import DatasourceSource
from demiflow.execution.contracts.recovery_contract import (
    MAX_DOCUMENT_BYTES, RecoveryContractError, identity,
)
from demiflow.execution.seal.program_identity import describe, source_identity


def rows(values, *, offset=0):
    yield [{'x': value + offset} for value in values]


def different_rows(values, *, offset=0):
    yield [{'x': value - offset} for value in values]


def task_identity(call):
    return identity(describe(ReadTask(call)))


def test_partial_task_binds_function_positional_and_keyword_arguments():
    original = task_identity(partial(rows, (1, 2), offset=3))
    assert task_identity(partial(rows, (1, 2), offset=3)) == original
    assert task_identity(partial(different_rows, (1, 2), offset=3)) != original
    assert task_identity(partial(rows, (1, 9), offset=3)) != original
    assert task_identity(partial(rows, (1, 2), offset=4)) != original


def test_file_records_task_closure_is_passive_and_binds_complete_configuration(tmp_path):
    # The declaration must work before the file exists and must never open it.
    path = str(tmp_path / 'not-created.jsonl')
    source = FileRecords([path], format='jsonl', missing='error')
    declared = task_identity(source.get_read_tasks(1)[0].read_fn)
    assert task_identity(FileRecords([path], format='jsonl', missing='error')
                         .get_read_tasks(1)[0].read_fn) == declared
    assert task_identity(FileRecords([path], format='text', missing='error')
                         .get_read_tasks(1)[0].read_fn) != declared
    assert task_identity(FileRecords([path + '.other'], format='jsonl', missing='error')
                         .get_read_tasks(1)[0].read_fn) != declared
    assert not tmp_path.joinpath('not-created.jsonl').exists()


class SlottedSource(Datasource):
    __slots__ = ('configuration',)

    def __init__(self, configuration):
        self.configuration = configuration

    def get_read_tasks(self, parallelism, per_task_row_limit=None, data_context=None):
        raise AssertionError('identity cannot plan or read rows')


def test_datasource_capture_and_source_plan_use_one_identity_including_slots():
    source = SlottedSource({'version': 1})
    original = describe(source)
    assert source_identity(DatasourceSource(source)) == original
    assert describe(SlottedSource({'version': 2})) != original
    source.live_handle = object()
    with pytest.raises(RecoveryContractError, match='No native semantic identity'):
        describe(source)


@pytest.mark.parametrize('wrap', [dict, MappingProxyType])
def test_mapping_count_rejects_before_describing_any_value(wrap):
    # object() would fail as opaque if the count check happened after traversal.
    declaration = wrap({str(index): object() for index in range(16385)})
    with pytest.raises(RecoveryContractError, match='item budget'):
        describe(declaration)


@pytest.mark.parametrize('container', ['mapping', 'sequence'])
def test_description_stops_at_byte_bound_before_later_opaque_items(container):
    text = 'a' * (MAX_DOCUMENT_BYTES // 2)
    value = {'a': text, 'b': text, 'c': object()} if container == 'mapping' else [text, text, object()]
    with pytest.raises(RecoveryContractError, match='byte budget'):
        describe(value)


def test_small_existing_json_identity_keeps_its_original_representation():
    value = {'route': ['a', {'value': 1}], 'enabled': True}
    assert describe(value) == value
    with pytest.raises(RecoveryContractError, match='ambiguous key'):
        describe({1: 'integer-key', '1': 'text-key'})
