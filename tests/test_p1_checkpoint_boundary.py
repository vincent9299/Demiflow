"""Retired checkpoint facades cannot revive a sidecar execution authority.

Common typed inputs and fixed Lance reads retain their source contracts. The
original RunRef/confirmed-publication recovery is covered by checkpoint tests;
there is no private facade implementation bypass in these tests.
"""
from demiflow.execution import ExecutionConfig
import importlib

import lance
import pyarrow as pa
import pytest

import demiflow
from demiflow import data
from demiflow.data.api import DataAPI
from demiflow.data.dataset import MaterializedDataset
from demiflow.data.lance_declaration import make_lance_scan_source
from demiflow.data.sources import LanceSource
from demiflow.errors import InvalidLanceRequest


class _Port:
    def __init__(self, events):
        self.events = events
        self.inputs = []

    def prepare_input(self, request):
        from demiflow.execution.executors.base import DatasetExecutor
        self.events.append('input')
        self.inputs.append(request)
        return DatasetExecutor.prepare_input(self, request)


@pytest.mark.parametrize('package,name', [(demiflow, 'StreamCheckpoint'),
    (data, 'open_checkpoint'), (data, 'read_checkpoint')])
@pytest.mark.parametrize('existing', [False, True])
def test_retired_facades_are_absent_before_host_io(package, name, existing, tmp_path, monkeypatch):
    import demiflow.data.api as api
    target = tmp_path / 'checkpoint.json'
    if existing:
        target.write_bytes(b'original-history')
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    def forbidden(*args, **kwargs):
        pytest.fail('Resolving a retired public name must not select a host or open a source')
    monkeypatch.setattr(api, '_select_executor', forbidden)
    monkeypatch.setattr(lance, 'dataset', forbidden)
    assert name not in package.__all__ and name not in dir(package)
    with pytest.raises(AttributeError, match=name):
        getattr(package, name)
    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == before


@pytest.mark.parametrize('module', ['demiflow.execution.executors.stream_checkpoint',
    'demiflow.execution.sources.checkpoint_read'])
def test_retired_writable_sidecar_implementation_is_not_importable(module):
    with pytest.raises(ModuleNotFoundError, match=module):
        importlib.import_module(module)


@pytest.mark.parametrize('kind', ['open_checkpoint', 'read_checkpoint', 'stream_checkpoint'])
def test_forged_old_action_still_fails_the_common_admission_gate(kind):
    from demiflow.execution.compiler_support.capabilities import require_action
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    with pytest.raises(RecoveryContractError, match='Explicit checkpoint orchestration is retired'):
        require_action(kind, {'path': 'checkpoints/old.json'})


@pytest.mark.parametrize('columns', [None, ['id']])
def test_common_empty_arrow_input_preserves_declared_metadata(columns):
    schema = pa.schema([
        pa.field('id', pa.int64(), nullable=False, metadata={b'unit': b'identity'}),
        pa.field('name', pa.string()),
    ], metadata={b'dataset': b'original'})
    if columns:
        schema = pa.schema([schema.field(name) for name in columns], metadata=schema.metadata)
    table = pa.Table.from_pylist([], schema=schema)
    port = _Port([])
    result = DataAPI(port).from_arrow(table)
    try:
        assert type(result) is MaterializedDataset
        assert result._executor is port and result._plan.is_empty
        request, = port.inputs
        assert request.kind == 'arrow' and request.value is table
        assert result._source.handle._value[0].schema.equals(schema, check_metadata=True)
    finally:
        result._source.handle.release()


def test_common_fixed_lance_read_does_not_follow_later_publications(tmp_path):
    uri = str(tmp_path / 'original.lance')
    schema = pa.schema([pa.field('id', pa.int64(), nullable=False, metadata={b'unit': b'identity'})],
                       metadata={b'dataset': b'original'})
    lance.write_dataset(pa.Table.from_pylist([{'id': 1}], schema=schema), uri)
    with RunContext.start(tmp_path / 'run-95', execution=ExecutionConfig(workers=1, worker_mode='thread')):
        fixed = data.read_lance(uri, version=1, columns=['id'])
        lance.write_dataset(pa.Table.from_pylist([{'id': 2}], schema=schema), uri, mode='append')
        assert fixed.take_all(max_rows=2, max_bytes=65536) == [{'id': 1}]
        assert lance.dataset(uri).version == 2
        assert lance.dataset(uri, version=1).schema.equals(schema, check_metadata=True)


@pytest.mark.parametrize('projection', [False, True])
@pytest.mark.parametrize('native', [False, True])
def test_public_and_shared_lance_scan_have_identical_declaration_and_facts(tmp_path, projection, native):
    from demiflow.data.native_options import parse_native_options
    from demiflow.execution.seal.plan_facts import source_facts
    from demiflow.execution.seal.program_identity import source_identity
    from demiflow.lance.model import LanceScanSpec
    options = dict(uri=str(tmp_path / 'input.lance'), version=4, filter='id >= 0', limit=9,
                   batch_size=2, batch_readahead=3, fragment_readahead=4,
                   storage_options={}, projection={'next_id': 'id + 1'} if projection else None,
                   columns=None if projection else ['id'])
    backend = {'ray': {'worker_resources': {'cpu': 2}}} if native else None
    expected = LanceSource(LanceScanSpec(**options), parse_native_options(backend, family='source'))
    direct = make_lance_scan_source(**options, backend_options=backend)
    public = DataAPI(_Port([])).read_lance(**options, backend_options=backend)._source
    for source in (direct, public):
        assert source.query.to_dict() == expected.query.to_dict()
        assert source.native_options == expected.native_options
        if native:
            from demiflow.data.runtime_contract import RuntimeContractError
            # Managed facts deliberately reject native backend options; the
            # source extraction must preserve this existing rejection domain.
            for candidate in (source, expected):
                with pytest.raises(RuntimeContractError, match='Unknown native scan contract'):
                    source_facts(candidate)
        else:
            assert source_facts(source) == source_facts(expected)
        assert source_identity(source) == source_identity(expected)


def test_lance_scan_validation_precedes_native_options(tmp_path):
    uri = str(tmp_path / 'input.lance')
    for construct in (make_lance_scan_source, DataAPI(_Port([])).read_lance):
        with pytest.raises(InvalidLanceRequest, match='version'):
            construct(uri, version=0, backend_options=object())
        with pytest.raises(ValueError, match='ray mapping'):
            construct(uri, version=1, backend_options=object())

from demiflow.execution.pipeline.run_context import RunContext
