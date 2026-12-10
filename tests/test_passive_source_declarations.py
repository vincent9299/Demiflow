"""Original checked source facts and the passive 05/06 ownership boundary."""
import ast
import hashlib
import json
from pathlib import Path

import pytest

from passive_source_fixtures import cases
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.seal.plan_facts import source_facts
from demiflow.execution.sources.declarations import describe_source_declaration

_BASE = json.loads((Path(__file__).parent / 'fixtures/passive_sources_ef5876.json').read_text())


def _record(call):
    try:
        raw = document(call())
        return {'canonical': raw.decode(), 'sha256': hashlib.sha256(raw).hexdigest()}
    except Exception as error:
        return {'error': type(error).__module__ + '.' + type(error).__qualname__, 'message': str(error)}


@pytest.mark.parametrize('name', _BASE['values'])
def test_original_source_fact_bytes_and_refusals(name):
    assert _record(lambda: source_facts(cases()[name]())) == _BASE['values'][name]


def test_original_fixture_was_captured_before_production_changes():
    source = Path(__file__).with_name('passive_source_fixtures.py').read_bytes()
    assert hashlib.sha256(source).hexdigest() == _BASE['fixture_sha256']
    assert _BASE['baseline_commit'] == 'ef5876a75bf648e3c7e23e6c89b49a1a6a7881ce'
    assert _BASE['baseline_tree'] == 'f5503dad330393732803655fb70fe31da168743b'


def test_connector_projection_preserves_order_none_and_copied_containers():
    source = cases()['scan-default']()
    facts = describe_source_declaration(source)
    assert list(facts) == ['kind', 'arguments', 'inputs']
    assert list(facts['arguments']) == ['uri', 'version', 'filter', 'limit', 'batch_size',
                                        'batch_readahead', 'fragment_readahead', 'columns', 'projection']
    assert facts['arguments']['version'] is None
    assert facts['arguments']['batch_size'] is None
    assert facts['arguments']['columns'] == []
    assert facts['arguments']['projection'] == {}
    facts['arguments']['columns'].append('unrelated')
    facts['arguments']['projection']['unrelated'] = 'unrelated'
    assert _record(lambda: describe_source_declaration(source)) == _BASE['values']['scan-default']


def test_source_description_never_reads_or_pins_business_data(monkeypatch):
    import builtins
    import io
    import socket
    import lance
    import demiflow.lance.storage as storage
    import demiflow.execution.sources.snapshots as snapshots
    import demiflow.execution.sources.source_readers as readers

    # Construction has its own validation/URI normalization. This boundary
    # consumes already-declared sources, with no reader or source I/O allowed.
    from demiflow.errors import InvalidLanceRequest
    ready = {}
    for name, make in cases().items():
        try:
            ready[name] = make()
        except InvalidLanceRequest:
            assert 'error' in _BASE['values'][name]

    def forbidden(*args, **kwargs):
        pytest.fail('passive source description reached reader construction or business I/O')

    for owner, name in ((builtins, 'open'), (io, 'open'), (Path, 'open'),
                        (socket.socket, 'connect'), (lance, 'dataset'),
                        (lance.LanceDataset, 'count_rows'), (storage, 'open_lance_dataset'),
                        (snapshots, 'snapshot_source'), (snapshots, 'open_source_reader'),
                        (readers.LanceReader, '__init__'), (readers._BaseReader, 'open')):
        monkeypatch.setattr(owner, name, forbidden)
    for name, source in ready.items():
        assert _record(lambda: source_facts(source)) == _BASE['values'][name]


def test_seal_uses_the_source_owner_without_domain_types_or_reader_registry():
    import demiflow.execution.seal.plan_facts as facts
    import demiflow.execution.sources.declarations as declarations

    seal = ast.parse(Path(facts.__file__).read_text())
    source = next(node for node in seal.body if isinstance(node, ast.FunctionDef)
                  and node.name == 'source_facts')
    imports = [node for node in ast.walk(source) if isinstance(node, ast.ImportFrom)]
    assert not any('LanceSource' in [item.name for item in node.names]
                   or 'LanceScanSpec' in [item.name for item in node.names]
                   or (node.module or '').startswith('demiflow.lance') for node in imports)
    assert [(node.module, item.name) for node in imports for item in node.names
            if item.name == 'describe_source_declaration'] == [
                ('demiflow.execution.sources.declarations', 'describe_source_declaration')]
    connector = ast.parse(Path(declarations.__file__).read_text())
    names = {node.id for node in ast.walk(connector) if isinstance(node, ast.Name)}
    assert not names & {'KeyedSource', 'UnionSource', 'source_registry'}
    # 05 also describes leaf materialized-source facts for compilation. Its
    # checked connector entry must still reject those handles, and none of
    # its entries may take over composite graph traversal or a new registry.
    checked = next(node for node in connector.body if isinstance(node, ast.FunctionDef)
                   and node.name == 'describe_source_declaration')
    checked_names = {node.id for node in ast.walk(checked) if isinstance(node, ast.Name)}
    assert 'MaterializedSource' not in checked_names
