"""Target coverage is an identity/contract check, not a mutable expected count."""
import ast
from pathlib import Path

from runtime_v3_api_catalog import api_catalog, api_symbols, TARGET_DATASET, TARGET_SOURCES

ROOT = Path(__file__).resolve().parents[1]


def _functions(path):
    for node in ast.parse((ROOT / path).read_text()).body:
        if isinstance(node, ast.ClassDef):
            for member in node.body:
                if isinstance(member, ast.FunctionDef):
                    yield node.name + '.' + member.name, member
        elif isinstance(node, ast.FunctionDef):
            yield node.name, node


def test_every_public_dataset_and_source_function_has_an_explicit_target_disposition():
    for path in ('demiflow/data/dataset.py', 'demiflow/data/read_api.py'):
        observed = {name for name, _ in _functions(path)
                    if not name.rsplit('.', 1)[-1].startswith('_')}
        if path.endswith('dataset.py'):
            observed = {name for name in observed if name.startswith(('Dataset.', 'MaterializedDataset.'))}
        assert observed <= api_symbols(), sorted(observed - api_symbols())
    assert {'Dataset.fit', 'Dataset.run', 'Dataset.write', 'Dataset.map_agent',
            'Dataset.map_fetch', 'Dataset.map_lookup', 'Dataset.map_search_web',
            'Dataset.map_search_vectors'} <= TARGET_DATASET


def test_active_census_signatures_match_real_declarations_without_invoking_them():
    for entry in api_catalog():
        if entry['disposition'] == 'retired_preserved_rejection':
            assert entry['replacement']
            continue
        declarations = dict(_functions(entry['file']))
        assert entry['symbol'] in declarations, entry['symbol']
        declaration = declarations[entry['symbol']]
        actual = '(' + ast.unparse(declaration.args) + ')'
        if declaration.returns:
            actual += ' -> ' + ast.unparse(declaration.returns)
        assert entry['signature'] == actual, entry['symbol']


def test_case_builders_do_not_import_retired_queue_execution(tmp_path):
    from runtime_v3_api_scenarios import _cases
    cases = _cases(tmp_path)
    assert all(set(case.apis) <= api_symbols() for case in cases)
    assert len({case.name for case in cases}) == len(cases)
    covered_retired = {symbol for case in cases if case.group == 'retired' for symbol in case.apis}
    expected_retired = {entry['symbol'] for entry in api_catalog()
                        if entry['disposition'] == 'retired_preserved_rejection'}
    assert covered_retired == expected_retired


def test_lance_maintenance_is_not_a_dataset_or_lance_facade_entry():
    import pytest
    from demiflow import data
    import demiflow.lance as facade
    for module in (data, facade):
        for name in ('add_lance_columns', 'ensure_lance_vector_index'):
            assert name not in module.__all__
            with pytest.raises(AttributeError):
                getattr(module, name)
    # Storage maintenance keeps the original implementations and protections.
    from demiflow.lance.mutate import add_lance_columns
    from demiflow.lance.index import ensure_lance_vector_index
    assert add_lance_columns.__module__ == 'demiflow.lance.mutate'
    assert ensure_lance_vector_index.__module__ == 'demiflow.lance.index'
