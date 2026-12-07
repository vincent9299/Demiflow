"""Cold declaration reads tolerate unrelated native modules still importing."""
from types import ModuleType, SimpleNamespace
import sys


def test_partial_native_modules_cannot_break_an_ordinary_callable(monkeypatch):
    from demiflow.execution.operator_bindings.declaration_facts import (
        _ordinary_fetch_declaration, local_read_roots, native_variant)
    for name in ('demiflow.collect.fetch_declaration', 'demiflow.collect.document_receipts',
                 'demiflow.collect.reading', 'demiflow.execution.operator_bindings.dataflow_search'):
        monkeypatch.setitem(sys.modules, name, ModuleType(name))
    operation = SimpleNamespace(callable=SimpleNamespace(target=lambda row: row))
    assert _ordinary_fetch_declaration(operation) is None
    assert _ordinary_fetch_declaration(SimpleNamespace()) is None
    assert local_read_roots(operation) == ()
    assert native_variant(operation, None) is None
