"""Document publication uses cold declarations and original material authority."""
from pathlib import Path
from types import MappingProxyType

import pytest

from demiflow.collect.document_library import DocumentLibrary
from demiflow.collect.document_library_target import (
    DocumentLibraryTarget, external_content_declarations,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.objects import LocalObjectStore


def test_sealed_document_content_projection_is_cold_and_immutable(tmp_path, monkeypatch):
    target = DocumentLibraryTarget(DocumentLibrary(tmp_path / 'index.sqlite', tmp_path / 'objects'),
                                   'request', batch_rows=3)
    identity = target.recovery_identity()

    def forbidden(*args, **kwargs):
        raise AssertionError('cold projection attempted path resolution or construction')

    monkeypatch.setattr(DocumentLibrary, '__post_init__', forbidden)
    monkeypatch.setattr(LocalObjectStore, '__init__', forbidden)
    monkeypatch.setattr(Path, 'resolve', forbidden)
    plain, = external_content_declarations(identity)
    frozen_identity = MappingProxyType({**identity, 'library': MappingProxyType({
        **identity['library'], 'parser_versions': tuple(identity['library']['parser_versions'])})})
    frozen, = external_content_declarations(frozen_identity)
    assert plain == frozen
    assert plain['store_identity'] == dict(directory=str(tmp_path / 'objects'), read_domain='host',
                                           domain_id=None, store_id='raw', layout='sha256_prefix2')
    assert plain['retention'] == 'provider_persistent'
    with pytest.raises(TypeError):
        plain['store_identity']['directory'] = '/elsewhere'
    assert not (tmp_path / 'objects').exists()


@pytest.mark.parametrize('alter', [
    lambda x: x.update(schema='unknown'),
    lambda x: x.update(batch_rows=True),
    lambda x: x.update(request=''),
    lambda x: x['library'].update(read_domain='shared'),
    lambda x: x['library'].update(object_directory='/original/../other'),
    lambda x: x['library'].update(object_directory='relative'),
    lambda x: x['library'].update(parser_versions=['b', 'a']),
    lambda x: x['library'].update(lock_timeout_s=float('nan')),
])
def test_cold_projection_rejects_unsealed_shapes(tmp_path, alter):
    target = DocumentLibraryTarget(DocumentLibrary(tmp_path / 'index.sqlite', tmp_path / 'objects'),
                                   'request')
    identity = target.recovery_identity()
    alter(identity)
    with pytest.raises(DataflowError, match='CORRUPT_ARTIFACT'):
        external_content_declarations(identity)


def test_publication_requires_binding_before_reading_rows_or_writing_content(tmp_path):
    from test_document_publication_commit import setup
    from test_document_write_target import target
    from test_runtime_v3_artifact_accounting import store_fixture

    class UnreadRows:
        def __iter__(self):
            raise AssertionError('unbound publication consumed its business input')

    declared = target(tmp_path)
    with store_fixture(tmp_path) as (_, store, port):
        sink = setup(store, port, declared)
        with pytest.raises(DataflowError, match='original content binding'):
            sink.prepare(UnreadRows(), object())
        assert sink._context is None
        assert not Path(declared.library.index_path).exists()
        assert not Path(declared.library.object_directory).exists()
        sink.close()


def test_publication_binding_failure_leaves_history_construction_cold(tmp_path):
    from test_document_publication_commit import setup
    from test_document_write_target import target
    from test_runtime_v3_artifact_accounting import store_fixture

    declared = target(tmp_path)
    actual = []

    def failed(content_store):
        actual.append(content_store.recovery_identity())
        raise DataflowError('FENCED', 'original binding refused')

    with store_fixture(tmp_path) as (_, store, port):
        sink = setup(store, port, declared)
        assert sink._external_content is None
        with pytest.raises(DataflowError, match='original binding refused'):
            sink.bind_external_content(failed)
        assert actual == [external_content_declarations(declared.recovery_identity())[0]['store_identity']]
        assert sink._context is None and sink._external_content is None
        assert not Path(declared.library.index_path).exists()
        assert not Path(declared.library.object_directory).exists()
        sink.close()


@pytest.mark.parametrize('invalid_tail', [False, True])
def test_receipt_call_exports_only_selected_material_after_authenticating_tail(tmp_path, monkeypatch, invalid_tail):
    from dataclasses import asdict
    from demiflow.collect.document_receipts import ReadDocumentReceipt
    from demiflow.execution.contracts.write_material import ROW_SCHEMA
    from demiflow.execution.operator_bindings import material_result
    from demiflow.execution.storage.record_leaf import ReservedRecordLeaf
    from demiflow.execution.worker.row_scope import RowScope, current_row_scope, set_row_scope
    from test_module_14_material_closure import put
    from test_reserved_record_leaf import bounds_for
    from test_runtime_v3_artifact_accounting import store_fixture

    with store_fixture(tmp_path) as (run, store, port):
        bounds = bounds_for(store)
        selected = put(store, b'original selected dependency')
        unselected = put(store, b'original unselected dependency')
        first = dict(status='invalid_document', reason='first', attempts=[])
        last = dict(status='invalid_document', reason='last', attempts=[])
        if invalid_tail:
            last['unknown_field'] = True
        with ReservedRecordLeaf(store, bounds, rows=2, payload_bytes=8192, origin='receipts') as leaf:
            leaf.append(first, material_refs=(selected,))
            leaf.append(last, material_refs=(unselected,))
            ref = leaf.seal()
        row = {'publication': dict(schema=ROW_SCHEMA, material_ref=asdict(ref), rows=2,
            origin='receipts', run_id=run.ref.run_id, action_id=port._action.action_id,
            sink_id='documents', index=0)}
        reader = ReadDocumentReceipt(column='publication', output='result', max_receipt_bytes=1024)
        reader.bind_materials(store=store, bounds=bounds, run_id=run.ref.run_id, check_stop=run.check_stop)
        emitted = []
        original = material_result.add_material
        def observe(material):
            emitted.append(material)
            original(material)
        monkeypatch.setattr(material_result, 'add_material', observe)
        previous = current_row_scope()
        set_row_scope(RowScope('actual-receipt-call', material_refs=(ref,)))
        try:
            invoke = lambda instance, value: instance(value)
            if invalid_tail:
                with pytest.raises(DataflowError, match='receipt fields'):
                    material_result.invoke_material_result(invoke, reader, row)
                assert not emitted
            else:
                result = material_result.invoke_material_result(invoke, reader, row)
                assert result.value['result'] == first
                assert result.material_refs == (selected,) and emitted == [selected]
        finally:
            set_row_scope(previous)
        store.close()
