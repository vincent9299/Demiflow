"""Explicit source completion retains original cursor materials through SQL."""
from dataclasses import asdict, replace
import json

import pytest

from demiflow.execution.contracts import dataflow as d, dataflow_codec as wire
from demiflow.execution.contracts import local_boundary as local
from demiflow.execution.contracts.checkpoint import cursor_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.execution_shares import SourceWindowGrant, SourceWindowUsage
from demiflow.execution.contracts.recovery_contract import document, identity
from demiflow.execution.storage.gc import _Trace
from test_module_14_material_closure import put
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_c import make
from test_work_completion_contract import completion


def source_value(store):
    lease = put(store, b'original source lease')
    pending = put(store, b'original source pending material')
    business = put(store, b'opaque source offset reference lookalike')
    cursor = make('SourceCursor', next_sequence=3, end_of_input=True,
        lease_ref=lease, pending_refs=(pending, lease), offset=asdict(business))
    value = dict(schema=local.COMPLETED_SOURCE_BOUNDARY_SCHEMA,
        work_id=completion().work_id, domain_id='c' * 64, source_cursor=cursor_json(cursor))
    return value, cursor, lease, pending, business


def test_explicit_source_completion_keeps_cursor_materials_in_original_complete_closure(tmp_path):
    with store_fixture(tmp_path) as (run, store, _):
        value, cursor, lease, pending, business = source_value(store)
        boundary = put(store, document(value), local.COMPLETED_SOURCE_BOUNDARY_MEDIA)
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        assert trace.walk(roots=(boundary,)) == {
            (ref.store_id, ref.digest) for ref in (boundary, lease, pending)}
        assert trace.max_depth == 1
        completed = replace(completion(), schema=d.WORK_COMPLETION_SCHEMA_V3,
            sources=(cursor,), boundary_ref=boundary,
            source_window_usage=(SourceWindowUsage(SourceWindowGrant('1', 4, 4096), 3, 64),))
        raw = wire.encode_wire(completed, type_name='WorkCompletion', bounds=store._bounds)
        assert json.loads(raw)['schema'] == 'demiflow.runtime_wire.v9'
        root = put(store, raw, d.WORK_COMPLETION_MEDIA)
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        expected = {(ref.store_id, ref.digest) for ref in (root, boundary, lease, pending)}
        assert trace.walk(roots=(root,)) == expected
        assert trace.max_depth == 2
        operation = identity('original-source-completion-material-hold')
        run.journal.retain_artifact_closure(run.fence, root, owner='original-source-completion',
            operation_id=operation, bounds=store._bounds)
        with run.journal._connection() as db:
            from demiflow.execution.journal.artifact_closures import complete
            assert complete(db, operation)
            actual = set(db.execute('SELECT store_id,digest FROM runtime_artifact_closure_members '
                                    'WHERE operation_id=?', (operation,)).fetchall())
            assert actual == expected
        assert (business.store_id, business.digest) not in actual
        store.close()


@pytest.mark.parametrize('change', ['unfinished', 'unknown_field', 'ordinary_schema', 'missing_body'])
def test_source_boundary_cannot_complete_with_unproven_material_or_progress(tmp_path, change):
    with store_fixture(tmp_path) as (run, store, _):
        value, _, lease, pending, _ = source_value(store)
        if change == 'unfinished':
            value['source_cursor']['end_of_input'] = False
        elif change == 'unknown_field':
            value['outputs'] = []
        elif change == 'ordinary_schema':
            value['schema'] = local.COMPLETED_BOUNDARY_SCHEMA
        else:
            (store._objects / pending.key).unlink()
        root = put(store, document(value), local.COMPLETED_SOURCE_BOUNDARY_MEDIA)
        operation = identity(['invalid-source-completion-material-hold', change])
        with pytest.raises((DataflowError, FileNotFoundError)):
            run.journal.retain_artifact_closure(run.fence, root, owner='original-source-completion',
                operation_id=operation, bounds=store._bounds)
        with run.journal._connection() as db:
            from demiflow.execution.journal.artifact_closures import complete
            assert not complete(db, operation)
        assert (store._objects / lease.key).is_file()
        store.close()


def test_current_source_stop_traces_exact_original_cursor_roots(tmp_path):
    with store_fixture(tmp_path) as (run, store, _):
        value, cursor, lease, pending, business = source_value(store)
        value.update(schema=local.COMPLETED_SOURCE_BOUNDARY_SCHEMA_V2,
            source_cursor=cursor_json(replace(cursor,end_of_input=False)),
            completion_reason='terminal_satisfied', satisfaction_ids=['e'*64])
        boundary = put(store, document(value), local.COMPLETED_SOURCE_BOUNDARY_MEDIA_V2)
        trace = _Trace(run.journal,store._bounds,typed_roots=True)
        assert trace.walk(roots=(boundary,)) == {
            (ref.store_id,ref.digest) for ref in (boundary,lease,pending)}
