"""Journal-selected original receipts use 12's neutral readonly grammar."""
from dataclasses import asdict
import json

import pytest

from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.journal.run_reader import gc_root_documents, read_run, RunReadError
from test_module_15_typed_closures import stored, put


@pytest.mark.parametrize('scope_kind', ('whole', 'batch'))
def test_actual_write_ack_projects_original_scope_effect_without_target_io(tmp_path, monkeypatch, scope_kind):
    import pyarrow as pa
    import lance
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.pipeline.local_kernel import local_execution
    from demiflow.lance.model import LanceWriteSpec
    target = LanceWriteSpec(str(tmp_path / 'rows.lance'), mode='create', commit_scope=scope_kind,
                           schema=pa.schema([('id', pa.int64())]))
    with RunContext.start(tmp_path / 'run', limits={'memory_bytes': 512*1024**2}) as run, local_execution(
            workers=3, worker_mode='thread', batch_rows=2, memory_bytes=512*1024**2):
        result = data.range(5).write(target, mode='create').run()
        occurrence, = result.write_receipts
        receipt = result.write_receipts[occurrence]
        fact = run.journal.execution_commit(receipt['commit_id'])
        with run.journal._connection() as db:
            parent, raw = db.execute('SELECT parent_action_id,declaration FROM runtime_commit_scopes WHERE scope_id=?',
                                    (fact['action_id'],)).fetchone()
        declaration = json.loads(raw)
        pointer = dict(parent_action_id=parent, occurrence_id=occurrence, scope_id=fact['action_id'],
                       commit_id=fact['commit_id'], ordinal=declaration['request']['ordinal'])
        # This is a selected report pointer to the real producer's ACK. The
        # test neither fabricates a native receipt nor performs reconciliation.
        run.journal.action_event(occurrence, 'result', dict(ref={}, write_fact=pointer))
        before = run.journal.path.read_bytes()
        with monkeypatch.context() as patch:
            patch.setattr(lance, 'dataset', lambda *a, **k: pytest.fail('readonly report opened target storage'))
            with read_run(run.directory) as reader:
                actual = reader.output_projection(run.attempt, occurrence)
        evidence = actual['evidence']
        assert actual['committed'] and evidence['status'] == 'committed'
        assert evidence['connector'] == 'lance'
        assert evidence['rows'] == (0 if scope_kind == 'batch' else 5)
        assert evidence['reference']['uri'] == target.uri
        assert (evidence['no_effect'] is not None) is (scope_kind == 'batch')
        assert run.journal.path.read_bytes() == before
        sink_id = receipt['sink_id']
        with run.journal.execution_guard(run.fence) as db:
            old, = db.execute('SELECT document FROM runtime_receipts WHERE commit_id=? AND sink_id=?',
                              (fact['commit_id'], sink_id)).fetchone()
            foreign = {**json.loads(old), 'commit_id': 'f' * 64}
            db.execute('UPDATE runtime_receipts SET document=? WHERE commit_id=? AND sink_id=?',
                       (json.dumps(foreign), fact['commit_id'], sink_id))
        try:
            with read_run(run.directory) as reader, pytest.raises(RunReadError, match='ACK identity'):
                reader.output_projection(run.attempt, occurrence)
        finally:
            with run.journal.execution_guard(run.fence) as db:
                db.execute('UPDATE runtime_receipts SET document=? WHERE commit_id=? AND sink_id=?',
                           (old, fact['commit_id'], sink_id))


def test_historical_stream_scope_keeps_original_batch_as_material_readonly(tmp_path):
    with stored(tmp_path) as (journal, store, bounds):
        batch = put(store, b'original retained batch', 'application/x-demiflow-stream-lance-batch')
        request = dict(schema='demiflow.stream_lance.v3', invocation='a' * 64, ordinal=0,
            partition='partition', records=['original-record'], selected=[0], batch=asdict(batch), finish=False)
        declaration = dict(schema=request['schema'], node_id='write', request=request,
            request_key=identity(request), fresh=[], spec=None, schema_identity='original-schema',
            reference=dict(uri='/original-target', version=2))
        journal.bind_commit_scope('fence', 'scope', 'action', declaration)
        before = journal.path.read_bytes()
        assert list(gc_root_documents(journal, max_document_bytes=65536, bounds=bounds)) == [
            dict(role='material', reference=asdict(batch))]
        assert journal.path.read_bytes() == before
