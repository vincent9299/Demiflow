"""Original output entry points preserve target, reader and cleanup ownership."""
from contextlib import nullcontext
from dataclasses import replace
from types import SimpleNamespace

import pyarrow as pa
import pytest

from demiflow import data
from demiflow.data.datasink import Datasink, FileWriteTarget
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.outputs.sinks import describe_target
from demiflow.execution.outputs.terminals import TerminalSubscription
from demiflow.execution.outputs.dataflow_handles import RuntimeActionHandle
from demiflow.lance.model import LanceWriteSpec
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def bounds():
    return replace(resolve_runtime_policy({}, {}, provider='local')[1], timeout_ms=500,
                   max_resident_bytes=4 << 20, max_open_files=32, max_pending_events=32)


def test_public_write_uses_target_scope_and_seals_all_matching_options(tmp_path):
    from demiflow.execution.compiler_support.dataflow_native import graph_write_configuration
    target = LanceWriteSpec(str(tmp_path / 'target'), mode='merge', on=('id',),
                            when_not_matched='ignore')
    ds = data.range(2).write(target, mode='merge', on='id', when_not_matched='ignore')
    configuration = graph_write_configuration(ds._plan.operations[-1])
    assert configuration['commit_scope'] == 'whole'
    assert configuration['on'] == ['id']
    assert configuration['when_not_matched'] == 'ignore'
    assert configuration['native_options'] is None
    with pytest.raises(DataflowError, match='matching'):
        data.range(2).write(target, mode='merge', on='id')
    with pytest.raises(ValueError, match='unsupported'):
        data.range(2).write(target, mode='write')


def test_scope_is_target_capability_and_whole_preserves_native_hash(tmp_path):
    spec = LanceWriteSpec(str(tmp_path / 'table'))
    assert 'commit_scope' not in spec.to_dict()
    assert spec.content_hash == replace(spec, commit_scope='whole').content_hash
    assert replace(spec, commit_scope='batch').content_hash != spec.content_hash
    assert describe_target(replace(spec, commit_scope='batch'), mode='append')['commit_scope'] == 'batch'
    with pytest.raises(DataflowError, match='scope'):
        describe_target(spec, mode='append', commit_scope='batch')
    file = FileWriteTarget('json', str(tmp_path / 'output'))
    assert describe_target(file, mode='create')['commit_scope'] == 'whole'
    class Callback(Datasink):
        commit_scope = 'batch'  # User claims do not grant platform capabilities.
        def recovery_identity(self):
            return {'path': 'x'}
        def write(self, blocks, context):
            pass
    assert describe_target(Callback(), mode='append')['commit_scope'] == 'whole'


def test_terminal_owns_one_nonserving_controller_and_installs_original_pair():
    from demiflow.execution.contracts.dataflow import TransportEndpoint
    limit = bounds()
    reader = TransportEndpoint(None, 'reader', 'boot', 'host', 'process', None,
                               ('local_ref',), ('records',))
    sender = TransportEndpoint('worker', None, 'boot', 'host', 'process', None,
                               ('local_ref',), ('records',))
    subscription = TerminalSubscription(limit, None, batch_commands=nullcontext)
    subscription.bind_transport(reader, bounds=limit, shared_min_bytes=1024, deadline_ms=500)
    original = subscription.transport
    assert original._listeners == [] and original.endpoint == reader
    subscription.bind_transport(reader, bounds=limit, shared_min_bytes=1024, deadline_ms=500,
                                producer=sender)
    assert subscription.transport is original
    original._authorize(sender)
    with pytest.raises(DataflowError, match='threshold'):
        subscription.bind_transport(reader, bounds=limit, shared_min_bytes=2048, deadline_ms=500)
    subscription.close()


def test_failed_handle_close_retries_same_execution_and_reader():
    class Subscription:
        close_pending = True
        attempts = 0
        def close(self):
            self.attempts += 1
            if self.attempts == 1:
                raise OSError('reader still owns a live view')
            self.close_pending = False
    class Execution:
        def __init__(self):
            self.subscription, self.closed, self.cancelled = Subscription(), 0, 0
            self.request = SimpleNamespace(action=None)
        def subscribe_terminal(self):
            return self.subscription
        def cancel(self, reason):
            self.cancelled += 1
        def close(self):
            self.closed += 1
    execution = Execution()
    handle = RuntimeActionHandle(execution, bounds=bounds())
    with pytest.raises(OSError, match='live view'):
        handle.close()
    assert not handle._cleanup_complete and not handle._close_called
    handle.close()
    assert handle._cleanup_complete and handle._close_called
    assert (execution.closed, execution.cancelled, execution.subscription.attempts) == (2, 1, 2)
    handle.close()
    assert execution.closed == 2


def test_historical_append_without_declaration_uses_original_intent_mode():
    from demiflow.execution.outputs.lance_sink import verify_target_write_receipt
    from demiflow.lance.model import LanceWriteReceipt
    from demiflow.execution.contracts.errors import PublicationMismatch
    spec = LanceWriteSpec('/target', mode='append')
    receipt = LanceWriteReceipt(spec.content_hash, spec.uri, None, 2, 3, 3, 'schema', 'committed')
    def verify(intent):
        return verify_target_write_receipt(receipt, None, intent, expected_uri=spec.uri,
            require_current_head=False, deadline=1,
            metadata_reader=lambda uri, version: dict(version=2, schema_hash='schema', schema_identity='s', row_count=10),
            check_deadline=lambda deadline: None)
    assert verify(dict(request_hash=spec.content_hash, spec=spec.to_dict()))['row_count'] == 10
    with pytest.raises(PublicationMismatch, match='original mode'):
        verify(dict(request_hash=spec.content_hash, spec={**spec.to_dict(), 'kind': 'overwrite'}))


@pytest.mark.parametrize('rows,unmatched,updated', [([{'id': 1, 'extra': 'a'}], 'error', 1),
    ([{'id': 7, 'extra': 'ignored'}], 'ignore', 0), ([], 'error', 0)])
def test_standalone_added_columns_uses_original_native_preparation(tmp_path, rows, unmatched, updated):
    import lance
    from demiflow.lance.write import write_lance
    path = tmp_path / 'table.lance'
    original = lance.write_dataset(pa.table({'id': [1, 2], 'keep': ['x', 'y']}), path)
    schema = pa.schema([('id', pa.int64()), ('extra', pa.string())])
    spec = LanceWriteSpec(str(path), mode='merge', on=('id',), expected_version=original.version,
                          schema=schema, when_not_matched=unmatched)
    receipt = write_lance(spec, [pa.Table.from_pylist(rows, schema=schema)])
    actual = lance.dataset(path)
    assert receipt.status == 'committed' and actual.version == original.version + 1
    assert receipt.merge_stats == dict(updated_rows=updated, inserted_rows=0, ignored_rows=len(rows)-updated)
    assert actual.to_table(columns=['id', 'keep']).equals(original.to_table())
    assert actual.to_table(columns=['extra']).column(0).to_pylist() == (['a', None] if updated else [None, None])
    assert not tuple(tmp_path.glob('demiflow-merge-*'))


def test_materialized_current_output_retires_original_closure_after_action(tmp_path):
    from dataclasses import asdict
    from demiflow.execution.contracts.dataflow import TerminalResult
    from demiflow.execution.contracts.recovery_contract import document, identity
    from demiflow.execution.outputs.dataflow_handles import StoredMaterializedHandle
    from demiflow.execution.outputs.manifests import PUBLICATION_MEDIA, PUBLICATION_SCHEMA
    from output_v4_fixtures import whole_work, write_rows, combine
    with _output_store(tmp_path) as (run, store, port):
        action = port._action.action_id
        work = whole_work(action)
        root = write_rows([{'n': 1}], action_id=action, sink_id='output', work=work,
                          store=store, bounds=store._bounds)
        manifest = combine((root,), (work,), sink_id='output', store=store, bounds=store._bounds)
        raw = document(dict(schema=PUBLICATION_SCHEMA, sink_id='output',
                            commit_id=identity('original commit'), manifest=manifest))
        publication = store.put(iter((raw,)), max_bytes=len(raw), media_type=PUBLICATION_MEDIA)
        result = TerminalResult(kind='materialize', rows=1, scalar=None, result_ref=publication,
            write_result=None, complete=True, completion='source_exhausted', write_receipts={})
        from demiflow.execution.outputs.terminals import materialized_handle
        handle = materialized_handle(result, execution=SimpleNamespace(services=SimpleNamespace(
            action=port._action, store=store, bounds=store._bounds)))
        assert handle._closure_owned
        assert list(handle.rows()) == [{'n': 1}]
        store.close()
    # No active action/fence remains. This exact handle retires only its
    # original complete closure capability and does not refund physical bytes.
    handle.release()
    assert handle._released
    handle.release()
    assert store.inspect(publication)


def test_semantic_write_roots_never_follow_custom_metadata_ref_shapes():
    from dataclasses import asdict
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.outputs.material_roots import write_material_roots
    root = ArtifactRef('a' * 64, 1, 'store', 'a' * 64, 'application/octet-stream')
    scope = dict(schema='demiflow.write.v1', request=dict(schema='demiflow.write.v1',
        scope='whole', manifest=asdict(root)))
    prepared = dict(schema='demiflow.callback-write.v1', run_id='run', action_id='action',
        commit_id='commit', sink_id='sink', target={'pretend_ref': asdict(root)}, scope=scope)
    fake = ArtifactRef('b' * 64, 1, 'store', 'b' * 64, 'application/octet-stream')
    receipt = dict(commit_id='commit', sink_id='sink', status='committed',
        data=dict(written_rows=1, target='x', metadata={'pretend_ref': asdict(fake)}))
    assert write_material_roots(declaration=scope, prepared=prepared, receipt=receipt, bounds=bounds()) == (root,)


from contextlib import contextmanager


@contextmanager
def _output_store(tmp_path):
    """Real original RunAction/ArtifactPort; public request assembly tested separately."""
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.storage.staging import DriverArtifactPort
    from demiflow.execution.storage.objects import RunArtifactStore
    class EndScope(Exception):
        pass
    with pytest.raises(EndScope):
        with RunContext.start(tmp_path / 'run') as run, run.action({'kind': 'materialize'}) as action:
            policy, limit = resolve_runtime_policy({}, run.limits, provider='local')
            port = DriverArtifactPort(action, bounds=limit)
            store = RunArtifactStore(root=run.directory / '.dataflow-store', store_id=policy.store_id,
                                     journal=port, bounds=limit)
            yield run, store, port
            raise EndScope()
