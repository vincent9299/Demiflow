"""One real child commit protects owned objects before its native row effect."""
from contextlib import contextmanager, nullcontext
from dataclasses import replace
import copy
import hashlib
from pathlib import Path

import lance
import pyarrow as pa
import pytest

from demiflow.data.datasink import Datasink, WriteResult
from demiflow.execution.checkpoint.commit import CommitCoordinator
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import SourcePosition, RecoveryContractError, UnresolvedCommit, identity
from demiflow.execution.outputs.block_sink import BlockSink
from demiflow.execution.outputs.lance_sink import LanceSink
from demiflow.execution.outputs.object_sink import ObjectRowsSink, object_rows_for_write_scope
from demiflow.execution.outputs.sinks import resolve_native_target
from demiflow.execution.pipeline.run_context import RunAction, RunContext
from demiflow.lance.model import LanceWriteSpec
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from _publication_consumer_fixtures import protocol_action


class OwnedMaterialFacts:
    """Test-only contract stand-in for module 14's public
    ``engine_owned_material_facts(journal, roots, *, bounds, deadline)``.

    Original item: M06-Q02-G-5, CONTRACT-DECISIONS-FOLLOWUP-20261204 #native-holdings.
    Expectation: for exactly the typed material roots a write scope hands over, return the frozen
    registered facts ``{'action_id', 'resource', 'fact'}`` of the run-owned objects those roots
    depend on; no row or URI-shaped business value is searched, an unknown root is an error, an
    empty root set has no facts, and the read grants no owner, deletion authority or credit.
    It replaces only that provider call so that module 12's own custody, receipt and recovery
    behaviour is exercised. Passing here is not real joint verification with module 14.
    """
    def __init__(self):
        self.roots, self.limits, self.calls = {}, {}, []

    def root(self, parent, refs, *, resident):
        """A typed root whose registered dependencies are these original object references."""
        from demiflow.execution.contracts.dataflow import ArtifactRef
        from demiflow.execution.storage.object_resources import object_name
        facts = []
        for ref in refs:
            sha = ref['sha256']
            store = next(iter(parent.object_sinks.values()))
            path = store.root / sha[:2] / sha
            facts.append(dict(action_id=parent.action_id, resource=store.resource,
                fact=dict(path=object_name(store.resource, path), bytes=path.stat().st_size, sha256=sha)))
        digest = hashlib.sha256(repr((len(self.roots), [ref['sha256'] for ref in refs])).encode()).hexdigest()
        root = ArtifactRef(digest, 1, 'run', 'objects/' + digest, 'application/x-demiflow-record-block')
        self.roots[root], self.limits[root] = tuple(facts), resident
        return root

    def __call__(self, journal, roots, *, bounds, deadline):
        from demiflow.execution.contracts.dataflow import _freeze_json
        assert type(deadline) in (int, float)
        self.calls.append(bounds.max_resident_bytes)
        result = []
        for root in roots:
            if root not in self.roots:
                raise DataflowError('CORRUPT_ARTIFACT', 'Cannot verify the original owned material closure')
            # The caller reserved its own collection workspace before this read.
            assert bounds.max_resident_bytes < self.limits[root]
            result.extend(_freeze_json(fact, 'Original owned object material fact') for fact in self.roots[root])
        return tuple(result)


_OWNED_FACTS = []


@contextmanager
def owned_material_stand_in():
    """Install the stand-in at module 14's public boundary for one fixture's lifetime."""
    import demiflow.execution.storage.owned_content as provider
    missing = object()
    previous = getattr(provider, 'engine_owned_material_facts', missing)
    facts = OwnedMaterialFacts()
    provider.engine_owned_material_facts = facts
    _OWNED_FACTS.append(facts)
    try:
        yield facts
    finally:
        _OWNED_FACTS.pop()
        if previous is missing:
            del provider.engine_owned_material_facts
        else:
            provider.engine_owned_material_facts = previous


@contextmanager
def external_publication_stand_in():
    """Test-only contract stand-in for module 14's public ``bind_external_publication_content(
    content_store, *, action, parent_action_id, occurrence, target_identity, artifact_store, bounds)``.

    Original item: 12 material batch publication binding (design 12-outputs, external content of an
    approved material target; provider module 14, sealed-action lookup by module 15).
    Expectation: called once per real preparation with the exact declared content store, the original
    scope, parent, occurrence and target; it returns ``make_reference(ObjectRef, size_bytes)`` whose
    result is the typed ``ExternalContent`` of that store. The real provider needs a sealed dataflow
    action, which this protocol-action fixture does not have. Passing here is not real joint
    verification with modules 14/15.
    """
    from dataclasses import asdict
    import demiflow.execution.storage.owned_content as provider
    from demiflow.execution.contracts.dataflow import DomainProof, ExternalContent
    from demiflow.objects import LocalObjectStore, ObjectRef, local_content_declaration
    calls = []

    def bind(content_store, *, action, parent_action_id, occurrence, target_identity, artifact_store, bounds):
        assert type(content_store) is LocalObjectStore
        original = local_content_declaration(content_store,
            dict(root=str(content_store.directory), relocations=(), layout='sha256_prefix2'))
        calls.append((action.action_id, parent_action_id, occurrence))
        proof = DomainProof('host', original['store_identity']['store_id'], 'c' * 64, 'd' * 64, True)

        def make_reference(object_ref, size_bytes):
            assert type(object_ref) is ObjectRef and type(size_bytes) is int
            return ExternalContent('external_content', original['provider'], proof.store_id,
                                   asdict(object_ref), size_bytes, proof, original['retention'])
        return make_reference
    missing = object()
    previous = getattr(provider, 'bind_external_publication_content', missing)
    provider.bind_external_publication_content = bind
    try:
        yield calls
    finally:
        if previous is missing:
            del provider.bind_external_publication_content
        else:
            provider.bind_external_publication_content = previous


def owned_root(parent, refs, *, bounds=None):
    limits = bounds or bounds_for(parent)
    return _OWNED_FACTS[-1].root(parent, refs, resident=limits.max_resident_bytes)


def write_scope(parent, scope, rows, refs, *, bounds=None, **options):
    """A new write scope over one typed root that depends on ``refs``; ``None`` hands over no root."""
    from demiflow.execution.outputs.object_sink import write_scope_deadline
    limits = bounds or bounds_for(parent)
    roots = () if refs is None else (owned_root(parent, refs, bounds=limits),)
    return object_rows_for_write_scope(parent, scope, rows, material_roots=roots, bounds=limits,
        deadline=write_scope_deadline(parent.context, limits), **options)


@contextmanager
def original_parent(path, *, unfinished=False):
    with owned_material_stand_in(), \
            (pytest.raises(RecoveryContractError, match='Run has unconfirmed') if unfinished else nullcontext()), \
            RunContext.start(path / 'run') as run:
        with protocol_action(run) as parent:
            owner = ObjectRowsSink(parent, rows_sink=BlockSink(parent),
                object_specs={str(path / 'assets'): 4096})
            parent.object_sinks = owner.object_sinks
            first = owner.objects.stage(b'original object')
            future = owner.objects.stage(b'concurrent later object')
            yield run, parent, owner, first, future
            parent.complete({'fixture': True})


def bounds_for(parent, resident=64 * 1024**2):
    _, bounds = resolve_runtime_policy({}, parent.context.limits, provider='local')
    return replace(bounds, max_resident_bytes=resident)


def child(parent, ordinal=0):
    declaration = {'schema': 'demiflow.write.v1', 'node_id': 'writer', 'ordinal': ordinal,
                   'previous_scope': None if ordinal == 0 else ('original-scope', 'original-commit')}
    scope = identity([parent.action_id, 'write-object-fixture', ordinal])
    parent.context.journal.bind_commit_scope(parent.context.fence, scope, parent.action_id, declaration)
    return RunAction(parent.context, scope, declaration)


def publication(parent, scope, target, refs, *, callback=False, bounds=None):
    rows = (resolve_native_target(scope, target,
                write_options={'mode': 'append', 'commit_scope': 'whole', 'request_policy': None})
            if callback else LanceSink(scope, target))
    block = pa.Table.from_pylist([{'id': i, 'nested': [ref]} for i, ref in enumerate(refs)])
    sink = write_scope(parent, scope, rows, refs, bounds=bounds)
    return sink, block, _OWNED_FACTS[-1].calls


def commit(scope, sink, block):
    return CommitCoordinator(scope).commit(1, outputs={sink.sink_id: (sink, iter((block,)))},
                                           position=SourcePosition('input', block.num_rows))


def rebuild(parent, scope, target, fact, *, callback=False):
    rows = (resolve_native_target(scope, target,
                write_options={'mode': 'append', 'commit_scope': 'whole', 'request_policy': None})
            if callback else LanceSink(scope, target))
    return object_rows_for_write_scope(parent, scope, rows,
        prepared=fact['prepared']['sinks'][rows.sink_id], status=fact['status'])


def test_original_object_custody_and_receipt_precede_rows_without_draining_parent(tmp_path, monkeypatch):
    import demiflow.execution.outputs.object_sink as objects
    with original_parent(tmp_path) as (run, parent, owner, first, future):
        scope = child(parent)
        target = LanceWriteSpec(str(tmp_path / 'out.lance'), mode='create')
        sink, block, scanned = publication(parent, scope, target, [first, first])
        observed = []
        def before_rows(name, key):
            if name != 'objects_committed_before_rows':
                return
            fact = run.journal.execution_commit(key)
            prepared = fact['prepared']['sinks']['lance']
            assert fact['status'] == 'prepared' and not Path(target.uri).exists()
            assert [value['sha256'] for value in prepared['objects']['objects']] == [first['sha256']]
            context = CommitCoordinator(scope)._context(key)
            assert sink.objects.inspect(prepared['objects'], context)['data'] == prepared['objects']
            with run.journal._connection() as db:
                registered = db.execute('SELECT protected,reference_commit_id FROM runtime_artifacts WHERE path=?',
                    (prepared['objects']['objects'][0]['path'],)).fetchone()
            assert registered == (1, key)
            observed.append(key)
        monkeypatch.setattr(objects, 'fault_point', before_rows)
        fact = commit(scope, sink, block)
        assert len(observed) == len(scanned) == 1
        assert set(owner.objects.objects) == {first['sha256'], future['sha256']}
        expected = sink.rows.inspect(fact['prepared']['sinks']['lance']['rows'],
                                     CommitCoordinator(scope)._context(fact['commit_id']))
        assert fact['receipts']['lance'] == expected
        assert 'objects' not in expected['data'] and lance.dataset(target.uri).count_rows() == 2


@pytest.mark.parametrize('window', ['objects_committed_before_rows', 'rows_committed_before_return'])
def test_original_prepared_recovers_without_republishing_rows(tmp_path, monkeypatch, window):
    import demiflow.execution.outputs.object_sink as objects
    with original_parent(tmp_path) as (run, parent, owner, first, _):
        scope = child(parent)
        target = LanceWriteSpec(str(tmp_path / 'out.lance'), mode='create')
        sink, block, _ = publication(parent, scope, target, [first])
        def cut(name, key):
            if name == window:
                raise RuntimeError('original cut')
        monkeypatch.setattr(objects, 'fault_point', cut)
        with pytest.raises(RuntimeError, match='original cut'):
            commit(scope, sink, block)
        fact = run.journal.latest_execution_commit(scope.action_id)
        assert fact['status'] == 'prepared'
        assert Path(target.uri).exists() == (window == 'rows_committed_before_return')
        monkeypatch.setattr(objects, 'fault_point', lambda *args: None)
        restored = rebuild(parent, scope, target, fact)
        completed, = CommitCoordinator(scope).recover({'lance': restored})
        assert completed['status'] == 'acked' and lance.dataset(target.uri).version == 1
        CommitCoordinator(scope).inspect_completed(completed, {'lance': restored})


@pytest.mark.parametrize('damage', ['marker', 'blob', 'parent', 'root'])
def test_confirmed_objects_are_read_only_and_missing_evidence_is_never_repaired(tmp_path, damage):
    with original_parent(tmp_path) as (run, parent, owner, first, _):
        scope = child(parent)
        target = LanceWriteSpec(str(tmp_path / 'out.lance'), mode='create')
        sink, block, _ = publication(parent, scope, target, [first])
        fact = commit(scope, sink, block)
        context = CommitCoordinator(scope)._context(fact['commit_id'])
        broken = copy.deepcopy(fact)
        prepared = broken['prepared']['sinks']['lance']
        if damage == 'marker':
            sink.objects._marker(context).unlink()
        elif damage == 'blob':
            (sink.objects.root / first['sha256'][:2] / first['sha256']).write_bytes(b'damaged')
        elif damage == 'parent':
            prepared['parent_action_id'] = identity('foreign')
        else:
            prepared['objects']['logical_root'] = str(tmp_path / 'foreign')
        with pytest.raises((UnresolvedCommit, RecoveryContractError)):
            restored = rebuild(parent, scope, target, broken)
            CommitCoordinator(scope).inspect_completed(broken, {'lance': restored})
        assert lance.dataset(target.uri).version == 1
        if damage == 'marker':
            assert not sink.objects._marker(context).exists()


def test_each_batch_can_hold_same_hash_without_taking_concurrent_pending_objects(tmp_path):
    with original_parent(tmp_path) as (run, parent, owner, first, future):
        for index in range(2):
            scope = child(parent, index)
            target = LanceWriteSpec(str(tmp_path / f'out-{index}.lance'), mode='create')
            sink, block, _ = publication(parent, scope, target, [first])
            fact = commit(scope, sink, block)
            assert [f['sha256'] for f in fact['prepared']['sinks']['lance']['objects']['objects']] == [first['sha256']]
        assert future['sha256'] in owner.objects.objects
        assert first['sha256'] in owner.objects.objects


def test_unregistered_matching_blob_is_not_object_ownership(tmp_path):
    with original_parent(tmp_path, unfinished=True) as (run, parent, owner, first, _):
        scope = child(parent)
        raw = b'unregistered'
        sha = hashlib.sha256(raw).hexdigest()
        path = owner.objects.root / sha[:2] / sha
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)
        ref = {'uri': path.as_uri(), 'sha256': sha}
        target = LanceWriteSpec(str(tmp_path / 'out.lance'), mode='create')
        sink, block, _ = publication(parent, scope, target, [ref])
        with pytest.raises(RecoveryContractError, match='artifact ownership'):
            commit(scope, sink, block)
        assert not Path(target.uri).exists()


class Callback(Datasink):
    def __init__(self):
        self.calls = 0

    def recovery_identity(self):
        return {'kind': 'object-write-callback-fixture'}

    def write(self, blocks, context):
        self.calls += 1
        count = sum(block.num_rows for block in blocks)
        return WriteResult(written_rows=count, target='fixture')


@pytest.mark.parametrize('window', ['after_prepared', 'after_sink_commit_before_receipt', None])
def test_callback_keeps_original_first_dispatch_and_unknown_refusal(tmp_path, monkeypatch, window):
    import demiflow.execution.checkpoint.commit as protocol
    with original_parent(tmp_path, unfinished=window is not None) as (run, parent, owner, first, _):
        scope, target = child(parent), Callback()
        sink, block, _ = publication(parent, scope, target, [first], callback=True)
        def cut(name, key):
            if name == window:
                raise RuntimeError('original callback cut')
        monkeypatch.setattr(protocol, 'fault_point', cut)
        if window is None:
            fact = commit(scope, sink, block)
        else:
            with pytest.raises(RuntimeError, match='original callback cut'):
                commit(scope, sink, block)
            fact = run.journal.latest_execution_commit(scope.action_id)
        before = target.calls
        monkeypatch.setattr(protocol, 'fault_point', lambda *args: None)
        restored = rebuild(parent, scope, target, fact, callback=True)
        if window is None:
            CommitCoordinator(scope).inspect_completed(fact, {sink.sink_id: restored})
        else:
            with pytest.raises(UnresolvedCommit, match='first-dispatch'):
                CommitCoordinator(scope).recover({sink.sink_id: restored})
        assert target.calls == before == (0 if window == 'after_prepared' else 1)


def test_legacy_ack_keeps_shape_but_unconfirmed_cannot_gain_current_objects(tmp_path):
    with original_parent(tmp_path) as (run, parent, owner, first, _):
        scope = child(parent)
        target = LanceWriteSpec(str(tmp_path / 'out.lance'), mode='create')
        native = LanceSink(scope, target)
        fact = commit(scope, native, pa.table({'id': [1]}))
        restored = rebuild(parent, scope, target, fact)
        assert type(restored) is LanceSink
        CommitCoordinator(scope).inspect_completed(fact, {'lance': restored})
        with pytest.raises(UnresolvedCommit, match='lacks prepared object evidence'):
            object_rows_for_write_scope(parent, scope, native,
                prepared=fact['prepared']['sinks']['lance'], status='prepared')
        with pytest.raises(UnresolvedCommit, match='lacks prepared object evidence'):
            write_scope(parent, scope, native, None, status='pending')


def test_reference_scan_reserves_space_before_opening_input(tmp_path):
    with original_parent(tmp_path, unfinished=True) as (run, parent, owner, first, _):
        scope = child(parent)
        target = LanceWriteSpec(str(tmp_path / 'out.lance'), mode='create')
        sink, block, called = publication(parent, scope, target, [first],
            bounds=bounds_for(parent, 256 * 1024))
        with pytest.raises(DataflowError, match='memory|resident|workspace'):
            commit(scope, sink, block)
        assert not called and not Path(target.uri).exists()


def test_no_lookup_wrapper_cannot_acquire_scope_from_prepared_shape(tmp_path):
    from demiflow.execution.outputs.sinks import publication_has_no_lookup
    with original_parent(tmp_path) as (run, parent, owner, first, _):
        scope, target = child(parent), Callback()
        sink, block, _ = publication(parent, scope, target, [first], callback=True)
        fact = commit(scope, sink, block)
        ordinary = ObjectRowsSink(parent, rows_sink=sink.rows,
            object_specs={str(tmp_path / 'assets'): 4096})
        with pytest.raises(RecoveryContractError, match='bound write scope'):
            publication_has_no_lookup(ordinary, fact['prepared']['sinks'][sink.sink_id])


def test_empty_selection_has_no_row_effect_to_mistake_for_early_publication(tmp_path):
    from demiflow.execution.outputs.write_projection import NoEffectSink
    with original_parent(tmp_path) as (run, parent, owner, first, _):
        scope = child(parent)
        rows = NoEffectSink(scope, 'selection')
        sink = write_scope(parent, scope, rows, None)
        fact = commit(scope, sink, pa.table({'id': pa.array([], type=pa.int64())}))
        assert fact['receipts']['selection']['data'] == {
            'no_effect': {'reason': 'empty_selection'}, 'reference': None}
        assert fact['prepared']['sinks']['selection']['objects']['objects'] == []


def test_declared_but_unused_object_root_does_not_block_ordinary_error_rows(tmp_path):
    with owned_material_stand_in(), RunContext.start(tmp_path / 'run') as run:
        with protocol_action(run) as parent:
            owner = ObjectRowsSink(parent, rows_sink=BlockSink(parent),
                object_specs={str(tmp_path / 'assets'): 4096})
            parent.object_sinks = owner.object_sinks
            assert run.journal.object_roots() == []
            scope = child(parent)
            target = LanceWriteSpec(str(tmp_path / 'errors.lance'), mode='create')
            block = pa.table({'error': ['no object was received']})
            native = LanceSink(scope, target)
            sink = write_scope(parent, scope, native, [])
            fact = commit(scope, sink, block)
            assert fact['prepared']['sinks']['lance']['objects']['objects'] == []
            assert lance.dataset(target.uri).to_table().to_pylist() == [{'error': 'no object was received'}]
            parent.complete({'fixture': True})


def test_material_finish_reads_original_object_envelope_before_returning_native_reference(tmp_path):
    from demiflow.execution.outputs.material_batches import MaterialBatchSink
    from demiflow.execution.storage.staging import DriverArtifactPort
    from demiflow.execution.storage.objects import RunArtifactStore
    from test_document_write_target import target, text_request
    with external_publication_stand_in() as bound, original_parent(tmp_path) as (run, parent, owner, first, _):
        policy, bounds = resolve_runtime_policy({}, run.limits, provider='local')
        bounds = replace(bounds, max_resident_bytes=128 * 1024**2)
        port = DriverArtifactPort(parent, bounds=bounds)
        store = RunArtifactStore(root=run.directory / '.dataflow-store',
                                 store_id=policy.store_id, journal=port, bounds=bounds)
        declared = target(tmp_path)
        def scope_for(index, *, reference=None, previous=None):
            key = identity([parent.action_id, 'material-fixture', index])
            declaration = dict(schema='demiflow.write.v1', node_id='documents', sink_id='documents',
                target=declared.recovery_identity(), request_key=identity(index),
                write_options={'mode': 'append', 'commit_scope': 'batch', 'request_policy': None},
                reference=reference, batch=dict(rows=1 if index == 0 else 0, selected=None, finish=index > 0),
                no_effect=None if index == 0 else dict(reason='finish',
                    previous_scope_key=previous.action_id, previous_commit_id=original['commit_id'],
                    previous_sink_id='documents'))
            run.journal.bind_commit_scope(run.fence, key, parent.action_id, declaration)
            return RunAction(run, key, declaration)
        scope = scope_for(0)
        rows = MaterialBatchSink(scope, scope.declaration, store=store, bounds=bounds,
                                 parent_action_id=parent.action_id)
        values = [{'request': text_request(), 'object': first}]
        sink = write_scope(parent, scope, rows, [first], bounds=bounds)
        try:
            original = CommitCoordinator(scope).commit(1, outputs={'documents': (sink, iter(values))},
                                                       position=SourcePosition('material', 1))
        finally:
            sink.close()
        native = original['receipts']['documents']['data']['native']
        finished = scope_for(1, reference=native['data'], previous=scope)
        finish = MaterialBatchSink(finished, finished.declaration, store=store, bounds=bounds,
                                   parent_action_id=parent.action_id)
        try:
            completed = CommitCoordinator(finished).commit(1, outputs={'documents': (finish, iter(()))},
                                                           position=SourcePosition('material', 1))
            assert completed['receipts']['documents']['data']['native'] == native
            context = CommitCoordinator(scope)._context(original['commit_id'])
            sink.objects._marker(context).unlink()
            with pytest.raises(UnresolvedCommit, match='object publication receipt'):
                CommitCoordinator(finished).inspect_completed(completed, {'documents': finish})
        finally:
            finish.close()
            store.close()


@pytest.mark.parametrize('window', ['after_prepared', 'objects_committed_before_rows',
                                  'rows_committed_before_return', 'after_acked'])
def test_child_scope_cold_process_recovers_original_object_and_write_receipts(tmp_path, window):
    import json
    import os
    import subprocess
    import sys
    from demiflow.objects import ObjectRef
    script = Path(__file__).with_name('write_object_fault_child.py')
    source = script.parent.parent
    env = {**os.environ, 'PYTHONPATH': os.pathsep.join((str(source), str(script.parent))),
           'PYTHONDONTWRITEBYTECODE': '1'}
    crashed = subprocess.run([sys.executable, '-B', str(script), str(tmp_path), window],
        cwd=tmp_path, env=env, capture_output=True, text=True, timeout=45)
    assert crashed.returncode == 73, crashed.stdout + crashed.stderr
    resumed = subprocess.run([sys.executable, '-B', str(script), str(tmp_path), 'resume'],
        cwd=tmp_path, env=env, capture_output=True, text=True, timeout=45)
    assert resumed.returncode == 0, resumed.stdout + resumed.stderr
    assert crashed.stdout.count('PRODUCER') == 1 and 'PRODUCER' not in resumed.stdout
    assert lance.dataset(str(tmp_path / 'out.lance')).version == 1
    row, = json.loads((tmp_path / 'observed.json').read_text())
    assert ObjectRef(**row['object']).read(max_bytes=4096) == b'owned object survives process loss'
