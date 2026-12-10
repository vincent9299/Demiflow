"""GC follows declared original authority, never lookalike business values."""
from dataclasses import asdict
import hashlib
import json

import pytest

from demiflow.execution.contracts.errors import UnprovenGC
from demiflow.execution.journal.run_reader import gc_owner_publications, gc_root_documents
from test_module_15_typed_closures import stored, put, hold, release, record_leaf


def test_selected_write_retains_typed_post_predicate_state(tmp_path):
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.outputs.material_roots import write_material_roots
    from demiflow.execution.outputs.write_selection_replay import STATE_MEDIA
    from demiflow.execution.storage.gc import journal_material_closure_members
    import time
    with stored(tmp_path) as (journal, store, bounds):
        material = put(store, b'original predicate material')
        business = put(store, b'lookalike is not a material edge')
        state = put(store, state_codec.dumps({'state': {'actual': material, 'ordinary': asdict(business)}},
                    max_bytes=bounds.max_state_bytes), STATE_MEDIA)
        declaration = dict(schema='demiflow.write.v1', request=dict(schema='demiflow.write.v1', scope='batch'),
            batch=dict(schema='demiflow.write-batch.v3', data_ref=None, selection_state=asdict(state)))
        roots = write_material_roots(declaration=declaration, prepared=None, receipt=None, bounds=bounds)
        assert state in roots
        closure = journal_material_closure_members(journal, bounds, roots, deadline=time.monotonic() + 30)
        assert state in closure
        assert material in closure
        assert business not in closure


def test_evidence_dependency_survives_without_promoting_its_members(tmp_path):
    with stored(tmp_path) as (journal, store, bounds):
        leaf = record_leaf(store, 'material is independently reclaimable')
        root = put(store, json.dumps(dict(ref=asdict(leaf), count=1, bytes=leaf.size_bytes)).encode(), 'application/json')
        hold(journal, root, bounds, 'first-evidence', role='evidence')
        hold(journal, root, bounds, 'next-evidence', role='evidence')
        release(journal, root, 'first-evidence')
        assert journal.artifact_owners(leaf, limit=8)[0] == ()
        roots = list(gc_owner_publications(journal, maximum=8))
        assert roots == [dict(role='evidence', reference=asdict(root))] * 2
        from demiflow.execution.storage.gc import _Trace
        trace = _Trace(journal, bounds)
        trace.walk()  # Real complete GC traversal, with no reuse callback.
        assert set(trace.refs.values()) == {root}
        # An independent direct pin has its own material meaning, even when
        # the same bytes are also retained as evidence.
        journal.bind_artifact_owner('fence', root, owner='direct', operation_id='e' * 64)
        roots = list(gc_owner_publications(journal, maximum=8))
        assert roots.count(dict(role='material', reference=asdict(root))) == 1
        trace = _Trace(journal, bounds)
        trace.walk()
        assert set(trace.refs.values()) == {root, leaf}


def test_only_original_seal_slots_supply_artifact_roots(tmp_path):
    with stored(tmp_path) as (journal, store, bounds):
        ref = asdict(put(store, b'original plan bytes'))
        lookalike = asdict(put(store, b'ordinary business JSON'))
        with journal.execution_guard('fence') as db:
            # Neither shape nor a self-declared schema authorizes a source row.
            db.execute('INSERT INTO runtime_sources(action_id,document) VALUES (?,?)',
                       ('business', json.dumps(dict(value=lookalike))))
            db.execute('UPDATE runtime_actions SET result=? WHERE action_id=?',
                       (json.dumps(lookalike), 'action'))
        assert list(gc_root_documents(journal, max_document_bytes=65536, bounds=bounds)) == []
        marker = dict(schema='demiflow.dataflow_seal.v3', run_id='run', action_id='action',
            dag_id='a'*64, plan_id='b'*64, graph_digest='c'*64, physical_digest='d'*64,
            plan_revision=1, programs=[], source_refs=[], observation_labels={'business': lookalike},
            **{name: ref for name in ('logical_ref','physical_ref','code_pin_ref','identity_bridge_ref','constants_ref')})
        with journal.execution_guard('fence') as db:
            db.execute('INSERT INTO runtime_sources(action_id,document) VALUES (?,?)',
                       ('action-dataflow-sealed', json.dumps(marker)))
        assert list(gc_root_documents(journal, max_document_bytes=65536, bounds=bounds)) == [
            dict(role='material', reference=ref)] * 5
        with pytest.raises(UnprovenGC, match='decode bound'):
            list(gc_root_documents(journal, max_document_bytes=16, bounds=bounds))
        marker['action_id'] = 'another-action'
        with journal.execution_guard('fence') as db:
            db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?',
                       (json.dumps(marker), 'action-dataflow-sealed'))
        with pytest.raises(UnprovenGC, match='run and action'):
            list(gc_root_documents(journal, max_document_bytes=65536, bounds=bounds))


def test_legacy_state_is_explicit_and_unknown_write_grammar_blocks_gc(tmp_path):
    with stored(tmp_path) as (journal, store, bounds):
        digest = hashlib.sha256(b'{}').hexdigest()
        state = dict(state_id='custom-state', path='state/'+digest+'.json', bytes=2, sha256=digest)
        prepared = dict(state={'custom-state': state}, sinks={})
        with journal.execution_guard('fence') as db:
            db.execute('INSERT INTO runtime_commits(commit_id,action_id,sequence,status,intent,prepared) '
                'VALUES (?,?,?,?,?,?)', ('c'*64, 'action', 1, 'prepared', '{}', json.dumps(prepared)))
        assert list(gc_root_documents(journal, max_document_bytes=65536, bounds=bounds)) == [
            dict(role='prepared_state', reference=state)]
        prepared['sinks']['unknown-target'] = dict(business=asdict(put(store, b'not a root')))
        with journal.execution_guard('fence') as db:
            db.execute('UPDATE runtime_commits SET prepared=?', (json.dumps(prepared),))
        with pytest.raises(UnprovenGC, match='original commit identity'):
            list(gc_root_documents(journal, max_document_bytes=65536, bounds=bounds))


def test_direct_owner_requires_bounded_original_settlement(tmp_path):
    with stored(tmp_path) as (journal, store, bounds):
        ref = put(store, b'original object')
        journal.bind_artifact_owner('fence', ref, owner='direct', operation_id='e'*64)
        assert list(gc_owner_publications(journal, maximum=1)) == [dict(role='material', reference=asdict(ref))]
        with journal.execution_guard('fence') as db:
            db.execute('UPDATE runtime_dataflow_staging SET publication=?', (' ' * 5000 + json.dumps(asdict(ref)),))
        with pytest.raises(UnprovenGC, match='decode bound'):
            list(gc_owner_publications(journal, maximum=1))


def test_write_scope_before_commit_retains_material_and_opaque_command(tmp_path):
    with stored(tmp_path) as (journal, store, bounds):
        material = put(store, b'actual selected input')
        unrelated = put(store, b'business value has no material authority')
        command = put(store, json.dumps({'pretend_ref': asdict(unrelated)}).encode(), 'application/json')
        declaration = dict(schema='demiflow.write.v1', node_id='sink', sink_id='sink',
            request=dict(schema='demiflow.write.v1', scope='batch', manifest=asdict(command)),
            batch=dict(schema='demiflow.write-batch.v1', data_ref=asdict(material)), reference=None)
        journal.bind_commit_scope('fence', 'scope', 'action', declaration)
        assert list(gc_root_documents(journal, max_document_bytes=65536, bounds=bounds)) == [
            dict(role='material', reference=asdict(material)), dict(role='evidence', reference=asdict(command))]


def test_original_write_preparation_and_receipt_are_selected_by_participant(tmp_path):
    with stored(tmp_path) as (journal, store, bounds):
        material = put(store, b'original whole input')
        unrelated = put(store, b'callback metadata is not material')
        declaration = dict(schema='demiflow.write.v1', node_id='node',
            request=dict(schema='demiflow.write.v1', scope='whole', manifest=asdict(material)))
        journal.bind_commit_scope('fence', 'scope', 'action', declaration)
        fact = journal.begin_commit('fence', 'scope', 1,
            dict(position={}, sinks=['sink'], states=[], requires_ack=False))
        commit = fact['commit_id']
        prepared = dict(schema='demiflow.callback-write.v1', run_id='run', action_id='scope',
            commit_id=commit, sink_id='sink', target={}, scope=declaration)
        journal.prepare_commit('fence', commit, dict(state={}, sinks={'sink': prepared}))
        receipt = dict(commit_id=commit, sink_id='sink', status='committed',
            data=dict(written_rows=1, metadata={'pretend_ref': asdict(unrelated)}))
        with journal.execution_guard('fence') as db:
            journal.publish_receipt(db, commit, 'sink', receipt)
        roots = list(gc_root_documents(journal, max_document_bytes=65536, bounds=bounds))
        assert roots == [dict(role='material', reference=asdict(material))] * 2
        with journal.execution_guard('fence') as db:
            db.execute('UPDATE runtime_receipts SET document=?',
                (json.dumps({**receipt, 'sink_id': 'another-sink'}),))
        with pytest.raises(UnprovenGC, match='another original commit or sink'):
            list(gc_root_documents(journal, max_document_bytes=65536, bounds=bounds))
        with journal.execution_guard('fence') as db:
            db.execute('UPDATE runtime_receipts SET document=?', (' ' * 65536 + json.dumps(receipt),))
        with pytest.raises(UnprovenGC, match='bounded original participants'):
            list(gc_root_documents(journal, max_document_bytes=65536, bounds=bounds))


@pytest.mark.parametrize('large_run', [False, True])
def test_unknown_original_sink_preparation_still_blocks_gc(tmp_path, large_run):
    with stored(tmp_path) as (journal, store, bounds):
        if large_run:
            with journal.execution_guard('fence') as db:
                db.execute('UPDATE runtime_actions SET declaration=? WHERE action_id=?',
                    (json.dumps(dict(kind='run', operations=['x' * 100000])), 'action'))
        fact = journal.begin_commit('fence', 'action', 1,
            dict(position={}, sinks=['custom'], states=[], requires_ack=False))
        journal.prepare_commit('fence', fact['commit_id'], dict(state={},
            sinks={'custom': dict(business=asdict(put(store, b'unknown native material')))}))
        with pytest.raises(UnprovenGC, match='registered output material grammar'):
            list(gc_root_documents(journal, max_document_bytes=65536, bounds=bounds))


def test_large_run_projects_actual_prepared_roots_without_decoding_business_plan(tmp_path):
    with stored(tmp_path) as (journal, store, bounds):
        material = put(store, b'original prepared output')
        unrelated = put(store, b'lookalike business reference')
        with journal.execution_guard('fence') as db:
            db.execute('UPDATE runtime_actions SET declaration=? WHERE action_id=?',
                (json.dumps(dict(kind='run', operations=['x' * 100000], arbitrary=asdict(unrelated))), 'action'))
        fact = journal.begin_commit('fence', 'action', 1,
            dict(position={}, sinks=['sink'], states=[], requires_ack=False))
        journal.prepare_commit('fence', fact['commit_id'], dict(state={}, sinks={'sink': dict(
            ref=asdict(material), sink_id='sink', rows=1, bytes=material.size_bytes,
            manifest={'schema':'demiflow.dataflow_sink_manifest.v3'})}))
        assert list(gc_root_documents(journal, max_document_bytes=65536, bounds=bounds)) == [
            dict(role='material', reference=asdict(material))]


def test_bound_external_cache_cap_survives_run_gc_but_unowned_caps_still_block(tmp_path):
    from test_runtime_v3_artifact_accounting import store_fixture, consumed
    from test_runtime_v3_published_gc import put, collect
    from types import SimpleNamespace
    from demiflow.execution.journal.dataflow_authority import bind_private_storage
    from demiflow.execution.journal.run_reader import has_unowned_staging_reservation
    from demiflow.execution.contracts.recovery_contract import identity
    with store_fixture(tmp_path, ceiling=16 * 1024**2) as (run, store, port):
        path = tmp_path / 'external.sqlite'
        authority = SimpleNamespace(_bounds=store._bounds, _journal=run.journal,
            _fence=run.fence, _action=port._action)
        bind_private_storage(authority, (SimpleNamespace(path=str(path)),))
        cap = authority._private_storage_caps[str(path)]
        before = put(store, b'original orphan')
        assert not has_unowned_staging_reservation(run.journal)
        result = collect(store, port)
        assert result['blocked'] is None and result['removed'] == 1
        assert not store.inspect(before) and consumed(run) == cap
        # A similarly named charge with no exact declared path is not exempt.
        run.journal.reserve_budgets(run.fence, 'private-sqlite-' + identity('unknown'),
            {'artifact_staging_bytes': (1, store._bounds.max_spill_bytes)})
        assert has_unowned_staging_reservation(run.journal)
