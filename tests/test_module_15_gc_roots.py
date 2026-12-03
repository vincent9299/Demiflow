"""GC follows declared original authority, never lookalike business values."""
from dataclasses import asdict
import hashlib
import json

import pytest

from demiflow.execution.contracts.errors import UnprovenGC
from demiflow.execution.journal.run_reader import gc_owner_publications, gc_root_documents
from test_module_15_typed_closures import stored, put, hold, release


def test_evidence_dependency_survives_without_promoting_its_members(tmp_path):
    with stored(tmp_path) as (journal, store, bounds):
        leaf = put(store, b'material is independently reclaimable')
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
        assert list(gc_root_documents(journal, max_document_bytes=65536)) == []
        marker = dict(schema='demiflow.dataflow_seal.v3', run_id='run', action_id='action',
            dag_id='a'*64, plan_id='b'*64, graph_digest='c'*64, physical_digest='d'*64,
            plan_revision=1, programs=[], source_refs=[], observation_labels={'business': lookalike},
            **{name: ref for name in ('logical_ref','physical_ref','code_pin_ref','identity_bridge_ref','constants_ref')})
        with journal.execution_guard('fence') as db:
            db.execute('INSERT INTO runtime_sources(action_id,document) VALUES (?,?)',
                       ('action-dataflow-sealed', json.dumps(marker)))
        assert list(gc_root_documents(journal, max_document_bytes=65536)) == [
            dict(role='material', reference=ref)] * 5
        with pytest.raises(UnprovenGC, match='decode bound'):
            list(gc_root_documents(journal, max_document_bytes=16))
        marker['action_id'] = 'another-action'
        with journal.execution_guard('fence') as db:
            db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?',
                       (json.dumps(marker), 'action-dataflow-sealed'))
        with pytest.raises(UnprovenGC, match='run and action'):
            list(gc_root_documents(journal, max_document_bytes=65536))


def test_legacy_state_is_explicit_and_unknown_write_grammar_blocks_gc(tmp_path):
    with stored(tmp_path) as (journal, store, bounds):
        digest = hashlib.sha256(b'{}').hexdigest()
        state = dict(state_id='custom-state', path='state/'+digest+'.json', bytes=2, sha256=digest)
        prepared = dict(state={'custom-state': state}, sinks={})
        with journal.execution_guard('fence') as db:
            db.execute('INSERT INTO runtime_commits(commit_id,action_id,sequence,status,intent,prepared) '
                'VALUES (?,?,?,?,?,?)', ('c'*64, 'action', 1, 'prepared', '{}', json.dumps(prepared)))
        assert list(gc_root_documents(journal, max_document_bytes=65536)) == [
            dict(role='prepared_state', reference=state)]
        prepared['sinks']['unknown-target'] = dict(business=asdict(put(store, b'not a root')))
        with journal.execution_guard('fence') as db:
            db.execute('UPDATE runtime_commits SET prepared=?', (json.dumps(prepared),))
        with pytest.raises(UnprovenGC, match='outputs semantic projection'):
            list(gc_root_documents(journal, max_document_bytes=65536))


def test_direct_owner_requires_bounded_original_settlement(tmp_path):
    with stored(tmp_path) as (journal, store, bounds):
        ref = put(store, b'original object')
        journal.bind_artifact_owner('fence', ref, owner='direct', operation_id='e'*64)
        assert list(gc_owner_publications(journal, maximum=1)) == [dict(role='material', reference=asdict(ref))]
        with journal.execution_guard('fence') as db:
            db.execute('UPDATE runtime_dataflow_staging SET publication=?', (' ' * 5000 + json.dumps(asdict(ref)),))
        with pytest.raises(UnprovenGC, match='decode bound'):
            list(gc_owner_publications(journal, maximum=1))
