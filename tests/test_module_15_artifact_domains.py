"""Original host facts retain challenges without inventing deletion authority."""
from dataclasses import asdict
import json
import time

import pytest

from demiflow.execution.contracts.dataflow import HostDescriptor
from demiflow.execution.contracts.dataflow_codec import encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import UnprovenGC
from demiflow.execution.journal.artifact_domains import key, SCHEMA
from demiflow.execution.journal.run_reader import gc_root_documents
from test_module_15_typed_closures import stored, put


def observed(journal, store, bounds):
    from demiflow.execution.hosts.configuration import verify_host_domain
    challenge = put(store, bytes(range(32)))
    assert challenge.size_bytes == 32
    host = HostDescriptor('local', 'local', 'actual-test-runtime', (store.store_id,), {}, ())
    proof = verify_host_domain(host, store=store, challenge=challenge, bounds=bounds,
                               deadline=time.monotonic() + 5)
    # The real read proof alone must not acquire online deletion capability.
    assert proof.durable and not proof.online_reclamation
    fact = dict(schema=SCHEMA, action_id='action', store_id=store.store_id, host_id='local',
                challenge_ref=asdict(challenge), proof=json.loads(encode_wire(proof, type_name='DomainProof', bounds=bounds)))
    source = key('action', store.store_id, 'local')
    journal.bind_source('fence', source, fact)
    return source, fact


def test_exact_original_domain_fact_is_readonly_and_keeps_its_challenge(tmp_path):
    with stored(tmp_path) as (journal, store, bounds):
        _, fact = observed(journal, store, bounds)
        before = journal.path.read_bytes()
        assert journal.artifact_domain_proof(store_id=store.store_id, host_id='local',
            action_id='action', max_bytes=65536) == fact
        assert list(gc_root_documents(journal, max_document_bytes=65536, bounds=bounds)) == [
            dict(role='material', reference=fact['challenge_ref'])]
        assert journal.path.read_bytes() == before
        with pytest.raises(UnprovenGC, match='no recorded'):
            journal.artifact_domain_proof(store_id=store.store_id, host_id='another-host',
                action_id='action', max_bytes=65536)
        with pytest.raises(UnprovenGC, match='original allocation scope'):
            journal.artifact_domain_proof(store_id=store.store_id, host_id='local',
                allocation_scope_id='missing-scope', max_bytes=65536)
        with pytest.raises(DataflowError, match='exactly one'):
            journal.artifact_domain_proof(store_id=store.store_id, host_id='local',
                action_id='action', allocation_scope_id='scope', max_bytes=65536)


def test_domain_fact_rejects_oversize_and_foreign_original_identity(tmp_path):
    with stored(tmp_path) as (journal, store, bounds):
        source, fact = observed(journal, store, bounds)
        with pytest.raises(UnprovenGC, match='bounded read'):
            journal.artifact_domain_proof(store_id=store.store_id, host_id='local',
                action_id='action', max_bytes=16)
        other = {**fact, 'host_id': 'another-host'}
        with journal.execution_guard('fence') as db:
            db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?', (json.dumps(other), source))
        with pytest.raises(UnprovenGC, match='original source identity'):
            journal.artifact_domain_proof(store_id=store.store_id, host_id='local',
                action_id='action', max_bytes=65536)
        with pytest.raises(UnprovenGC, match='original source identity'):
            list(gc_root_documents(journal, max_document_bytes=65536, bounds=bounds))


def test_scope_lookup_returns_only_its_original_bounded_action(tmp_path):
    with stored(tmp_path) as (journal, store, bounds):
        with journal.execution_guard('fence') as db:
            db.execute("INSERT INTO runtime_artifact_scopes VALUES ('scope','action','domain',0,0,'{}',"
                "'physical','capability',0,0,1000,'closed',1,NULL)")
        before = journal.path.read_bytes()
        assert journal.artifact_scope_action('scope') == 'action'
        assert journal.path.read_bytes() == before
        # Locating the sealed action does not invent an unrecorded host proof.
        with pytest.raises(UnprovenGC, match='no recorded'):
            journal.artifact_domain_proof(store_id=store.store_id, host_id='local',
                allocation_scope_id='scope', max_bytes=65536)
        with journal.execution_guard('fence') as db:
            db.execute("UPDATE runtime_artifact_scopes SET action_id='missing-action'")
        with pytest.raises(UnprovenGC, match='allocation scope and action'):
            journal.artifact_scope_action('scope')
