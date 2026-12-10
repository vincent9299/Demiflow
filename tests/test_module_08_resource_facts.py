"""Borrowed transactions retain atomicity, bounded reads and exact resource identity."""
from dataclasses import replace
import json
import sqlite3
from types import SimpleNamespace

import pytest

from demiflow.resources.contracts import ResourceError
from demiflow.execution.hosts.run_state import RunResourceState as State
from test_module_08_host_resources import _stop_endpoint
from demiflow.execution.hosts.endpoints import _EndpointBase


@pytest.fixture
def facts():
    db = sqlite3.connect(':memory:')
    db.execute('CREATE TABLE resource_scopes (scope_id TEXT PRIMARY KEY,run_id,document,state)')
    db.execute('CREATE TABLE resource_allocations (allocation_id TEXT PRIMARY KEY,scope_id,phase,cleanup,document)')
    scope = dict(scope_id='scope', run_id='run', authority_ref='fence',
                 provider_binding={'provider':'local'}, budget={'cpu_millis':1000,'memory_bytes':4096})
    obs = dict(allocation_id='a', phase='RUNNING', observation='FRESH', cleanup='NONE',
               observed_at_ms=1, observation_revision=1, provider_uid='provider', boot_id='boot')
    db.execute('INSERT INTO resource_scopes VALUES (?,?,?,?)', ('scope','run',json.dumps(scope),'OPEN'))
    db.execute('INSERT INTO resource_allocations VALUES (?,?,?,?,?)', ('a','scope','RUNNING','NONE',json.dumps(obs)))
    db.commit()
    bounds = _stop_endpoint(_EndpointBase, 'a', None)._services.bounds
    try:
        yield db, obs, bounds
    finally:
        db.close()


def test_resource_fact_open_scope_can_have_confirmed_worker_and_no_mutable_view(facts):
    db, obs, bounds = facts
    db.execute('BEGIN')
    fact = State.read_worker_resource_fact(db, allocation_id='a', bounds=bounds)
    assert fact['running'] and fact['scope_open'] and not fact['cleanup_confirmed']
    with pytest.raises(TypeError):
        fact['running'] = False
    obs.update(phase='TERMINATED', cleanup='CONFIRMED', evidence_ref='original-exit')
    db.execute('UPDATE resource_allocations SET phase=?,cleanup=?,document=?',
               ('TERMINATED','CONFIRMED',json.dumps(obs)))
    fact = State.read_worker_resource_fact(db, allocation_id='a', bounds=bounds)
    assert fact['scope_open'] and fact['cleanup_confirmed'] and not fact['running']
    assert fact['exit_evidence_ref'] == 'original-exit'
    State.require_gc_resource_cleanup(db)
    obs['evidence_ref'] = 'never-spawned:original'
    db.execute('UPDATE resource_allocations SET document=?', (json.dumps(obs),))
    assert State.read_worker_resource_fact(db, allocation_id='a', bounds=bounds)['exit_evidence_ref'] is None
    assert db.in_transaction
    db.rollback()
    assert State.read_worker_resource_fact(db, allocation_id='a', bounds=bounds)['running']


@pytest.mark.parametrize('corruption', ['missing_scope','scope_identity','observation_identity','phase','json','blob'])
def test_corrupt_fact_never_looks_absent(facts, corruption):
    db, obs, bounds = facts
    if corruption == 'missing_scope':
        db.execute('DELETE FROM resource_scopes')
    elif corruption == 'scope_identity':
        db.execute("UPDATE resource_scopes SET run_id='foreign'")
    elif corruption == 'observation_identity':
        obs['allocation_id']='foreign'
        db.execute('UPDATE resource_allocations SET document=?', (json.dumps(obs),))
    elif corruption == 'phase':
        db.execute("UPDATE resource_allocations SET phase='TERMINATED'")
    else:
        db.execute('UPDATE resource_allocations SET document=?', ('{' if corruption=='json' else b'{}',))
    with pytest.raises(ResourceError) as caught:
        State.read_worker_resource_fact(db, allocation_id='a', bounds=bounds)
    assert caught.value.code == 'ARTIFACT_MISMATCH'
    assert State.read_worker_resource_fact(db, allocation_id='missing', bounds=bounds) is None


def test_oversize_original_body_is_rejected_before_sql_fetch_or_json_decode(facts, monkeypatch):
    db, _, bounds = facts
    db.execute('UPDATE resource_allocations SET document=?', (' ' * 70000,))
    statements=[]
    db.set_trace_callback(statements.append)
    monkeypatch.setattr('demiflow.execution.hosts.resource_facts.json.loads', lambda *_: pytest.fail('decoded oversized body'))
    with pytest.raises(ResourceError) as caught:
        State.read_worker_resource_fact(db, allocation_id='a', bounds=bounds)
    assert caught.value.code == 'QUOTA_EXCEEDED'
    assert not any('substr' in sql for sql in statements)


def test_sender_column_insert_count_and_conflict_share_original_transaction(facts):
    db, _, bounds = facts
    db.execute('CREATE TABLE owner_count (count INTEGER)')
    db.execute('INSERT INTO owner_count VALUES (0)')
    db.commit()
    with pytest.raises(RuntimeError):
        with db:
            db.execute('BEGIN')
            assert State.bind_request_sender_fact(db, allocation_id='a', document='{"sender":"one"}', bounds=bounds)
            db.execute('UPDATE owner_count SET count=count+1')
            assert not State.bind_request_sender_fact(db, allocation_id='a', document='{"sender":"one"}', bounds=bounds)
            raise RuntimeError('original transaction aborted')
    assert db.execute('SELECT count FROM owner_count').fetchone() == (0,)
    assert not State.request_sender_facts_page(db, bounds=bounds)['available']
    with db:
        db.execute('BEGIN')
        assert State.bind_request_sender_fact(db, allocation_id='a', document='{"sender":"one"}', bounds=bounds)
        db.execute('UPDATE owner_count SET count=count+1')
        with pytest.raises(ResourceError) as caught:
            State.bind_request_sender_fact(db, allocation_id='a', document='{"sender":"two"}', bounds=bounds)
        assert caught.value.code == 'FENCED'
    assert db.execute('SELECT count FROM owner_count').fetchone() == (1,)
    page = State.request_sender_facts_page(db, limit=1, bounds=bounds)
    assert page['available'] and page['next_after']=='a' and len(page['items'])==1
    assert page['items'][0]['document']=='{"sender":"one"}'
    end = State.request_sender_facts_page(db, after=page['next_after'], bounds=bounds)
    assert end['available'] and end['items']==() and end['next_after'] is None


def test_sender_page_distinguishes_encoded_limit_from_retained_heap(facts):
    db, _, bounds = facts
    db.execute('BEGIN')
    raw = json.dumps({'sender': 'x' * 600})
    State.bind_request_sender_fact(db, allocation_id='a', document=raw, bounds=bounds)
    db.execute("INSERT INTO resource_allocations SELECT 'b',scope_id,phase,cleanup,document,request_sender "
               "FROM resource_allocations WHERE allocation_id='a'")
    small = replace(bounds, max_control_bytes=1024, max_state_bytes=1024, max_resident_bytes=128 * 1024)
    page = State.request_sender_facts_page(db, limit=1, bounds=small)
    assert page['next_after'] == 'a' and page['items'][0]['document'] == raw
    assert State.request_sender_facts_page(db, after='a', limit=1, bounds=small)['next_after'] == 'b'
    with pytest.raises(ResourceError, match='control budget'):
        State.request_sender_facts_page(db, limit=2, bounds=small)
    with pytest.raises(ResourceError):
        State.request_sender_facts_page(db, limit=1, bounds=replace(small, max_resident_bytes=4096))


def test_sender_page_never_skips_bad_rows_or_expands_original_budget(facts):
    db, _, bounds = facts
    db.execute('BEGIN')
    State.bind_request_sender_fact(db, allocation_id='a', document='x'*4000, bounds=bounds)
    for limit in (False,0,33):
        with pytest.raises(ResourceError):
            State.request_sender_facts_page(db, limit=limit, bounds=bounds)
    with pytest.raises(ResourceError) as caught:
        State.request_sender_facts_page(db, bounds=replace(bounds,max_resident_bytes=1024))
    assert caught.value.code=='QUOTA_EXCEEDED'
    db.execute('UPDATE resource_allocations SET request_sender=?', ('x'*4097,))
    with pytest.raises(ResourceError) as caught:
        State.request_sender_facts_page(db, bounds=bounds)
    assert caught.value.code=='QUOTA_EXCEEDED'


def test_gc_gate_distinguishes_unused_namespace_from_damaged_or_pending(facts):
    db, _, _ = facts
    with pytest.raises(ResourceError) as caught:
        State.require_gc_resource_cleanup(db)
    assert caught.value.code=='CLEANUP_UNCONFIRMED'
    db.execute('DROP TABLE resource_scopes')
    with pytest.raises(ResourceError):
        State.require_gc_resource_cleanup(db)
    db.execute('DROP TABLE resource_allocations')
    assert State.require_gc_resource_cleanup(db) is None


def test_runtime_revision_comes_from_original_owner_not_candidate_hosts():
    owner=('run',1,'fence')
    journal=SimpleNamespace(resource_owner=lambda: owner,
        recovery_identity=lambda: dict(run_id='run',platform_revision='original-revision'))
    state=State(journal)
    assert state.runtime_revision()=='original-revision'
    for bad in (None,{},dict(run_id='foreign',platform_revision='revision'),dict(run_id='run',platform_revision='')):
        journal.recovery_identity=lambda: bad
        with pytest.raises(ResourceError) as caught:
            state.runtime_revision()
        assert caught.value.code=='FENCED'
