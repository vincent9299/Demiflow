"""Physical collector custody must agree with the original fenced GC transaction."""
from contextlib import contextmanager
import json
import time

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.storage import gc
from demiflow.execution.storage.lease import collector_domain, object_lease_proof
from test_module_14_online_collection import original_closed_scope, release_receivers


@contextmanager
def held_candidate(tmp_path, monkeypatch):
    with original_closed_scope(tmp_path, monkeypatch) as (execution, scope, receivers):
        item = release_receivers(execution, scope, receivers)[0]
        run = execution._action.context
        target = run.journal.directory / '.dataflow-store' / item['store_id'] / 'objects' / item['digest']
        with collector_domain(run.journal, store_id=item['store_id'], bounds=execution._bounds,
                deadline=time.monotonic() + 5, allocation_scope_id=scope) as (view, binding, host):
            with view.file_slots(1), gc._chunk_object(run.journal, item, path=target, binding=binding) as lease:
                proof = object_lease_proof(lease, binding=binding, creator_host=host)
                yield run, item, lease, proof


def prepare(run, item, inode, proof):
    return run.journal.prepare_dataflow_gc(run.fence, store_id=item['store_id'], digest=item['digest'],
        size=item['bytes'], charge_id=item['charge_id'], inode=inode, mode='chunk_object',
        allocation_scope_id=item['allocation_scope_id'], root_revision=item['root_revision'], physical_proof=proof)


def test_prepare_replay_keeps_original_global_object_identity_not_local_device(tmp_path, monkeypatch):
    with held_candidate(tmp_path, monkeypatch) as (run, item, lease, proof):
        before = run.journal.storage_usage()
        original = prepare(run, item, lease.inode, proof)
        assert prepare(run, item, (lease.inode[0] + 1, lease.inode[1]), proof) == original
        pending, = run.journal.dataflow_gc_intents(mode='chunk_object')
        assert (pending['device'], pending['inode']) == lease.inode
        assert pending['allocation_scope_id'] == item['allocation_scope_id']
        assert run.journal.storage_usage() == before
        with pytest.raises(DataflowError, match='authenticated provider'):
            prepare(run, item, lease.inode, dict(proof, creator_host='foreign'))


@pytest.mark.parametrize('changed', ('domain_fact', 'oversize_binding'))
def test_transaction_rechecks_original_fact_before_tombstone_or_refund(tmp_path, monkeypatch, changed):
    with held_candidate(tmp_path, monkeypatch) as (run, item, lease, proof):
        before = run.journal.storage_usage()
        if changed == 'domain_fact':
            action_id = run.journal.artifact_scope_action(item['allocation_scope_id'])
            source = identity(['artifact-domain-proof-v1', action_id, item['store_id'], proof['creator_host']])
        else:
            source = identity(['artifact-reclamation-binding-v1', item['store_id']])
        with run.journal.execution_guard(run.fence) as db:
            old, = db.execute('SELECT document FROM runtime_sources WHERE action_id=?', (source,)).fetchone()
            if changed == 'domain_fact':
                value = json.loads(old)
                value['proof']['payload']['namespace_digest'] = 'f' * 64
                bad = json.dumps(value)
            else:
                bad = 'x' * 65537
            db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?', (bad, source))
        try:
            message = 'original transaction fact' if changed == 'domain_fact' else 'bounded original reclamation'
            with pytest.raises(DataflowError, match=message):
                prepare(run, item, lease.inode, proof)
            assert not run.journal.pending_dataflow_gc(mode='chunk_object')
            assert run.journal.storage_usage() == before
        finally:
            with run.journal.execution_guard(run.fence) as db:
                db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?', (old, source))
