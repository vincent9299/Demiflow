"""Whole producer cleanup requires real exit and preserves independent custody."""
import json
import time

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.run_state import RunResourceState
from demiflow.execution.journal import chunk_custody
from demiflow.resources.capacity import LocalCapacityPool
from demiflow.resources.contracts import ResourceScope
from demiflow.resources.local import LocalResourceProvider
from demiflow.resources.manager import ResourceManager, ManagerBounds
from demiflow.resources.process_unit import ManagedProcessUnit
from test_release_work_authority import _bound_worker, _completion_ref
from test_u2_resources_local import context, plan_payload, sleep_argv, reconcile


@pytest.mark.parametrize('incomplete', [True, False])
def test_original_exit_retires_whole_producer_without_refund_or_receiver_release(tmp_path, monkeypatch, incomplete):
    with _bound_worker(tmp_path) as (root, service, lease, work, view, store):
        run = service._action.context
        provider = LocalResourceProvider(
            LocalCapacityPool(tmp_path/'pool', capacity={'cpu_millis':1000, 'memory_bytes':1024**2}),
            ManagedProcessUnit(tmp_path/'units'))
        resources = RunResourceState(run.journal, claim_lease_ms=1)
        manager = ResourceManager(provider, resources, bounds=ManagerBounds(claim_lease_ms=1))
        resources.open_scope(run.fence, ResourceScope('scope-1', run.ref.run_id,
            {'provider':'local'}, run.fence, {'cpu_millis':1000,'memory_bytes':1024**2,'max_workers':1}))
        try:
            manager.apply(context(run,'start',0), plan_payload('scope-1', [lease.allocation_id], sleep_argv(30), cpu=1, mem=1024))
            reconcile(manager, run)
            assert manager.get('scope-1')['allocations'][0]['phase'] == 'RUNNING'
            complete = chunk_custody.complete
            def interrupted(*args, **kwargs):
                if kwargs.get('seal', True) and kwargs.get('origin') is not None:
                    raise OSError('interrupted producer registration')
                return complete(*args, **kwargs)
            if incomplete:
                with monkeypatch.context() as fault:
                    # A real two-object closure exceeds this one-object page.
                    # Small fresh/reused closures now roll back as a whole.
                    from demiflow.execution.journal import artifact_closures
                    buffer = store.put(iter((b'original buffer',)), max_bytes=15,
                        media_type='application/octet-stream')
                    fault.setattr(artifact_closures, 'PAGE', 1)
                    fault.setattr(chunk_custody, 'complete', interrupted)
                    with pytest.raises(DataflowError, match='typed closure'):
                        _completion_ref(store, service, lease, work, 3, buffers=(buffer,))
                with run.journal._connection() as db:
                    raw, owner = db.execute('SELECT root_document,owner FROM runtime_artifact_closures '
                        'WHERE worker_origin IS NOT NULL').fetchone()
                ref = ArtifactRef(**json.loads(raw))
            else:
                ref, owner = _completion_ref(store, service, lease, work, 3)
                assert root.retain_closure(ref, owner='receiver').present
            body = b''.join(root.read(ref, max_bytes=ref.size_bytes))
            before = run.journal.storage_usage()
            def cleanup(action=service._action.action_id, deadline=None, holder=None):
                return run.journal.cleanup_exited_worker_closures(run.fence, action,
                    bounds=root._bounds, deadline=time.monotonic()+10 if deadline is None else deadline,
                    holder=holder)
            with pytest.raises(DataflowError, match='physical exit'):
                cleanup()
            with pytest.raises(DataflowError, match='deadline'):
                cleanup(deadline=time.monotonic()-1)
            cleanup(action='different-action')
            cleanup(holder=(lease.allocation_id, 'another-boot'))
            with run.journal._connection() as db:
                assert db.execute('SELECT status FROM runtime_artifact_closures WHERE owner=?', (owner,)).fetchone() == (
                    'registering' if incomplete else 'complete',)
            manager.close(context(run,'stop',1), {'mode':'DRAINED','engine_receipt_ref':'original-closed',
                'terminate_deadline_ms':3000,'reason':'producer exited'})
            reconcile(manager, run)
            cleanup(holder=(lease.allocation_id, lease.boot_id))
            cleanup()  # Original retirement is idempotent.
            with run.journal._connection() as db:
                assert db.execute('SELECT status,closure_state FROM runtime_artifact_closures WHERE owner=?', (owner,)).fetchone() == (
                    'released', 'retired' if incomplete else 'live')
                assert db.execute('SELECT count(*) FROM artifact_owner WHERE owner=?', (owner,)).fetchone() == (0,)
                if not incomplete:
                    assert db.execute("SELECT status FROM runtime_artifact_closures WHERE owner='receiver'").fetchone() == ('complete',)
            assert b''.join(root.read(ref, max_bytes=ref.size_bytes)) == body
            assert run.journal.storage_usage() == before
        finally:
            for process in list(provider._spawned.values()):
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)
