"""Lost real storage replies retry through original bounded Worker wire reads."""
from dataclasses import replace
import json
import time

import pytest

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from test_operator_checkpoint_storage import worker_store
from test_module_15_kernel_spill import original


@pytest.mark.parametrize('phase', ['begin_staging', 'prepare_staging', 'settle_staging'])
def test_unknown_save_reply_reuses_original_candidate_inode_and_charge(tmp_path, monkeypatch, phase):
    with worker_store(tmp_path) as (execution, ledger, candidate, work, client, store, wire):
        request, lost = wire.request, []
        operation, raw = identity(['candidate-retry', phase]), b'original-result'
        def lose_reply(event, **kwargs):
            reply = request(event, **kwargs)
            if event.kind == 'artifact' and event.payload['kind'] == phase and not lost:
                lost.append(event)
                raise TimeoutError('lost original storage reply')
            return reply
        monkeypatch.setattr(wire, 'request', lose_reply)
        put = lambda body: store.put(iter((body,)), max_bytes=len(raw),
                                     media_type='application/octet-stream', operation_id=operation)
        with pytest.raises(TimeoutError, match='lost original storage reply'):
            put(raw)
        before = ledger.journal.dataflow_staging_owner(ledger.fence, operation)
        charge = ledger.journal.storage_admission_usage()
        assert before is not None
        with pytest.raises(DataflowError, match='another original operator candidate'):
            client.staging_status(operation, bounds=execution._bounds)
        if phase != 'begin_staging':
            with pytest.raises(DataflowError, match='changed original immutable content'):
                put(b'x' * len(raw))
            assert ledger.journal.storage_admission_usage() == charge
        client.close_work()
        reference = put(raw)  # Exact registered capture survives local work close.
        assert put(raw) == reference
        after = ledger.journal.dataflow_staging_owner(ledger.fence, operation)
        assert before[:3] == after[:3] and after[4]
        assert b''.join(store.read(reference, max_bytes=len(raw))) == raw
        with ledger.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_dataflow_staging WHERE reservation_id=?',
                              (operation,)).fetchone() == (1,)
            assert db.execute('SELECT charged FROM runtime_dataflow_settlements WHERE reservation_id=?',
                              (operation,)).fetchone() == (len(raw),)
        assert 'demiflow.runtime_wire.v16' in wire.frames
        assert not client._root._pending and not client._root._capture_pending


def test_usage_read_preserves_work_scope_deadline_and_versioned_wire(tmp_path):
    from demiflow.execution.contracts.kernel_spill import make_kernel_spill_scope
    from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire
    from demiflow.execution.contracts.artifact_read import SCHEMA, PURPOSE_FIELDS
    with worker_store(tmp_path) as (execution, ledger, candidate, work, client, store, wire):
        limits = execution._bounds
        occurrence = candidate['unit']['occurrence_id']
        scope = make_kernel_spill_scope(dict(schema='demiflow.kernel_spill_scope.v1',
            run_id=ledger.run['run_id'], action_id=ledger.action_id,
            plan_id=execution._physical.plan_id, plan_revision=execution._physical.plan_revision,
            allocation_id=client._lease.allocation_id, boot_id=client._lease.boot_id,
            work_id=work.work_id, assignment_epoch=1, stage_id=work.stage_id,
            occurrence_id=occurrence, kernel_spill_bytes=1024), bounds=limits)
        # This actual scalar stage has no sealed kernel spill allowance.
        # An invented scope must not be reported as an authentic zero usage.
        with pytest.raises(DataflowError, match='sealed ceiling'):
            client.kernel_spill_usage(kernel_scope=scope, bounds=limits, deadline=time.monotonic() + 5)
        frames = len(wire.frames)
        with pytest.raises(DataflowError, match='no remaining time'):
            client.kernel_spill_usage(kernel_scope=scope, bounds=limits, deadline=time.monotonic() - 1)
        assert len(wire.frames) == frames
        wrong = {**thaw_json(scope), 'work_id': 'b'*64}
        wrong.pop('scope_id')
        with pytest.raises(DataflowError, match='kernel ownership'):
            client.kernel_spill_usage(kernel_scope=make_kernel_spill_scope(wrong, bounds=limits),
                                      bounds=limits, deadline=time.monotonic() + 5)
        payload = dict(schema=SCHEMA, operation_id=identity('read-version'), kind='staging_status',
            reservation_id=identity('save'), purpose=dict.fromkeys(PURPOSE_FIELDS),
            kernel_scope=None, timeout_ms=1000)
        event = client._event('artifact_read', payload['operation_id'], payload)
        frame = json.loads(encode_wire(event, type_name='WorkerEvent', bounds=limits))
        assert frame['schema'] == 'demiflow.runtime_wire.v16'
        frame['schema'] = 'demiflow.runtime_wire.v15'
        with pytest.raises(DataflowError, match='unsupported wire schema'):
            decode_wire(json.dumps(frame).encode(), type_name='WorkerEvent', bounds=limits)
        with pytest.raises(DataflowError, match='fields'):
            replace(event, payload={**payload, 'arbitrary_method': 'reserve'})


def test_original_cut_capture_keeps_same_staging_read_purpose_after_work_close(tmp_path):
    from test_checkpoint_capture_registration import _register, _scoped
    from test_release_work_authority import _bound_worker
    with _bound_worker(tmp_path) as (_, service, lease, work, client, original):
        registration, _, capture, _ = _register(service, lease, work, size=4096)
        store = _scoped(original, registration, capture)
        try:
            operation = identity('original-cut-same-operation')
            ref = store.put(iter((b'saved',)), max_bytes=5,
                            media_type='application/octet-stream', operation_id=operation)
            client.close_work()
            assert store.put(iter((b'saved',)), max_bytes=5,
                             media_type='application/octet-stream', operation_id=operation) == ref
            assert not client._root._pending
        finally:
            store.close()


def test_worker_wire_reads_real_original_kernel_charge_without_mutation(original):
    from demiflow.execution.contracts.dataflow import ArtifactRef, WorkerLease, WorkerAssignment, SealedExecution, PartitionWork
    from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire
    from demiflow.execution.journal.dataflow_authority import DriverJournalService
    from demiflow.execution.worker.runtime import WorkerJournalClient
    from test_module_15_kernel_spill import begin
    f = original
    action = f.store._journal._action
    action.context.attempt = 1
    ref = ArtifactRef('a'*64, 1, f.store.store_id, 'a'*64, 'application/octet-stream')
    lease = WorkerLease('allocation', 'boot', 'stage', ('p',), 'host', 'endpoint', ref,
                        int(time.time()*1000) + 60000)
    work = PartitionWork('demiflow.partition_work.v1', f.scope['work_id'], 'stage', 'p', (), ())
    service = DriverJournalService(action, store=f.store, bounds=f.bounds)
    class Wire:
        def request(self, event, *, deadline_ms):
            event = decode_wire(encode_wire(event, type_name='WorkerEvent', bounds=f.bounds),
                                type_name='WorkerEvent', bounds=f.bounds)
            reply = service.dispatch(event)
            return decode_wire(encode_wire(reply, type_name='ControlReply', bounds=f.bounds),
                               type_name='ControlReply', bounds=f.bounds)
    try:
        service.register_worker(lease, (f.scope['occurrence_id'],), work=work, assignment_epoch=1)
        f.binding = (*f.binding[:4], service._worker_binding('allocation')['revision'])
        assignment = WorkerAssignment('demiflow.dataflow_assignment.v3', 'run', 'action', 1, 'fence',
            f.physical.plan_id, 1, lease, SealedExecution(ref, ref, (), ref, ref, (), ref),
            f.physical.stages, (), (), (), (), f.bounds)
        root = WorkerJournalClient(transport=Wire(), lease=lease, bounds=f.bounds,
            action_id='action', assignment=assignment)
        root._grant_doc = dict(run_id='run', attempt=1, fence='fence', scope_id='scope',
                               controller_epoch=1, plan_revision=1)
        client = root.bind_work(work, assignment_epoch=1)
        query = lambda: client.kernel_spill_usage(kernel_scope=f.scope, bounds=f.bounds,
                                                  deadline=time.monotonic()+5)
        assert query()['charged_bytes'] == 0
        begin(f, 'original-input-spill', 60)
        before = f.journal.storage_admission_usage()
        result = query()
        assert result['charged_bytes'] == result['staging_bytes'] == result['unknown_bytes'] == 60
        assert query() == result and f.journal.storage_admission_usage() == before
        client.close_work()
    finally:
        service.close(deadline_ms=1000)
