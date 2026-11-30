"""Original SDK and authenticated work channel jointly enforce D12 controls."""
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import thaw_record_value
from demiflow.execution.contracts.dataflow_codec import worker_rpc_id
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.journal.dataflow_authority import DriverJournalService
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext


def _map(row):
    return {'id': row['id'] + 1}


def _config(tmp_path):
    return ExecutionConfig(workers=2, partitions=2, worker_mode='thread',
                           resource_root=str(tmp_path / 'resources'))


LIMITS = {'timeout_s': 20, 'cancel_grace_s': 3, 'max_row_bytes': 8192, 'max_batch_bytes': 65536}


def _rpc(event, action_id):
    return replace(event, payload=thaw_record_value(event.payload),
        operation_id=worker_rpc_id(run_id=event.run_id, action_id=action_id,
        attempt=event.attempt, fence=event.fence, allocation_id=event.allocation_id,
        boot_id=event.boot_id, work_id=event.work_id, assignment_epoch=event.assignment_epoch,
        kind=event.kind, payload=thaw_record_value(event.payload)))


def test_actual_execution_rpc_rejects_forged_work_and_occurrence_before_grant(tmp_path, monkeypatch):
    real = DriverJournalService.dispatch_execution_control
    checked = []

    def inspect(service, event, *, dispatch):
        if event.kind == 'execution_share_request' and not checked:
            payload = thaw_record_value(event.payload)
            invalid = [replace(event, payload=payload, work_id=identity(['different-work'])),
                       replace(event, payload=payload, assignment_epoch=event.assignment_epoch + 1),
                       replace(event, payload=payload, boot_id='another-boot'),
                       replace(event, payload=payload, fence='another-fence'),
                       replace(event, payload=payload, attempt=event.attempt + 1),
                       replace(event, payload={**payload, 'occurrence_id': identity(['different-node'])})]
            before = dict(service._action.context._execution_shares._grants)
            for forged in invalid:
                # Recompute the full RPC digest: rejection must be original
                # authority/membership, not just a stale payload checksum.
                forged = _rpc(forged, service._action.action_id)
                reply = real(service, forged, dispatch=dispatch)
                assert reply.status == 'error' and reply.error_code == 'FENCED'
                assert service._action.context._execution_shares._grants == before
            checked.append(event.work_id)
        return real(service, event, dispatch=dispatch)

    monkeypatch.setattr(DriverJournalService, 'dispatch_execution_control', inspect)
    with RunContext.start(tmp_path / 'run', execution=_config(tmp_path), limits=LIMITS):
        result = data.range(4).map(_map, concurrency=2, node_concurrency=1).take_all(
            max_rows=4, max_bytes=65536)
    assert sorted(row['id'] for row in result) == [1, 2, 3, 4]
    assert len(checked) == 1


def test_two_sdk_actions_reuse_original_canonical_control_without_new_quota_owner(tmp_path):
    with RunContext.start(tmp_path / 'run', execution=_config(tmp_path), limits=LIMITS) as run:
        ds = data.range(3).map(_map, concurrency=2, node_concurrency=1)
        first = ds.take_all(max_rows=3, max_bytes=65536)
        owner = run._execution_shares
        bindings = dict(run.control_declarations)
        second = ds.take_all(max_rows=3, max_bytes=65536)
        assert run._execution_shares is owner
        assert dict(run.control_declarations) == bindings and len(bindings) == 1
        assert len(owner._actions) == 2
        assert len(owner._declarations) == 1
        assert not owner._grants
    assert sorted(first, key=lambda row: row['id']) == sorted(second, key=lambda row: row['id'])


def test_completed_controlled_action_rebuilds_ids_before_next_action_on_resume(tmp_path):
    class Interrupted(Exception):
        pass

    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path / 'run', execution=_config(tmp_path), limits=LIMITS) as run:
            original = data.range(3).map(_map, concurrency=2, node_concurrency=1)
            expected = original.take_all(max_rows=3, max_bytes=65536)
            original_ids = tuple(run.control_declarations.values())
            ref = run.ref
            raise Interrupted()
    with RunContext.resume(ref, execution=_config(tmp_path)) as resumed:
        rebuilt = data.range(3).map(_map, concurrency=2, node_concurrency=1)
        assert sorted(rebuilt.take_all(max_rows=3, max_bytes=65536), key=lambda row: row['id']) == sorted(
            expected, key=lambda row: row['id'])
        assert tuple(resumed.control_declarations.values()) == original_ids
        assert not resumed._execution_shares._admitted, 'completed output must not create a new Worker'
        assert sorted(rebuilt.take_all(max_rows=3, max_bytes=65536), key=lambda row: row['id']) == sorted(
            expected, key=lambda row: row['id'])

