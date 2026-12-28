"""Original 03/07 source credit rotation, distinct from SDK activation."""
from dataclasses import replace
from contextlib import contextmanager
from types import SimpleNamespace
import time

import pytest
from demiflow.execution.contracts.operator_checkpoint_control import decode_operator_checkpoint_request

from demiflow.execution.action_driver.operator_sources import acknowledge_credit_send, source_credits
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.execution_shares import decode_source_window_grant
from demiflow.execution.contracts.operator_source import decode_operator_source_credits
from test_module_07_source_window import assigned, state, seal, ack


def test_capture_rotates_only_its_original_source_and_uncertain_send_reuses_grant():
    authority = state(rows=8, size=4_000_000)
    _, _, _, work, prefix = assigned(authority, independent=True)
    _, physical, _ = authority._actions[prefix[0]]
    held = []
    driver = SimpleNamespace(_physical=physical, _bounds=authority._bounds,
        _source_window_authority=lambda: authority, _source_window_binding=lambda endpoint: prefix,
        _works={work.work_id: work}, _source_windows={},
        _control_residency=SimpleNamespace(reserve_retained=held.append))
    first = source_credits(driver, None, source_count=2, resend=True)
    assert len(first['units']) == 2 and held
    assert source_credits(driver, None, source_count=2, resend=False) == first
    acknowledge_credit_send(driver, None, first)
    assert not source_credits(driver, None, source_count=2, resend=False)['units']
    item = first['units'][0]
    binding = (*prefix, item['occurrence_id'], item['split_id'])
    grant = decode_source_window_grant(item['grant'], bounds=authority._bounds)
    before = authority.source_window_state(binding)
    assert not before['stopped'] and before['grant'] == grant
    with pytest.raises(DataflowError, match='original grant limits'):
        authority.seal_source_window(binding, grant_id=grant.grant_id,
            consumed_rows=1, consumed_bytes=10, grant=replace(grant, bytes=grant.bytes + 1))
    seal(authority, binding, grant)
    second = source_credits(driver, None, source_count=2, resend=False)
    assert len(second['units']) == 1 and second['units'][0]['grant']['grant_id'] == '2'
    assert authority._source_works[binding].grants[1].usage == (1, 10)
    assert len(authority._source_works[binding].grants) == 2  # No refund on captured.
    acknowledge_credit_send(driver, None, second)
    ack(authority, binding, grant)
    assert len(authority._source_works[binding].grants) == 1
    assert not source_credits(driver, None, source_count=2, resend=False)['units']
    changed = thaw_json(decode_operator_source_credits(first, bounds=authority._bounds))
    changed['units'].append(changed['units'][0])
    with pytest.raises(DataflowError, match='repeat'):
        decode_operator_source_credits(changed, bounds=authority._bounds)
    from demiflow.execution.contracts.execution_shares import SourceWindowUsage, ShareWait
    current_grant = decode_source_window_grant(second['units'][0]['grant'], bounds=authority._bounds)
    authority.seal_source_unit(binding, (SourceWindowUsage(current_grant, 0, 0),), reading_finished=True)
    assert authority.source_window_state(binding)['reading_finished']
    assert isinstance(authority.lease_source_window(binding, operation_id=3,
        desired_rows=1, desired_bytes=100), ShareWait)
    assert not source_credits(driver, None, source_count=2, resend=False)['units']
    assert list(authority._source_works[binding].grants) == [2]  # EOF still confirms nothing.


def test_original_channel_rotates_before_saved_reply_and_refunds_only_after_real_confirmation(tmp_path):
    from dataclasses import asdict
    from demiflow.execution.checkpoint.operator_control import OperatorCheckpointControl
    from demiflow.execution.contracts.dataflow import ControlReply
    from demiflow.execution.contracts.execution_shares import SourceWindowUsage, encode_source_window_usage
    from demiflow.execution.contracts.operator_checkpoint import MANIFEST_MEDIA, encode_operator_manifest
    from demiflow.execution.contracts.operator_runtime import SCHEMA as RUNTIME_SCHEMA, MEDIA
    from demiflow.execution.contracts.recovery_contract import document
    from demiflow.execution.scheduler.execution_shares import ExecutionShareState
    from demiflow.execution.worker.mailbox import ControlMailbox
    from demiflow.execution.worker.operator_checkpoint_channel import OperatorCheckpointChannel
    from test_operator_checkpoint_control import make_event
    from test_operator_checkpoint_journal import cursor, output, saved_value
    from test_operator_checkpoint_spec import specification
    from test_operator_checkpoint_storage import worker_store

    with worker_store(tmp_path, kind='source') as (execution, ledger, candidate, work, _, store, _):
        bounds, origin, unit = execution._bounds, candidate['origin'], candidate['unit']
        # Explicit provider-port projection. Existing SDK fixture still uses
        # its old physical seal; no new-protocol launch is asserted here.
        physical = replace(execution._physical, operator_checkpoint=specification(execution))
        authority = ExecutionShareState(run_id=unit['run_id'], fence=origin['fence'],
            quota_epoch=origin['attempt'], node_groups={}, bounds=bounds,
            source_window=dict(rows=4, bytes=4 * bounds.max_row_bytes, byte_mode='hard', headroom_bytes=0))
        authority.register_action(unit['action_id'], execution._graph, physical)
        cohort = authority._stage_cohorts.get((unit['action_id'], work.stage_id))
        authority._admit_work(unit['action_id'], origin['allocation_id'], origin['boot_id'],
            () if cohort is None else (cohort,), work=work, assignment_epoch=origin['assignment_epoch'])
        binding = (unit['action_id'], origin['allocation_id'], origin['boot_id'], work.work_id,
            origin['assignment_epoch'], unit['occurrence_id'], unit['scope_id'])
        grant = authority.lease_source_window(binding, operation_id=1, desired_rows=1,
                                              desired_bytes=bounds.max_row_bytes)
        usage = encode_source_window_usage((SourceWindowUsage(grant, 1, 10),), bounds=bounds)
        deadline = time.monotonic() + 10
        control = OperatorCheckpointControl(execution._action, ledger=ledger, store=execution._store,
            workspace_bytes=1 << 20, deadline=deadline, source_windows=authority)
        mailbox = ControlMailbox(bounds=bounds, check_stop=lambda: None)
        channel = OperatorCheckpointChannel(mailbox=mailbox, bounds=bounds, work=work, deadline=deadline,
            make_event=lambda **kwargs: make_event(candidate, **kwargs))
        confirmed = []
        channel.bind(SimpleNamespace(bounds=bounds, deadline=deadline, wake=lambda: None,
            registered=lambda value: True, confirm=lambda value: confirmed.append(value) or True))
        @contextmanager
        def workspace(size):
            hold = execution._services.journal_service._control_budget.acquire(('source-provider-test',), size)
            assert hold is not None
            try:
                yield size
            finally:
                hold.release()
        def reply(event):
            decoded = decode_operator_checkpoint_request(thaw_json(event.payload), bounds=control.bounds)
            payload = control.dispatch(decoded, workspace=workspace)
            mailbox.deliver(ControlReply(event.operation_id, 'ok', payload, None, None))
            channel.poll()
        try:
            channel.register(candidate)
            event, = mailbox.drain(max_events=1)
            reply(event)
            channel.captured(candidate, usage)
            channel.poll()
            captured, = mailbox.drain(max_events=1)
            assert captured.payload['phase'] == 'captured'
            emitted, _, _, _ = output(execution, candidate, [0])
            runtime = dict(schema=RUNTIME_SCHEMA, output_positions={emitted['stream']['output_port']: 1},
                metrics=dict(rows_input=0, rows_output=1), finished=False, source_window_usage=usage,
                closed_inputs=[], closed_outputs=[], emitted_eoi=[], finished_ports=[], input_eoi=[], input_drained=[])
            raw = document(runtime)
            runtime_ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=MEDIA)
            value = saved_value(candidate, outputs=[emitted], cursor=cursor(candidate, 1),
                                states={'runtime': asdict(runtime_ref)})
            raw = encode_operator_manifest(value, bounds=bounds)
            manifest = store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
            channel.saved(candidate, manifest)  # Save finishes while captured reply is still in flight.
            assert not mailbox.drain(max_events=1)
            assert authority._source_works[binding].grants[1].usage is None
            reply(captured)
            assert authority._source_works[binding].grants[1].usage == (1, 10)
            next_grant = authority.lease_source_window(binding, operation_id=2, desired_rows=1,
                                                      desired_bytes=bounds.max_row_bytes)
            assert next_grant.grant_id == '2' and len(authority._source_works[binding].grants) == 2
            channel.poll()
            event, = mailbox.drain(max_events=1)
            assert event.payload['phase'] == 'saved'
            reply(event)
            # A ready source now confirms in the same original saved RPC.
            # No extra confirm message or grant refund before that durable
            # confirmation is needed; dependent kernels still return waiting.
            channel.poll()
            assert not mailbox.drain(max_events=1)
            assert confirmed == [candidate] and not channel.pending
            assert list(authority._source_works[binding].grants) == [2]
        finally:
            mailbox.close()


def test_quiet_source_hint_never_bypasses_original_credit_or_stop():
    from demiflow.execution.action_driver.operator_sources import resume_quiet_source
    authority = state(rows=2, size=2_000_000)
    _, _, lease, work, prefix = assigned(authority, independent=True)
    _, physical, _ = authority._actions[prefix[0]]
    allocation = lease.allocation_id
    endpoint = SimpleNamespace(worker_identity=(allocation, lease.boot_id),
        logical_worker_identity=(None, (work.work_id, prefix[-1])))
    sent = []
    driver = SimpleNamespace(_physical=physical, _bounds=authority._bounds,
        _source_window_authority=lambda: authority, _source_window_binding=lambda endpoint: prefix,
        _works={work.work_id: work}, _source_windows={},
        _control_residency=SimpleNamespace(reserve_retained=lambda value: None),
        _durable_residency=object(), _stopping=False, _cancelled=False,
        _publication_stopping=False, _storage_pause_round=None, _state='running',
        _current_work_endpoints=lambda: {allocation: endpoint},
        _completed_allocations=lambda workers: set(), _has_source_work=lambda endpoint: True,
        _source_done=set(), _idle={allocation}, _operator_parks={allocation: 'original-quiet-receipt'},
        _operator_finishing={allocation: 1},
        _publication_future=None, _resume_endpoint=lambda endpoint, **kwargs: sent.append(kwargs))
    original = source_credits(driver, endpoint, source_count=2, resend=True)
    assert len(original['units']) == 2
    grants = []
    for item in original['units']:
        binding = (*prefix, item['occurrence_id'], item['split_id'])
        grant = decode_source_window_grant(item['grant'], bounds=authority._bounds)
        seal(authority, binding, grant)
        grants.append((binding, grant))
    resume_quiet_source(driver, endpoint, payload={'source_can_advance': True}, work=work)
    assert not sent and allocation in driver._idle and allocation in driver._operator_parks
    ack(authority, *grants[0])
    for blocked in ('_stopping', '_cancelled', '_publication_stopping'):
        setattr(driver, blocked, True)
        resume_quiet_source(driver, endpoint, payload={'source_can_advance': True}, work=work)
        assert not sent and allocation in driver._operator_parks
        setattr(driver, blocked, False)
    resume_quiet_source(driver, endpoint, payload={'source_can_advance': False}, work=work)
    assert not sent
    resume_quiet_source(driver, endpoint, payload={'source_can_advance': True}, work=work)
    assert len(sent) == 1 and len(sent[0]['source_credit']['units']) == 1
    assert allocation not in driver._idle and allocation not in driver._operator_parks
    assert allocation not in driver._operator_finishing
    assert authority.source_window_state(grants[0][0])['grant'].grant_id == '2'
    assert authority.source_window_state(grants[1][0])['grant'] is None
    assert authority._source_works[grants[1][0]].grants[1].usage == (1, 10)
