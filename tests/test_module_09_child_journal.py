"""Actual WorkerEvent envelopes keep original child lifecycle and cleanup identity."""
from dataclasses import replace
import time
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow import PartitionWork, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.worker_process import (
    ChildProcessBirth, ChildExitProof, child_process_birth_digest,
    decode_child_process_fact, validate_child_process_control,
)
from demiflow.execution.contracts.request_shares import child_request_sender_id
from demiflow.execution.worker.runtime import WorkerJournalClient
from test_runtime_v3_c import make
from test_runtime_v3_x import make_bounds


def client(*, maximum=8):
    bounds = make_bounds(max_pending_events=maximum)
    lease = replace(make('WorkerLease'), expires_at_ms=int(time.time()*1000)+60000)
    events, born = [], {}
    failures = []
    def request(event, *, deadline_ms):
        events.append(event)
        payload = thaw_json(event.payload)
        validate_child_process_control(event.kind, payload, identity={name:getattr(event,name) for name in
            ('run_id', 'attempt', 'fence', 'scope_id', 'allocation_id', 'boot_id')})
        intent = payload['intent_id']
        if failures and event.kind == failures[0]:
            failures.pop()
            raise DataflowError('UNKNOWN_EFFECT', 'lost original response')
        if event.kind == 'child_process_intent':
            result = {'intent_id': intent}
        elif event.kind == 'child_process_retired':
            result = None
        else:
            if event.kind == 'child_process_birth':
                born[intent] = decode_child_process_fact(payload['birth'], bounds=bounds)
            fact = born[intent]
            result = dict(intent_id=intent, birth_digest=child_process_birth_digest(fact),
                sender_id=child_request_sender_id(run_id='run', quota_epoch=1, scope_id='scope',
                    allocation_id=lease.allocation_id, boot_id=lease.boot_id, intent_id=intent, birth=fact),
                request_binding=None)
        return NS(operation_id=event.operation_id, status='ok', payload=result)
    root = WorkerJournalClient(transport=NS(request=request), lease=lease, bounds=bounds, action_id='action')
    root._grant_doc = dict(run_id='run', attempt=1, fence='fence', scope_id='scope')
    root._grant_assignment = NS(stages=(make('StageSpec',stage_id=lease.stage_id,partitions=lease.partition_ids,occurrences=('c'*64,)),))
    work = PartitionWork('demiflow.partition_work.v1', 'a'*64, lease.stage_id, lease.partition_ids[0], (), ())
    view = root.bind_work(work, assignment_epoch=1)
    return root, view, work, events, failures


def birth(root, intent='child'):
    return ChildProcessBirth('demiflow.child_process_birth.v1', 'run', 1, 'fence', 'scope',
        root._lease.allocation_id, root._lease.boot_id, 'provider', 'host', intent,
        'machine', 'host-boot', 'namespace', {'pid':1,'start':'1'}, {'pid':2,'start':'2'},
        {'pid':3,'start':'3'}, {'device':1,'inode':1}, '/original/evidence')


def exit_proof(fact):
    return ChildExitProof('demiflow.child_process_exit.v1', fact.intent_id, 'tree_exited',
        fact.evidence_ref, 100, child_process_birth_digest(fact), True, True, True)


def test_original_intent_replay_birth_and_cleanup_after_work_revocation():
    root, view, work, events, _ = client()
    view.child_process_intent(intent_id='child', occurrence_id='c'*64)
    view.child_process_intent(intent_id='child', occurrence_id='c'*64)
    assert events[0].operation_id == events[1].operation_id
    fact = birth(root)
    reply = view.child_process_birth(intent_id='child', birth=fact)
    assert reply['birth_digest'] == child_process_birth_digest(fact)
    view.close_work()
    view.child_process_retired(intent_id='child', exit_proof=exit_proof(fact))
    assert events[-1].kind == 'child_process_retired'
    assert (events[-1].work_id, events[-1].assignment_epoch) == (work.work_id, 1)
    assert not root._child_controls and not root._pending


def test_unknown_birth_ack_retains_same_physical_fact_for_retry():
    root, view, _, events, failures = client()
    view.child_process_intent(intent_id='child', occurrence_id='c'*64)
    failures.append('child_process_birth')
    fact = birth(root)
    with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'):
        view.child_process_birth(intent_id='child', birth=fact)
    assert decode_child_process_fact(root._child_controls['child']['birth'], bounds=root._bounds) == fact
    assert root._child_controls['child']['reply'] is None
    with pytest.raises(DataflowError, match='intent'):
        view.child_process_birth(intent_id='child', birth=replace(fact, command={'pid':4,'start':'4'}))
    view.child_process_birth(intent_id='child', birth=fact)
    assert events[-1].operation_id == events[-2].operation_id
    assert root._child_controls['child']['reply'] is not None


def test_actual_birth_rebinds_to_new_work_without_reactivating_old_view():
    root, old, work, events, _ = client()
    old.child_process_intent(intent_id='child', occurrence_id='c'*64)
    fact = birth(root)
    first = old.child_process_birth(intent_id='child', birth=fact)
    old.close_work()
    new_work = replace(work, work_id='b'*64)
    new = root.bind_work(new_work, assignment_epoch=2)
    second = new.bind_child_request_scope(intent_id='child', occurrence_id='c'*64)
    assert first['sender_id'] == second['sender_id']
    assert old._work_closed and root._child_controls['child']['work'] == (new_work.work_id, 2)
    with pytest.raises(DataflowError, match='current occurrence'):
        old.bind_child_request_scope(intent_id='child', occurrence_id='c'*64)
    # Original cleanup still names the same physical tree after rebind.
    old.child_process_retired(intent_id='child', exit_proof=exit_proof(fact))
    assert not root._child_controls


def test_failed_retirement_keeps_owner_and_receipt_retry_identity():
    root, view, _, events, failures = client()
    view.child_process_intent(intent_id='child', occurrence_id='c'*64)
    fact = birth(root)
    view.child_process_birth(intent_id='child', birth=fact)
    failures.append('child_process_retired')
    with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'):
        view.child_process_retired(intent_id='child', exit_proof=exit_proof(fact))
    assert decode_child_process_fact(root._child_controls['child']['birth'], bounds=root._bounds) == fact
    view.child_process_retired(intent_id='child', exit_proof=exit_proof(fact))
    assert events[-1].operation_id == events[-2].operation_id and not root._child_controls


def test_unowned_occurrence_or_excess_intent_is_refused_before_rpc():
    root, view, _, events, _ = client(maximum=1)
    with pytest.raises(DataflowError, match='current occurrence'):
        view.child_process_intent(intent_id='child', occurrence_id='foreign')
    assert not events
    view.child_process_intent(intent_id='child', occurrence_id='c'*64)
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        view.child_process_intent(intent_id='excess', occurrence_id='c'*64)
    assert len(events) == 1 and set(root._child_controls) == {'child'}
