"""Native reserve delivery retries use the real original journal and budget."""
from contextlib import contextmanager
from dataclasses import replace
from concurrent.futures import ThreadPoolExecutor
import json
import time

import pytest

from demiflow.execution.contracts.dataflow import Bounds, WorkerEvent, WorkerLease
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.staging import DriverArtifactPort
from demiflow.execution.journal.dataflow_authority import DriverJournalService
from demiflow.execution.contracts.dataflow_codec import encode_artifact_reference as _ref_to_json
from demiflow.execution.storage.objects import RunArtifactStore
from demiflow.execution.contracts.recovery_contract import identity, RecoveryContractError
from demiflow.execution.pipeline.run_context import RunContext, RunAction
from demiflow.operator_llm.journal import RequestRecord


class IntentionalInterruption(Exception):
    pass


@contextmanager
def interrupted_run(location, *, resume=False):
    # These counterexamples intentionally leave an unresolved native request;
    # closing the owning run must record failure, never fabricated completion.
    try:
        scope = RunContext.resume(location) if resume else RunContext.start(location, limits={'max_requests': 10})
        with scope as run:
            yield run
            raise IntentionalInterruption()
    except IntentionalInterruption:
        pass


@contextmanager
def service(run, *, pending=4, prepare=None):
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    policy, bounds = resolve_runtime_policy({}, run.limits, provider='local')
    bounds = replace(bounds, max_pending_events=pending)
    run.journal.bind_execution_action(run.fence, 'action-1', {'kind': 'native-replay'})
    action = RunAction(run, 'action-1', {'kind': 'native-replay'})
    port = DriverArtifactPort(action, bounds=bounds)
    store = RunArtifactStore(root=run.directory / '.dataflow-store', store_id='native-store', journal=port, bounds=bounds)
    authority = DriverJournalService(action, store=store, bounds=bounds)
    authority.bind_recovery_policy(policy)
    try:
        if prepare is not None:
            prepare(authority)
        grant = store.put(iter([b'grant']), max_bytes=5, media_type='text/plain')
        lease = WorkerLease(allocation_id=f'worker-{run.attempt}', boot_id=f'boot-{run.attempt}', stage_id='stage-1', partition_ids=('p0',),
                            host_id='host-1', endpoint_ref='ep-1', grant_ref=grant,
                            expires_at_ms=int(time.time()*1000)+60000)
        authority.register_worker(lease, ('node-1',))
        yield authority, store, lease
    finally:
        authority.close(deadline_ms=1000)


def event(run, store, seed='a'):
    request = RequestRecord({'protocol': 'openai_compatible', 'model_contract': {'name': 'fixture'}, 'body': {'input': seed}})
    raw = json.dumps(request).encode()
    ref = store.put(iter([raw]), max_bytes=len(raw), media_type='application/json')
    operation_id = identity(['rpc', seed])
    payload = {'operation_id': operation_id, 'operation': 'reserve', 'action_id': 'action-1', 'node_id': 'node-1',
               'request_key': request.request_key, 'request_ref': _ref_to_json(ref), 'value_ref': None,
               'reservation': [identity(['budget', seed]), {'requests': [1, 10]}], 'options': {}}
    return WorkerEvent(schema='demiflow.dataflow_event.v3', kind='native_request', operation_id=operation_id,
                       run_id=run.ref.run_id, attempt=run.attempt, fence=run.fence,
                       allocation_id=f'worker-{run.attempt}', boot_id=f'boot-{run.attempt}', plan_revision=0, scope_id='stage-1',
                       controller_epoch=0, payload=payload, payload_ref=None)


def altered(original, **changes):
    from demiflow.execution.contracts.dataflow_codec import _thaw_json
    payload = _thaw_json(original.payload)
    payload.update(changes)
    return replace(original, payload=payload, operation_id=payload['operation_id'])


def test_native_reserve_retry_is_same_receipt_and_single_charge(tmp_path, monkeypatch):
    from test_native_request_budget import _command, _declarations
    from test_release_work_authority import _bound_worker
    with _bound_worker(tmp_path, configure=_declarations) as (_, authority, lease, _, client, _):
        command = _command(authority)
        requests = []
        transport = client._root._transport
        original = transport.request
        def observe(event, *, deadline_ms):
            requests.append(event)
            return original(event, deadline_ms=deadline_ms)
        monkeypatch.setattr(transport, 'request', observe)
        first = client.native_request(command)
        request = requests[0]
        # Retry the same real wire command at its driver owner. Concurrent
        # callers cannot reuse one pending slot in a WorkerJournalClient.
        with ThreadPoolExecutor(max_workers=2) as pool:
            replies = list(pool.map(authority.dispatch, (request, request)))
        assert replies[0] == replies[1] and replies[0].payload['value'] is True
        retry = client.native_request(command)
        assert first == retry and first.value is True
        assert authority._journal.budget_consumed('requests') == 1
        changed = _command(authority, key=identity('different-body'))
        with pytest.raises((DataflowError, RecoveryContractError), match='identity|binding|reservation'):
            client.native_request(changed)
        assert authority._journal.budget_consumed('requests') == 1
        from demiflow.execution.journal import dataflow_authority
        with monkeypatch.context() as clock:
            clock.setattr(dataflow_authority, '_now_ms', lambda: lease.expires_at_ms + 1)
            assert authority.dispatch(request).error_code == 'FENCED'
        authority.close(deadline_ms=1000)
        with pytest.raises(DataflowError, match='FENCED'):
            authority.dispatch(request)
        assert not authority._native_reserve_replies


def test_native_reserve_reply_eviction_preserves_original_budget_receipt(tmp_path):
    from test_native_request_budget import _command, _declarations
    from test_release_work_authority import _bound_worker
    with _bound_worker(tmp_path, configure=_declarations) as (_, authority, _, _, client, _):
        first, second = _command(authority), _command(authority, 'second-call')
        for command in (first, second, first):
            assert client.native_request(command).value is True
        assert len(authority._native_reserve_replies) == 1
        assert authority._journal.budget_consumed('requests') == 2
        with authority._journal._connection() as db:
            assert db.execute("SELECT 1 FROM sqlite_master WHERE name='calls'").fetchone() is None


def test_new_worker_birth_cannot_claim_old_reservation_and_new_call_is_charged(tmp_path):
    from demiflow.execution.worker.runtime import WorkerJournalClient
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    from test_native_request_budget import _command, _declarations
    from test_release_work_authority import _bound_worker
    with _bound_worker(tmp_path, configure=_declarations) as (_, authority, lease, work, client, _):
        command = _command(authority)
        assert client.native_request(command).value is True
        next_lease = replace(lease, allocation_id='replacement', boot_id='replacement-boot')
        authority.register_worker(next_lease, ('occurrence',), work=work, assignment_epoch=4)
        root = WorkerJournalClient(transport=client._root._transport, lease=next_lease,
            bounds=authority._bounds, action_id=authority._action.action_id)
        root._grant_doc = dict(client._root._grant_doc)
        replacement = root.bind_work(work, assignment_epoch=4)
        with pytest.raises((DataflowError, RecoveryContractError)):
            replacement.native_request(command)
        assert authority._journal.budget_consumed('requests') == 1
        assert replacement.native_request(_command(authority, 'replacement-actual-call')).value is True
        assert authority._journal.budget_consumed('requests') == 2
