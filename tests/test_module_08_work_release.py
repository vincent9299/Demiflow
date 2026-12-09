"""A delayed logical release cannot alter a reused physical Worker."""
from dataclasses import asdict, replace
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, WorkerEvent, WORK_COMPLETION_MEDIA, thaw_json
from demiflow.execution.contracts.dataflow_codec import decode_wire, encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.hosts.endpoints import _EndpointBase
from test_runtime_v3_c import bounds


@pytest.mark.parametrize('mode', ['whole', 'memory_chunk', 'durable_chunk'])
def test_exact_released_event_retry_preserves_the_next_work_binding(mode):
    completion = ('a' * 64 if mode == 'memory_chunk' else
                  ArtifactRef('a' * 64, 17, 'store', 'b' * 64, WORK_COMPLETION_MEDIA))
    payload = {'completion_ref': None if type(completion) is str else asdict(completion)}
    if mode != 'whole':
        payload['completion_digest'] = completion if type(completion) is str else None
    event = WorkerEvent(
        'demiflow.dataflow_event.v4' if mode == 'whole' else 'demiflow.dataflow_event.v5',
        'work_released', identity(['release-operation', mode]), 'run', 1, 'fence', 'allocation', 'boot', 1,
        'scope', 1, None, payload, 'c' * 64, 1)
    event = decode_wire(encode_wire(event, type_name='WorkerEvent', bounds=bounds()),
                        type_name='WorkerEvent', bounds=bounds())
    endpoint = object.__new__(_EndpointBase)
    endpoint._assignment = SimpleNamespace(run_id='run', attempt=1, fence='fence', plan_revision=1)
    endpoint._allocation_id, endpoint._boot_id, endpoint._scope_id = 'allocation', 'boot', 'scope'
    endpoint._last_released_work = ('c' * 64, 1, completion)
    endpoint._work_binding = ('d' * 64, 2)
    endpoint._work_dispatch = object()
    endpoint._work_started = True
    before = (endpoint._work_binding, endpoint._work_dispatch, endpoint._last_released_work)

    endpoint._check_event_identity(event)
    endpoint._check_event_identity(event)
    assert (endpoint._work_binding, endpoint._work_dispatch, endpoint._last_released_work) == before
    assert endpoint._work_started

    changed = dict(payload)
    if mode == 'memory_chunk':
        changed['completion_digest'] = 'e' * 64
    else:
        changed['completion_ref'] = asdict(replace(completion, digest='e' * 64))
    for invalid in (replace(event, payload=changed), replace(event, payload=payload, boot_id='another-boot'),
                    replace(event, payload=payload, assignment_epoch=2)):
        with pytest.raises(DataflowError) as error:
            endpoint._check_event_identity(invalid)
        assert error.value.code == 'FENCED'
        assert (endpoint._work_binding, endpoint._work_dispatch, endpoint._last_released_work) == before


def test_original_child_exit_crosses_released_work_without_reopening_admission():
    from test_module_09_child_journal import client, birth, exit_proof
    root, view, work, events, _ = client()
    root._grant_doc['controller_epoch'] = root._grant_doc['attempt']
    view.child_process_intent(intent_id='child', occurrence_id='c'*64)
    fact = birth(root)
    view.child_process_birth(intent_id='child', birth=fact)
    view.close_work()
    view.child_process_retired(intent_id='child', exit_proof=exit_proof(fact))
    retired = events[-1]
    endpoint = object.__new__(_EndpointBase)
    endpoint._assignment = SimpleNamespace(run_id=retired.run_id, attempt=retired.attempt,
        fence=retired.fence, plan_revision=retired.plan_revision)
    endpoint._allocation_id, endpoint._boot_id, endpoint._scope_id = (
        retired.allocation_id, retired.boot_id, retired.scope_id)
    endpoint._work_binding = None
    endpoint._last_released_work = (work.work_id, 1, None)
    for binding in (None, ('e'*64, 2)):
        endpoint._work_binding = binding
        endpoint._check_event_identity(retired)
        assert endpoint._work_binding == binding
        with pytest.raises(DataflowError, match='FENCED'):
            endpoint._check_event_identity(replace(retired, payload=thaw_json(retired.payload), boot_id='foreign'))
        # New intent/birth are business admission and remain tied to live work.
        for admission in events[:2]:
            with pytest.raises(DataflowError, match='FENCED'):
                endpoint._check_event_identity(admission)
