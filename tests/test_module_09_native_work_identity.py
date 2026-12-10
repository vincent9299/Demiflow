"""Stable work is shared by membership, ordinary calls and restored ordinals."""
from dataclasses import replace
import json
from types import SimpleNamespace as NS

import pytest

from demiflow.data.plan import CallableSpec
from demiflow.execution.contracts import state_codec
from demiflow.execution.contracts.dataflow import PartitionWork
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_kinds import native_work_scope, native_batch_operation_id
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.kernels.batch_membership import NativeBatchMembership, member
from demiflow.execution.kernels.operator import OperatorKernel, IMAGE_MEDIA_TYPE
from demiflow.execution.worker.row_scope import current_row_scope
from test_module_09_kernel_work_binding import bound_services
from test_module_09_restore_authorization import bind_original
from test_runtime_v3_k import spec, rec, program, InputPort


def test_membership_real_store_and_journal_isolate_work_without_recounting_retry(tmp_path):
    from demiflow.execution.journal.dataflow_authority import batch_membership_request
    from test_module_15_typed_closures import stored
    with stored(tmp_path) as (journal, store, bounds):
        node = identity('original-node')
        authority = NS(_batch_nodes={node: {'partitions': ('p0',), 'max_batch': 4}}, _bounds=bounds,
            _action=NS(action_id='action', context=NS(limits=journal.recovery_identity()['limits'])),
            _journal=journal, _fence='fence', control_memory_port=lambda: None)
        operations = []
        def bound(work_id, epoch):
            work = PartitionWork('demiflow.partition_work.v1', identity(work_id), 'stage', 'p0', (), ())
            def send(command):
                value = json.loads(b''.join(store.read(command.request_ref, max_bytes=bounds.max_control_bytes)))
                assert value['work_id'] == work.work_id
                assert command.operation_id == native_batch_operation_id(action_id='action', node_id=node,
                    work_id=work.work_id, partition='p0', ordinal=value['ordinal'],
                    operation='read' if value['members'] is None else 'bind')
                operations.append(command.operation_id)
                # The original authenticated WorkerEvent handoff is represented
                # by this fixed work argument; storage and journal are real.
                return batch_membership_request(authority, command, value, partition_id='p0', work_id=work.work_id)
            return NS(work=work, assignment_epoch=epoch, assignment=NS(action_id='action'),
                      bounds=bounds, store=store, journal=NS(native_request=send))
        first, other = rec({'value': 1}), rec({'value': 2})
        original = NativeBatchMembership(bound('first', 1), node, 'p0')
        assert original.expected(0) is None
        original.bind(0, (first,))
        retry = NativeBatchMembership(bound('first', 19), node, 'p0')
        assert retry.expected(0) == [member(first, bounds)]
        retry.bind(0, (first,))
        assert operations[0] == operations[2] and operations[1] == operations[3]
        second = NativeBatchMembership(bound('second', 1), node, 'p0')
        assert second.expected(0) is None
        second.bind(0, (other,))
        with pytest.raises(DataflowError, match='changed original'):
            retry.bind(0, (other,))
        with journal._connection() as db:
            assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='native_batch_count'").fetchone() == (2,)


def kernel(work='first', epoch=1, *, store=None, captured=None):
    def callback(row):
        scope = current_row_scope()
        if captured is not None:
            captured.append((scope.occurrence, scope.ordinal))
        return row
    svc = bound_services(store=store, programs={'fn': program(CallableSpec.create(callback))})
    svc.work = replace(svc.work, work_id=identity(work))
    svc.assignment_epoch = epoch
    declaration = spec('MapOp', {'occurrence_id': identity('original-node'), 'program': 'fn'},
                       inputs=[InputPort('input', 'incremental')])
    return OperatorKernel(declaration, services=svc, partition_id='p0')


def test_call_scope_same_work_retry_cross_work_and_real_common_invocation():
    seen = []
    kernels = [kernel(captured=seen), kernel(epoch=8), kernel(work='second')]
    try:
        for item in kernels:
            item.start()
        first, retry, other = kernels
        assert first._instance.native_scope == native_work_scope(first._occurrence, 'p0', identity('first'))
        assert first._call_scope(0) == retry._call_scope(0)
        assert other._call_scope(0) != retry._call_scope(0)
        assert list(first.push('input', rec({'value': 3})))
        assert seen[-1] == (identity(['dataflow-call-v3', *first._instance.native_scope, 1]), 1)
        first._services.assignment_epoch += 1
        with pytest.raises(DataflowError, match='original work'):
            first._call_scope(0)
    finally:
        for item in kernels:
            item.close()


def test_restored_ordinal_retains_same_work_and_rejects_legacy_before_start():
    original = kernel()
    original.start()
    try:
        original._call_scope(0)
        raw = original.snapshot()
        image = state_codec.loads(raw, max_bytes=original._services.bounds.max_state_bytes)
        assert image['native_work_id'] == identity('first') and image['call_ordinal'] == 1
        for work, change, error in [('first', None, None), ('second', None, 'native work'),
                                     ('first', 'legacy', 'lacks stable native work')]:
            target = kernel(work, epoch=7, store=original._services.store)
            value = dict(image)
            if change == 'legacy':
                value.pop('native_work_id')
            body = state_codec.dumps(value, max_bytes=original._services.bounds.max_state_bytes)
            ref = target._services.store.put(iter((body,)), max_bytes=len(body), media_type=IMAGE_MEDIA_TYPE)
            try:
                bind_original(target, ref)
                if error:
                    with pytest.raises(DataflowError, match=error):
                        target.restore(ref)
                    assert not target._started and target._instance is None
                else:
                    target.restore(ref)
                    target.start()
                    assert target._call_scope(0) == original._call_scope(0)
            finally:
                target.close()
    finally:
        original.close()


@pytest.mark.parametrize('change', ['work', 'scope', 'ordinal'])
def test_pending_image_rejects_forged_scope_before_semantic_restore(change):
    from demiflow.execution.kernels.operator import _fixed_batch_image_template
    target = kernel()
    image = _fixed_batch_image_template()
    image.update(native_work_id=target._services.work.work_id, call_ordinal=1, call_slots=[],
        inflight_calls=[dict(slot=0, input=rec({'value': 1}), emitted=0, ordinal=0,
            scope=identity(['dataflow-call-v3', *target._native_scope(0), 0]))])
    target._validate_image_containers(image)
    if change == 'work':
        image['native_work_id'] = identity('other')
    elif change == 'scope':
        image['inflight_calls'][0]['scope'] = identity('old-work-scope')
    else:
        image['inflight_calls'][0]['ordinal'] = 1
    try:
        with pytest.raises(DataflowError, match='native work|original work or ordinal'):
            target._validate_image_containers(image)
        assert target._instance is None and not target._started
    finally:
        target.close()


def test_physical_instance_rebind_uses_new_work_scope_and_zero_original_ordinal():
    import time
    original, following = kernel(), kernel(work='second', epoch=9)
    original.start()
    instance = original._instance
    instance.resident = True
    async def detach(target, *, deadline):
        pass
    try:
        first_scope, _ = original._call_scope(0)
        instance.detach_work(detach, deadline=time.monotonic() + 2)
        assert instance.native_scope is None and instance.native_call_ordinal == 0
        following._instances = [None]
        following._install_instance(0, instance)
        instance.rebind_work(following._services, lambda target: None, deadline=time.monotonic() + 2)
        assert following._call_scope(0) == (
            identity(['dataflow-call-v3', *native_work_scope(following._occurrence, 'p0', identity('second')), 0]), 0)
        assert following._instance is instance and first_scope != following._call_scope(0)[0]
    finally:
        # Physical exit remains on the same original object, without two pools.
        original._instances = [None]
        original._instance = None
        following.close()
        original.close()
