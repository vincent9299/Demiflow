"""Current-work contribution checks precede all kernel-image reads and hooks."""
from dataclasses import replace
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow import CutContribution, PartitionWork
from demiflow.execution.contracts.chunk_checkpoint import participant
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.operator import OperatorKernel
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from test_runtime_v3_k import InputPort, spec
from test_module_09_kernel_work_binding import bound_services as services


def authenticated_contribution(kernel, ref):
    """Unit fixture for the typed contribution already verified by the executor.

    This helper does not stand in for journal/cut authentication. The production
    caller consumes _restore_work's original dispatched ref and decoded value.
    """
    svc = kernel._services
    if getattr(svc, 'work', None) is None:
        svc.work = PartitionWork('demiflow.partition_work.v1', identity('original-work'),
            'original-stage', kernel._partition_id, (), ())
        svc.assignment_epoch = 2
    return CutContribution(cut_id=identity('original-cut'), participant_id=participant(svc.work),
        boot_id='previous-boot', sources=(), operator_states={kernel._occurrence: ref},
        channels={}, buffers=(), effects=(), sinks={}, final=False,
        schema='demiflow.dataflow_cut_contribution.v4', work_id=svc.work.work_id,
        allocation_id='previous-allocation', assignment_epoch=1)


def bind_original(kernel, ref):
    kernel._bind_restore(ref, contribution=authenticated_contribution(kernel, ref))
    return ref


def pure_kernel(svc, occurrence='original-op'):
    declaration = spec('DropColumnsOp', {'occurrence_id': occurrence, 'columns': ['unused']},
        inputs=[InputPort('input', 'incremental')])
    return OperatorKernel(declaration, services=svc, partition_id='p0')


@pytest.mark.parametrize('packed', [False, True])
@pytest.mark.parametrize('changed', ['unbound', 'wrong_ref', 'wrong_work', 'missing_member',
                                     'wrong_partition', 'stale_epoch'])
def test_wrong_original_binding_rejects_before_actual_store_read(tmp_path, monkeypatch, packed, changed):
    from demiflow.execution.kernels.image_pack import snapshot_kernel_images
    from test_runtime_v3_artifact_accounting import store_fixture
    with store_fixture(tmp_path) as (_, store, _):
        svc = services(store=store, bounds=store._bounds)
        first, second = pure_kernel(svc), pure_kernel(svc, 'other-op')
        first.start()
        second.start()
        images = {first._occurrence: first.snapshot()}
        if packed:
            images[second._occurrence] = second.snapshot()
        refs = snapshot_kernel_images(images, store=store, bounds=svc.bounds, partition_id='p0')
        ref = refs[first._occurrence]
        target = pure_kernel(svc)
        contribution = authenticated_contribution(target, ref)
        try:
            from demiflow.execution.contracts.state_codec import PACK_MEDIA
            assert (ref.media_type == PACK_MEDIA) == packed
            if changed == 'wrong_work':
                contribution = replace(contribution, work_id=identity('different-work'))
            elif changed == 'missing_member':
                contribution = replace(contribution, operator_states={})
            elif changed == 'wrong_partition':
                contribution = replace(contribution, participant_id='foreign-participant')
            elif changed == 'wrong_ref':
                ref = replace(ref, digest='f'*64)
            with monkeypatch.context() as patch:
                patch.setattr(store, 'read', lambda *a, **kw: pytest.fail('unauthenticated read'))
                patch.setattr(store, 'read_into', lambda *a, **kw: pytest.fail('unauthenticated read_into'))
                with pytest.raises(DataflowError, match='authenticated work contribution'):
                    if changed != 'unbound':
                        target._bind_restore(ref, contribution=contribution)
                    if changed == 'stale_epoch':
                        svc.assignment_epoch += 1
                    target.restore(ref)
            assert target._image is None and not target._restored
            # The same physical kernel can accept the original verified value
            # after a failed preflight; no foreign state was adopted.
            bind_original(target, refs[first._occurrence])
            target.restore(refs[first._occurrence])
            target.start()
            assert target._restored and target._image is None
        finally:
            first.close()
            second.close()
            target.close()


def test_all_work_restore_formats_require_original_dispatched_ref_before_store_read():
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts.chunk_restore import MEDIA
    work = PartitionWork('demiflow.partition_work.v1', identity('original-work'), 'stage', 'p0', (), ())
    worker = DataflowWorkerExecutor.__new__(DataflowWorkerExecutor)
    worker._services = NS(work=work, assignment_epoch=2,
        store=NS(read=lambda *a, **kw: pytest.fail('unregistered contribution read')))
    worker._work_binding = (work, 2)
    worker._work_restore_ref = None
    for media in ('application/json', MEDIA):
        ref = ArtifactRef('a'*64, 16, 'original-store', 'original-object', media)
        with pytest.raises(DataflowError, match='registered work reference'):
            worker._restore_work(ref, work=work)
