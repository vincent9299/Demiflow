"""Timer polling leaves unvisited groups in their original snapshot fields."""
from demiflow.execution.contracts.dataflow import PartitionWork

from demiflow.execution.kernels.operator import OperatorKernel
from test_runtime_v3_k import InputPort, rec, spec
from test_module_09_kernel_work_binding import bound_services as services
from test_module_09_image_adoption import image_of, store_image


def test_group_timer_poll_emits_one_group_and_recovers_the_original_remainder():
    declaration = spec('StreamGroupBatchesOp', {'on': ['key'], 'max_rows': 8, 'max_batch': 8,
        'flush_interval': 1, 'chunk_bytes': 4096, 'buffer_bytes': 8192, 'max_groups': 8,
        'output': 'items'}, inputs=[InputPort('input', 'incremental')], state='auto_json')
    svc = services()
    now = [0]
    svc.clock_ms = lambda: now[0]
    svc.work = PartitionWork('demiflow.partition_work.v1', 'a'*64, 'original-stage', 'p0', (), ())
    svc.assignment_epoch = 2
    source = OperatorKernel(declaration, services=svc, partition_id='p0')
    target = OperatorKernel(declaration, services=svc, partition_id='p0')
    source.start()
    target.start()
    try:
        assert not source.poll_ready()
        for key in ('a', 'b', 'c'):
            assert list(source.push('input', rec({'key': key, 'value': key}))) == []
        assert not source.poll_ready()
        now[0] = 1001
        assert source.poll_ready() and not source.poll_ready(allow_batch=False)
        first, = source.poll()
        assert first.inline['key'] == 'a'
        assert len(source._groups) == 2 and source._timer_deadline == 1000
        assert source._emitted == 1 and source._group_buffer_bytes > 0
        image = image_of(source)
        target.restore(store_image(target, image))
        assert len(target._groups) == 2 and target._emitted == 1
        assert target.poll_ready()
        output = []
        for _ in range(2):
            row, = target.poll()
            output.append(row.inline['key'])
        assert output == ['b', 'c']
        assert not target._groups and target._group_buffer_bytes == 0
        assert target._timer_deadline is None and target._emitted == 3
        assert not target.poll_ready()
        assert list(target.poll()) == []
    finally:
        source.close()
        target.close()
