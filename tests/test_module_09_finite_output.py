"""Whole producer completion stays with its original finite output owner."""
from dataclasses import replace
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, PartitionWork
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import frame_parts
from demiflow.execution.exchange.dataflow_state import ChannelSetState
from demiflow.execution.storage.segments import block_totals
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_finite_borrow import fixture, record


def finite_runner(store):
    services, spec = fixture(store)
    services.assignment = None
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.services, runner.bounds, runner.partition = services, services.bounds, 'p0'
    work = PartitionWork('demiflow.partition_work.v1', 'a'*64, 'stage', 'p0', (), ())
    runner._work_binding = (work, 1)
    runner._exchange, runner._finite = {spec.edge_id: spec}, {}
    runner._terminal_blocks = NS(blocks={})
    def frame_call(fn, *args, **kwargs):
        retained = kwargs.pop('_frame_retained', 0)
        return fn(*args, resident_bytes=runner.bounds.max_resident_bytes,
                  retained=retained, **kwargs)
    runner._frame_call = frame_call
    runner._finished, runner._dirty_metrics, runner._closed_outputs = set(), set(), set()
    runner._emitted_eoi = set()
    runner._outgoing = {'producer': (NS(edge_id=spec.edge_id, consumer='remote'),)}
    runner._flush_metrics = lambda: None
    runner.e = NS(_work_binding=runner._work_binding, _output_specs=(spec,), _kernels={},
        _channels=ChannelSetState((spec,), bounds=services.bounds),
        _node_specs={'producer': NS(kernel=NS(configuration={}))})
    runner.events = []
    runner._send = lambda kind, payload: runner.events.append((kind, payload))
    return runner, spec


@pytest.mark.parametrize('count', [0, 2])
@pytest.mark.parametrize('lose_send', [False, True])
def test_real_finite_seal_retains_original_root_until_eoi_handoff(tmp_path, count, lose_send):
    with store_fixture(tmp_path) as (_, store, _):
        runner, spec = finite_runner(store)
        stream = runner._finite_buffer(spec)
        assert runner._finite_buffer(spec) is stream
        assert stream._metadata_accounted is False
        try:
            for index in range(count):
                rec = record({'value': index}, index)
                size, parts = frame_parts(rec, runner.bounds, target='c0')
                try:
                    stream.append_parts(rec, parts, size=size)
                finally:
                    parts.close()
            if lose_send:
                send = runner._send
                def fail(kind, payload):
                    send(kind, payload)
                    raise OSError('original EOI handoff failed')
                runner._send = fail
                with pytest.raises(OSError, match='original EOI'):
                    runner._finish_node('producer')
                assert not runner._finished and not runner._emitted_eoi
                assert not runner.e._channels.completions(spec.channel_id)
                assert runner._finite[spec.channel_id] is stream
                runner._send = send
            runner._finish_node('producer')
            assert runner._finished == {'producer'} and runner._emitted_eoi == {spec.edge_id}
            event = runner.events[-1]
            assert event[0] == 'eoi' and event[1]['last_sequence'] == count - 1
            root = ArtifactRef(**event[1]['manifest_ref'])
            assert stream.rows == count
            assert block_totals(store, root, runner.bounds) == (count if count else None, stream.bytes)
            if not count:
                # The original empty finite body is a real zero-byte artifact.
                assert root.size_bytes == 0 and b''.join(store.read(root, max_bytes=1)) == b''
            assert runner.e._channels.completions(spec.channel_id)['p0'].manifest_ref == root
            if lose_send:
                assert runner.events[0] == event  # Retry preserves the same sealed prefix.
            events = list(runner.events)
            runner._finish_node('producer')
            assert runner.events == events
            assert runner._seal_finite_producer(spec) is None
        finally:
            stream.close()


@pytest.mark.parametrize('change', ['missing', 'stale', 'partition', 'untyped',
                                  'mode', 'rewritten', 'input', 'chunk'])
def test_invalid_work_cannot_create_a_finite_spool(tmp_path, change):
    with store_fixture(tmp_path) as (_, store, _):
        runner, spec = finite_runner(store)
        if change == 'missing':
            runner._work_binding = None
        elif change == 'stale':
            runner.e._work_binding = (runner._work_binding[0], 2)
        elif change == 'partition':
            runner.partition = 'p1'
        elif change == 'untyped':
            spec = NS(**vars(spec))
        elif change == 'mode':
            spec = replace(spec, mode='memory_incremental')
        elif change == 'rewritten':
            spec = replace(spec, route_epoch=spec.route_epoch+1)
        elif change == 'input':
            runner.e._output_specs = ()
        else:
            from test_chunk_input import setup_input
            work = setup_input((), store=store, bounds=runner.bounds)._work_binding[0]
            runner._work_binding = runner.e._work_binding = (replace(work, partition_id='p0'), 1)
        with pytest.raises(DataflowError, match='FENCED|INVALID_CONTRACT'):
            runner._finite_buffer(spec)
        assert runner._finite == {} and not runner.events
