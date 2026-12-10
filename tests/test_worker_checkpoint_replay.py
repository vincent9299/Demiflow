"""Original saved material feeds the existing Worker callback one row at a time."""
from copy import deepcopy
from dataclasses import asdict
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE, encode_frame
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.worker.checkpoint_replay import CheckpointInputReplay
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from test_d14_boundary_proof import fixture
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_x import make_record


def _case(store):
    bounds, _, graph, physical, _, works, boundaries = fixture()
    boundary = deepcopy(boundaries[works['c'].work_id])
    gap = boundary['gaps'][0]
    block = gap['coverage']['blocks'][0]
    block.update(row_count=3, last_route_sequence=9, rows=[[1, 3]])
    boundary['inputs'][0]['coverage']['blocks'][0].update(row_count=3, last_route_sequence=9)
    raw = b''.join(encode_frame(make_record({'value': value}), bounds) for value in ('second', 'third'))
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=RECORD_FRAMES_MEDIA_TYPE)
    gap['recovery']['materials'] = [dict(kind='block', data_ref=asdict(ref), frame_start=0,
        frame_end=2, delivery_id=block['delivery_id'], block_id=block['block_id'], block_row_start=1)]
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.partition, runner.bounds = 'c', bounds
    runner.e = SimpleNamespace(_kernels={})
    runner._finished = set()
    runner.services = SimpleNamespace(store=store)
    runner._checkpoint_input_blocks = {(block_stream['edge_id'], 'p'): {
        block['delivery_id']: boundary['inputs'][0]['coverage']['blocks'][0]}
        for block_stream in (gap['stream'],)}
    runner._checkpoint_metadata_bytes = 0
    runner._memory_frontiers, runner._consumed_deliveries = {}, {}
    def frame_call(function, *args, _frame_retained=0, _frame_checkpoint_reader=None, **kwargs):
        return function(*args, resident_bytes=bounds.max_resident_bytes, retained=_frame_retained, **kwargs)
    runner._frame_call = frame_call
    replay = CheckpointInputReplay(boundary, specs=physical.exchanges, graph=graph, partition='c', bounds=bounds)
    runner._checkpoint_replay = replay
    return runner, replay, boundary, physical, graph


def test_actual_sparse_material_updates_only_real_processed_indices_and_retains_remaining_gap(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        runner, replay, boundary, _, graph = _case(store)
        seen = []
        def callback(occurrence, port, record):
            assert occurrence == graph.edges[0].consumer and port == graph.edges[0].input_port
            # Neither the sparse tail 9 nor index+1 may be installed early.
            assert not runner._memory_frontiers
            seen.append(record.inline['value'])
        runner._push = callback
        try:
            assert replay.step(runner) == 1 and seen == ['second']
            assert replay.reader_bytes > 0
            pending, gaps = replay.remaining()
            assert not pending and gaps[0]['coverage']['blocks'][0]['rows'] == [[2, 3]]
            material = gaps[0]['recovery']['materials'][0]
            assert (material['frame_start'], material['frame_end'], material['block_row_start']) == (1, 2, 2)
            # A capture copy cannot move when live business continues.
            captured = deepcopy(gaps)
            assert replay.step(runner) == 1 and seen == ['second', 'third']
            edge = graph.edges[0].edge_id
            assert runner._memory_frontiers == {edge: {'p': 9}}
            assert captured[0]['coverage']['blocks'][0]['rows'] == [[2, 3]]
            assert replay.remaining() == ((), ())
            assert replay.step(runner) == 0 and not replay.pending and replay.reader_bytes == 0
        finally:
            replay.close()
        assert replay.retained_bytes == 0


def test_failed_original_callback_does_not_publish_processed_input_or_advance_frontier(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        runner, replay, boundary, _, _ = _case(store)
        def callback(*_):
            raise ValueError('original callback failed')
        runner._push = callback
        before = deepcopy(runner._checkpoint_input_blocks)
        try:
            with pytest.raises(ValueError, match='original callback failed'):
                replay.step(runner)
            assert runner._checkpoint_input_blocks == before and not runner._memory_frontiers
            assert replay.remaining()[1][0]['coverage']['blocks'][0]['rows'] == [[1, 3]]
        finally:
            replay.close()
        assert replay.retained_bytes == 0


def test_saved_gap_waits_before_next_original_read_and_callback_when_window_is_full(tmp_path):
    from demiflow.execution.worker.checkpoint_budget import CheckpointEntryBound, WorkCheckpointWindow
    from demiflow.execution.worker.checkpoint_window import CheckpointWindow, GROWTH_RESERVATION
    with store_fixture(tmp_path) as (_, store, _):
        runner, replay, _, _, graph = _case(store)
        edge = graph.edges[0]
        entry = CheckpointEntryBound((edge.consumer, edge.input_port), 1, ())
        window = CheckpointWindow(WorkCheckpointWindow('stage', 1, {entry.entry: entry}, 1, 4096, {}),
                                  wake=lambda: None)
        runner._checkpoint_window = window
        events, seen = [], []
        runner._send = lambda kind, payload: events.append((kind, payload))
        def callback(occurrence, port, record):
            assert GROWTH_RESERVATION.get().window is window
            seen.append(record.inline['value'])
        runner._push = callback
        try:
            assert replay.step(runner) == 1 and seen == ['second']
            remaining = replay.remaining()
            assert replay.step(runner) == replay.step(runner) == 0
            assert replay.remaining() == remaining and seen == ['second']
            assert [kind for kind, _ in events] == ['checkpoint_pressure']
            window.capture('actual-cut')
            window.acknowledge('actual-cut')
            assert replay.step(runner) == 1 and seen == ['second', 'third']
            assert replay.remaining() == ((), ())
        finally:
            replay.close()


def test_partial_replay_next_capture_keeps_original_remaining_material_without_rewriting(tmp_path, monkeypatch):
    from demiflow.execution.contracts import local_boundary as contract
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.exchange.gap_capture import GapCapture
    with store_fixture(tmp_path) as (_, store, _):
        runner, replay, boundary, physical, graph = _case(store)
        runner._push = lambda *_: None
        capture = None
        try:
            replay.step(runner)
            remaining = replay.remaining()[1][0]
            stream = remaining['stream']
            processed = next(iter(runner._checkpoint_input_blocks.values()))
            capture = GapCapture(cut_id=identity('next cut'), capture_id=identity('next capture'),
                work_id=boundary['work_id'], assignment_epoch=4, stream=stream,
                downstream_boundary=identity('next fixed boundary'),
                processed=dict(kind='edge', through_route=0, blocks=list(processed.values())),
                pending=dict(kind='edge', through_route=0, blocks=[]), bounds=runner.bounds)
            capture.adopt_saved_gap(remaining)
            # Producer has already confirmed all three rows, and its next
            # frontier contains no new output blocks. That does not erase the
            # one old input the consumer has not actually processed.
            producer_work = identity('original producer work')
            output = dict(output_id='0'*64, occurrence_id=graph.edges[0].producer, partition_id='p',
                output_port='main', start_output=3, end_output=3, rows=0, input_slices=[], blocks=[])
            output['output_id'] = contract.checkpoint_output_id(output, work_id=producer_work, bounds=runner.bounds)
            prefix = dict(inputs=[], outputs=[dict(stream=stream, through_route=10, rows=3)],
                output_positions=[dict(occurrence_id=output['occurrence_id'], partition_id='p',
                                       output_port='main', end_output=3)])
            capture.set_frontier(dict(schema=contract.LOGICAL_FRONTIER_SCHEMA_V2,
                work_id=producer_work, outputs=[output], prefix=prefix))
            def no_write(*_args, **_kwargs):
                pytest.fail('Already confirmed material must not be copied into another body')
            monkeypatch.setattr(store, 'put', no_write)
            assert capture.persist(store=store, owner=identity('original saver'),
                frame_call=lambda function,*args,retained=0,**kwargs: runner._frame_call(
                    function,*args,_frame_retained=retained,**kwargs)) == 0
            fixed = thaw_json(capture.snapshot())
            assert fixed['coverage']['blocks'][0]['rows'] == [[2, 3]]
            assert fixed['recovery']['materials'] == remaining['recovery']['materials']
            replay.step(runner)
            assert not replay.remaining()[1]  # Live progress cannot mutate the saved candidate.
            assert thaw_json(capture.snapshot()) == fixed
        finally:
            replay.close()
            if capture is not None:
                capture.close()
                assert capture.retained_bytes == 0
