"""Original output roots cross admission, one saver and exact route replay."""
import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.operator_replay import OperatorReplay
from demiflow.execution.worker.operator_output import OperatorOutputBuffer
from test_checkpoint_plan_storage import prepared
from test_operator_checkpoint_worker import controller, slot, receive
from test_runtime_v3_d import make_record
from test_runtime_v3_x import make_bounds


def buffer(bounds, *, unit_id='a'*64, max_rows=3, frame_call=None, workspace=None):
    return OperatorOutputBuffer(unit_id=unit_id, bounds=bounds, memory_bytes=bounds.max_resident_bytes,
        max_rows=max_rows, frame_call=frame_call or (lambda fn, *a, **k: fn(*a, **k)), workspace=workspace)


def stream(target):
    return dict(producer_unit_id='a'*64, edge_id='fanout', output_port='out',
                target_partition=target, route_epoch=0)


def test_original_delta_transfers_once_and_replays_each_fanout_selection(tmp_path):
    with prepared(tmp_path, data.range(3)) as (execution, _):
        bounds = execution._bounds
        live = buffer(bounds)
        old = make_record(41, {'answer': 'expensive original'}, bounds)
        new = make_record(41, {'answer': 'different answer'}, bounds)
        routes = [stream('p0'), stream('p1')]
        assert live.append(old, streams=routes) == 0
        assert live.append(old, streams=routes[1:]) == 1
        frozen = live.capture()
        live.accept(frozen)
        assert not live.rows and len(frozen.rows) == 2
        assert live.append(new, streams=routes[:1]) == 2
        try:
            saved = frozen.persist(store=execution._store, partition_id='p', check_stop=lambda: None,
                frame_call=lambda fn, *a, **k: fn(*a, resident_bytes=bounds.max_resident_bytes, **k))
            assert len(saved) == 2
            for output in saved:
                replay = OperatorReplay(output['segments'][0], stream=output['stream'], represented=[],
                                        store=execution._store, bounds=bounds)
                actual = list(replay)
                expected = [0] if output['stream']['target_partition'] == 'p0' else [0, 1]
                assert actual == [(old, ordinal) for ordinal in expected]
            assert live.rows[0][2] is new
        finally:
            frozen.close(); live.close()


def test_rejected_capture_keeps_live_delta_and_full_buffer_backpressures():
    bounds = make_bounds(); live = buffer(bounds, max_rows=2)
    original = make_record(7, {'x': 1}, bounds)
    live.append(original, streams=[stream('p0')])
    stale = live.capture()
    live.append(original, streams=[stream('p0')])
    with pytest.raises(DataflowError, match='no longer matches'):
        live.accept(stale)
    stale.close()
    with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
        live.append(original, streams=[stream('p0')])
    assert len(live.rows) == 2 and live.next_positions == {'out': 2}
    live.close()


def test_post_transfer_submit_failure_cannot_resume_with_missing_output(monkeypatch):
    units, workspace, wake, _ = controller()
    live = buffer(units.bounds)
    live.append(make_record(0, {'x': 1}, units.bounds), streams=[stream('p0')])
    local = slot('local', capture=lambda _: live.capture(), close=lambda value: value.close())
    local.accept_capture = live.accept
    units.add(local)
    with local.mutation():
        pass
    monkeypatch.setattr(units.saver, 'submit', lambda *a, **k: (_ for _ in ()).throw(
        DataflowError('CAPACITY_PENDING', 'physical saver startup failed')))
    try:
        with pytest.raises(DataflowError, match='startup failed'):
            units.schedule()
        assert local.failed and not live.rows
        with pytest.raises(DataflowError, match='failed operator'):
            with local.mutation():
                pass
        assert workspace.query() == workspace.limit
    finally:
        units.stop(deadline=units.deadline); live.close()
