"""Actual validation/replay work has one owner and one bounded step quantum."""
from copy import deepcopy

import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError


def test_finite_restore_rejects_second_invalid_member_without_adopting_first(tmp_path):
    from test_runtime_v3_artifact_accounting import store_fixture
    from test_runtime_v3_finite_borrow import fixture, make_seal
    from test_runtime_v3_finite_input_progress import reader
    with store_fixture(tmp_path) as (_, store, _):
        services, spec = fixture(store)
        seal, _, _ = make_seal(services, spec)
        source, source_runner, _ = reader(services, spec)
        restored, restored_runner, rows = reader(services, spec)
        source_runner._source_readers = {}
        restored_runner._source_readers = {}
        source_runner._queue = []
        restored_runner._queue = []
        try:
            source.adopt(spec.edge_id, seal)
            valid = source.snapshot()
            invalid = deepcopy(valid)
            invalid['unknown-edge'] = next(iter(deepcopy(valid).values()))
            with pytest.raises(DataflowError, match='assigned input'):
                restored.restore(invalid)
            assert restored.snapshot() == {} and not restored._entries
            assert restored.retained_bytes == 0 and rows == []
            restored.restore(valid)
            assert restored.snapshot() == valid
            with pytest.raises(DataflowError, match='live input'):
                restored.restore(valid)
        finally:
            source.close()
            restored.close()


@pytest.mark.parametrize('format', ['records', 'record_frames', 'buffer_views'])
def test_peer_validation_and_restored_skips_each_consume_original_step(format):
    from test_chunk_snapshot_material import actual_peer_input
    with actual_peer_input(format, count=4) as (runner, producer, _, _, route):
        drain = runner._finite_input
        key = (runner.services.work.work_id, 3, route['edge_id'], producer.endpoint.identity)
        runner.e._transport_inputs[key] = (route, producer.endpoint, True)
        drain.adopt_chunk(runner.services.work, restored_position=3)
        original = runner._transfer_records
        visited = []
        def records(body, kind):
            for row in original(body, kind):
                visited.append(row.sequence)
                yield row
        runner._transfer_records = records
        # Four validation rows plus their real EOF. No callback or logical
        # cursor may run ahead while the original body is still being checked.
        for expected in range(1, 5):
            assert drain.step(max_records=1, deadline_ms=100) == 1
            assert len(visited) == expected and not runner.records
            assert drain.chunk_snapshot() == dict(member=0, position=3)
        assert drain.step(max_records=1, deadline_ms=100) == 1
        for expected in range(5, 8):
            assert drain.step(max_records=1, deadline_ms=100) == 1
            assert len(visited) == expected and not runner.records
        assert drain.step(max_records=1, deadline_ms=100) == 1
        assert [row.sequence for row in runner.records] == [13]
        assert drain.chunk_snapshot() == dict(member=0, position=4)
        drain.close()


def test_cooperative_peer_validation_rejects_false_count_before_any_business():
    from dataclasses import replace
    from test_chunk_snapshot_material import actual_peer_input
    with actual_peer_input(count=3) as (runner, producer, _, block, route):
        work = replace(runner.services.work, input_refs=(replace(block, row_count=2),))
        runner.services.work = work
        runner._work_binding = runner.e._work_binding = work, 3
        runner.e._transport_inputs[(work.work_id, 3, route['edge_id'], producer.endpoint.identity)] = (
            route, producer.endpoint, True)
        drain = runner._finite_input
        drain.adopt_chunk(work)
        assert drain.step(max_records=1, deadline_ms=100) == 1
        assert drain.step(max_records=1, deadline_ms=100) == 1
        with pytest.raises(DataflowError, match='declared output'):
            drain.step(max_records=1, deadline_ms=100)
        assert not runner.records and not runner.e.events
        assert drain.chunk_snapshot() == dict(member=0, position=0)
