"""Only original ACK work roots can extend a cumulative chunk frontier."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.outputs.combine import combine_prepared_sinks
from test_chunk_contract import chunk, work
from test_output_combine_v4 import blocks, add, prepared, combine, publication, rows, delta
from test_runtime_v3_artifact_accounting import store_fixture


def snapshot(store, bounds, original, values):
    writer = blocks(store, bounds)
    try:
        add(writer, values, bounds)
        return prepared(writer, original, store, bounds)
    finally:
        writer.close()


def continued(store, bounds, original, current, previous, confirmed):
    return combine_prepared_sinks((current,), sink_id='sink', store=store, bounds=bounds,
        expected_work={original.work_id: original}, confirmed_prefix=previous,
        confirmed_work_outputs=confirmed)


def test_same_work_multiple_partial_acks_append_only_each_actual_new_tail(tmp_path):
    with store_fixture(tmp_path) as (_, store, port):
        bounds = port._bounds
        historical, active, following = work(chunk(0)), work(chunk(1)), work(chunk(2))
        older = snapshot(store, bounds, historical, [0, 1])
        first_ref = snapshot(store, bounds, active, [2])
        first = combine([older, first_ref], [historical, active], store, bounds)
        second_ref = snapshot(store, bounds, active, [2, 3])
        second = continued(store, bounds, active, second_ref, publication(first, store, bounds),
                           {active.work_id: first_ref})
        assert rows(second, store, bounds) == [0, 1, 2, 3]
        assert rows(delta(second, store, bounds), store, bounds) == [3]
        third_ref = snapshot(store, bounds, active, [2, 3, 4])
        third = continued(store, bounds, active, third_ref, publication(second, store, bounds),
                          {active.work_id: second_ref})
        assert rows(third, store, bounds) == [0, 1, 2, 3, 4]
        assert rows(delta(third, store, bounds), store, bounds) == [4]
        last = combine([snapshot(store, bounds, following, [5])], [following], store, bounds,
                       publication(third, store, bounds))
        assert rows(last, store, bounds) == list(range(6))
        assert rows(delta(last, store, bounds), store, bounds) == [5]


@pytest.mark.parametrize('fault', ['missing_ref', 'new_body', 'same_count_body', 'old_body', 'shrunk',
                                  'other_work', 'other_domain', 'old_chunk'])
def test_same_coordinate_or_row_count_never_proves_a_continuation(tmp_path, fault):
    with store_fixture(tmp_path) as (_, store, port):
        bounds = port._bounds
        historical, active = work(chunk(0)), work(chunk(1))
        older = snapshot(store, bounds, historical, [0, 1])
        original = snapshot(store, bounds, active, [2, 3])
        first = combine([older, original], [historical, active], store, bounds)
        current_work = active
        values = [2, 3, 4]
        confirmed = {active.work_id: original}
        if fault == 'missing_ref': confirmed = None
        if fault == 'new_body': values = [2, 88, 4]
        if fault == 'same_count_body': values = [2, 88]
        if fault == 'old_body': confirmed = {active.work_id: snapshot(store, bounds, active, [2, 88])}
        if fault == 'shrunk': values = [2]
        if fault == 'other_work': current_work = replace(active, work_id='f' * 64)
        if fault == 'other_domain': current_work = work(chunk(1, domain_id='d' * 64))
        if fault == 'old_chunk': current_work = historical
        if current_work != active:
            confirmed = {current_work.work_id: original}
        current = snapshot(store, bounds, current_work, values)
        with pytest.raises(DataflowError):
            continued(store, bounds, current_work, current, publication(first, store, bounds), confirmed)


def test_original_work_reference_is_validated_against_the_authenticated_work(tmp_path):
    with store_fixture(tmp_path) as (_, store, port):
        bounds = port._bounds
        active, other = work(chunk(0)), work(chunk(1))
        original = snapshot(store, bounds, active, [0])
        first = combine([original], [active], store, bounds)
        current = snapshot(store, bounds, active, [0, 1])
        wrong = snapshot(store, bounds, other, [0])
        with pytest.raises(DataflowError, match='authenticated original work'):
            continued(store, bounds, active, current, publication(first, store, bounds),
                      {active.work_id: wrong})


@pytest.mark.parametrize('values', [[], [0, 1]])
def test_unchanged_authenticated_chunk_yields_only_a_real_empty_delta(tmp_path, values):
    with store_fixture(tmp_path) as (_, store, port):
        bounds = port._bounds
        active = work(chunk(0))
        original = snapshot(store, bounds, active, values)
        previous = combine([original], [active], store, bounds)
        for _ in range(3):
            current = continued(store, bounds, active, original, publication(previous, store, bounds),
                                {active.work_id: original})
            assert rows(current, store, bounds) == values
            assert rows(delta(current, store, bounds), store, bounds) == []
            assert current['partitions'][0]['data_ref'] == previous['partitions'][0]['data_ref']
            assert current['partitions'][0]['frontier'] == previous['partitions'][0]['frontier']
            assert current['final'] is False
            previous = current


@pytest.mark.parametrize('replace_all', [False, True])
def test_active_snapshot_cannot_omit_an_already_confirmed_logical_partition(tmp_path, replace_all):
    from demiflow.execution.outputs.manifests import build_work_manifest, MANIFEST_MEDIA
    from demiflow.execution.contracts.recovery_contract import document
    with store_fixture(tmp_path) as (_, store, port):
        bounds = port._bounds
        active = work(chunk())
        writers = [blocks(store, bounds, pid) for pid in ('result-0', 'result-1')]
        try:
            add(writers[0], [0], bounds)
            add(writers[1], [1], bounds)
            parts = [writer.manifest_partitions()[0] for writer in writers]
            def manifest(selected):
                value = build_work_manifest(action_id='action-1', sink_id='sink', work=active,
                    partitions=selected, columns=['id'], schema_ref=None, non_mapping_values=False, bounds=bounds)
                raw = document(value, bounds.max_control_bytes)
                return store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
            original = manifest(parts)
            first = combine([original], [active], store, bounds)
            current = manifest([dict(parts[0], partition_id='replacement')] if replace_all else parts[:1])
            with pytest.raises(DataflowError, match='partition'):
                continued(store, bounds, active, current, publication(first, store, bounds),
                          {active.work_id: original})
        finally:
            for writer in writers:
                writer.close()
