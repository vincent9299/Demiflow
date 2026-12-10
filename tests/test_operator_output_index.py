"""Saved output indexes preserve original rows, custody and bounded metadata."""
from dataclasses import asdict
import json

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import ArtifactRef, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint import (
    INDEXED_DESCRIPTOR_SCHEMA, operator_stream_id, operator_unit_id,
)
from demiflow.execution.contracts.operator_replay_index import SCHEMA, MEDIA, MAX_ROOTS, replay_page_summary
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.exchange.operator_replay import OperatorReplay
from demiflow.execution.storage.streams import read_document
from demiflow.execution.worker.operator_output import merge_operator_output_deltas
from demiflow.execution.worker.operator_output_index import compact_output_descriptors
from test_checkpoint_plan_storage import prepared, pure
from test_operator_checkpoint_journal import participants, output, persist, saved_value, cursor


def saved_outputs(execution, candidate, count):
    bounds, outputs, sizes, windows = execution._bounds, (), [], []
    def admit(size):
        assert size <= 2 << 20
        sizes.append(size)
    for position in range(count):
        delta, port, _, _ = output(execution, candidate, [position])
        delta['segments'][0]['route_start'] = position
        outputs = merge_operator_output_deltas(outputs, [delta],
            unit_id=delta['stream']['producer_unit_id'], bounds=bounds)
        outputs = compact_output_descriptors(outputs, unit_id=delta['stream']['producer_unit_id'],
            store=execution._store, bounds=bounds, admit=admit, check=lambda: None)
        windows.append(len(outputs[0]['segments']))
    return thaw_json(outputs[0]), port, sizes, windows


def test_bounded_index_replays_exact_rows_and_keeps_custody_until_full_consumption(tmp_path, monkeypatch):
    from demiflow.execution.contracts.operator_checkpoint_spec import validate_operator_output_limits
    with prepared(tmp_path, data.range(32).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, members = participants(execution)
        candidate, _ = members['source']; consumer, work = members['transform']
        writes, put = [], execution._store.put
        def counted(*args, **kwargs):
            reference = put(*args, **kwargs)
            if reference.media_type == MEDIA:
                writes.append(reference)
            return reference
        monkeypatch.setattr(execution._store, 'put', counted)
        emitted, port, sizes, windows = saved_outputs(execution, candidate, 32)
        descriptor, = emitted['segments']
        assert descriptor['schema'] == INDEXED_DESCRIPTOR_SCHEMA
        assert descriptor['index'] == dict(start=0, end=32, count=32, height=2)
        assert len(writes) == 7  # Four leaves and three binary parents; no payload copies.
        assert windows[:7] == list(range(1, 8)) and max(windows) <= 9
        assert max(sizes) < 2 << 20
        limits = dict(output_streams=1, output_ranges=1, output_segments=1)
        with pytest.raises(DataflowError, match='sealed original spool proof'):
            validate_operator_output_limits([emitted], limits=limits)
        validate_operator_output_limits([emitted], limits={**limits, 'spool_index_roots': MAX_ROOTS})
        cid, _, _ = persist(execution, ledger, saved_value(candidate,
            outputs=[emitted], cursor=cursor(candidate, 32)))
        assert ledger.confirm(cid)
        ledger.finish(cid)
        replay = OperatorReplay(descriptor, stream=emitted['stream'], represented=[[0, 3], [11, 15], [27, 29]],
            store=execution._store, bounds=execution._bounds)
        rows = [(position, record.sequence, record.inline['original']) for record, position in replay]
        expected = [i for i in range(32) if i >= 3 and not 11 <= i < 15 and not 27 <= i < 29]
        assert rows == [(i, i, i) for i in expected]
        assert replay.retained_bytes == 0
        stream_id = operator_stream_id(emitted['stream'])
        def consume(value, end):
            incoming = dict(stream=emitted['stream'], input_port=port, represented=[[0, end]],
                completed=[[0, end]], pending=[])
            receipt, _, _ = persist(execution, ledger, saved_value(value, inputs=[incoming]))
            assert ledger.confirm(receipt)
            ledger.finish(receipt)
        consume(consumer, 31)
        assert not ledger.retire_output(stream_id, descriptor['segment_id'])
        second = {**consumer, 'expected_version': 1, 'version': 2}
        ledger.register(second, work=work)
        consume(second, 32)
        assert ledger.retire_output(stream_id, descriptor['segment_id'])
        ledger.drain_retirements()
        with ledger.journal._connection() as db:
            assert not db.execute('SELECT 1 FROM artifact_owner WHERE digest=?',
                                 (descriptor['material']['digest'],)).fetchone()


@pytest.mark.parametrize('corruption', ['gap', 'nested', 'summary'])
def test_incomplete_or_nested_index_cannot_confirm_a_head(tmp_path, corruption):
    with prepared(tmp_path, data.range(8).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, members = participants(execution)
        candidate, _ = members['source']
        emitted, _, _, _ = saved_outputs(execution, candidate, 8)
        descriptor, = emitted['segments']
        if corruption == 'summary':
            descriptor['index']['count'] = 7
        else:
            page = json.loads(read_document(ArtifactRef(**descriptor['material']), execution._store, execution._bounds))
            if corruption == 'gap':
                del page['entries'][3]
            else:
                page = dict(schema=SCHEMA, stream=emitted['stream'],
                    entries=[dict(descriptor=descriptor, missing=descriptor['coverage'])], children=[])
            raw = document(page)
            reference = execution._store.put(iter((raw,)), max_bytes=len(raw), media_type=MEDIA)
            emitted['segments'] = [{**descriptor, 'material': asdict(reference),
                'segment_id': reference.digest, 'index': replay_page_summary(page)}]
        with pytest.raises(DataflowError, match='CORRUPT_ARTIFACT'):
            persist(execution, ledger, saved_value(candidate, outputs=[emitted], cursor=cursor(candidate, 8)))
        assert ledger.head(operator_unit_id(candidate['unit'], bounds=execution._bounds)) is None
