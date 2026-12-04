"""D11 continuation metadata keeps its exact durable material closure."""
from dataclasses import asdict, replace

import pytest

from demiflow.execution.contracts.dataflow import Record, TransferBlock
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, document
from demiflow.execution.contracts.transport import transfer_document
from demiflow.execution.contracts.worker_frontier import worker_frontier_roots
from demiflow.execution.contracts.record_codec import encode_frame, RECORD_FRAMES_MEDIA_TYPE, _typed_shape
from demiflow.execution.storage.gc import material_closure_members
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_published_gc import put


def frontier():
    return dict(schema='demiflow.worker-frontier.v5', nodes=['node'], splits=[], inputs=[],
        finished_ports=[], closed_inputs=[], closed_outputs=[], durable_deliveries={}, emitted_eoi=[],
        metrics={'node': {'rows_input': 1, 'rows_output': 1}}, event_sequence=0,
        consumed_deliveries={}, memory_frontiers={}, transport_tails={}, finite_reads={})


def payload(ref):
    block = TransferBlock('demiflow.transfer_block.v1', 'b' * 64, 1, ref.size_bytes, ref, None)
    return dict(delivery_id='d' * 64, producer_partition='producer', target_partition='consumer',
        edge_id='e' * 64, route_epoch=1, block=transfer_document(block),
        first_route_sequence=2, last_route_sequence=2)


@pytest.mark.parametrize('version', [5, 6])
def test_frontier_closure_keeps_typed_record_materials_and_not_reference_shaped_business(tmp_path, version):
    with store_fixture(tmp_path) as (run, store, _):
        keep, unrelated = put(store, b'required material'), put(store, b'business dictionary')
        row = Record('a' * 64, {'source': 'input'}, None, {'value': asdict(unrelated)}, 512, 0,
                     material_refs=(keep,))
        row = replace(row, encoded_bytes=_typed_shape(row.inline, store._bounds.max_row_bytes)[0])
        frames = put(store, encode_frame(row, store._bounds), RECORD_FRAMES_MEDIA_TYPE)
        doc = frontier()
        if version == 6:
            doc['schema'] = 'demiflow.worker-frontier.v6'
            del doc['metrics']['node']['rows_input']
        doc['durable_deliveries']['d' * 64] = payload(frames)
        state = put(store, document(doc), 'application/json')
        assert worker_frontier_roots(doc, bounds=store._bounds) == (frames,)
        closure = material_closure_members(run, store._bounds, (state,))
        assert set(closure) == {state, frames, keep}
        assert unrelated not in closure


@pytest.mark.parametrize('version', [5, 6])
def test_metric_shape_is_owned_by_the_explicit_original_version(version):
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    doc = frontier()
    if version == 5:
        del doc['metrics']['node']['rows_input']
    else:
        doc['schema'] = 'demiflow.worker-frontier.v6'
    with pytest.raises(DataflowError, match='explicit frontier schema'):
        worker_frontier_roots(doc, bounds=bounds)


def test_incomplete_frame_cannot_confirm_material_closure(tmp_path):
    with store_fixture(tmp_path) as (run, store, _):
        row = Record('a' * 64, {}, None, 'value', 128, 0)
        row = replace(row, encoded_bytes=_typed_shape(row.inline, store._bounds.max_row_bytes)[0])
        frame = encode_frame(row, store._bounds)
        bad = put(store, frame[:-1], RECORD_FRAMES_MEDIA_TYPE)
        with pytest.raises(DataflowError) as failed:
            material_closure_members(run, store._bounds, (bad,))
        assert failed.value.code == 'CORRUPT_ARTIFACT'
        assert 'trailing frame' in str(failed.value.__cause__)


@pytest.mark.parametrize('field,value', [
    ('nodes', [{}]), ('inputs', [[{}, 'node']]), ('metrics', {'node': {'extra': 1}}),
    ('transport_tails', {'edge': {'target': True}}), ('extra', {}),
    ('fixed_key_batches', False), ('consumed_deliveries', {'delivery': []}),
])
def test_frontier_malformed_nested_metadata_has_no_implicit_contract(field, value):
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    doc = frontier()
    doc[field] = value
    with pytest.raises((DataflowError, RecoveryContractError)):
        worker_frontier_roots(doc, bounds=bounds)


def test_frontier_requires_exact_delivery_and_retains_original_finite_seal(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        ref = put(store, b'finite input')
        doc = frontier()
        doc['finite_reads'] = {'edge': {'seal_ref': asdict(ref), 'positions': {'producer': 1}}}
        assert worker_frontier_roots(doc, bounds=store._bounds) == (ref,)
        doc['durable_deliveries']['f' * 64] = payload(ref)
        with pytest.raises(DataflowError, match='original reliable artifact'):
            worker_frontier_roots(doc, bounds=store._bounds)
