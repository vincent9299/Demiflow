"""Actual provider carriers feed storage's typed closure without business roots."""
from dataclasses import asdict, replace
import json

from demiflow.execution.contracts.dataflow import ProducerCompletion
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.exchange import dataflow_channels as channels
from demiflow.execution.storage.gc import _Trace
from test_module_14_material_closure import put
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_c import make
from test_runtime_v3_x import make_record
from test_whole_channel_completion import _channel


def test_published_segment_and_seal_follow_only_declared_record_material(tmp_path):
    with store_fixture(tmp_path) as (run, store, _):
        actual = put(store, b'original record material')
        business = put(store, b'ordinary business reference lookalike')
        record = replace(make_record({'business': asdict(business)}), material_refs=(actual,))
        segment = channels.publish_segment((channels.encode_record(record, bounds=store._bounds),),
            spec=_channel('original', 'p', 'c'), store=store, operation_id=identity('typed-segment'))
        seal = channels.seal_scope('original-scope',
            (ProducerCompletion('p', 2, 'succeeded', 0, segment),), store=store)
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        assert trace.walk(roots=(seal,)) == {(ref.store_id, ref.digest) for ref in (seal, segment, actual)}
        assert trace.max_depth == 2
        store.close()


def test_physical_wire_carrier_uses_original_declared_fields_only(tmp_path):
    from demiflow.execution.contracts import dataflow_codec as wire
    with store_fixture(tmp_path) as (run, store, _):
        actual = put(store, b'original sealed material')
        business = put(store, b'ordinary business wire value')
        source = make('SourceSnapshot', immutable_identity=asdict(business), manifest_ref=actual)
        physical = make('PhysicalDataflow', sources=(source,), constants_ref=actual)
        frame = json.loads(wire.encode_wire(physical, type_name='PhysicalDataflow', bounds=store._bounds))
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        trace.value(frame)
        assert trace.walk(roots=()) == {(actual.store_id, actual.digest)}
        store.close()
