"""Retired business protocols cannot enter the common declaration or wire APIs."""
from dataclasses import asdict
import json

import pytest

from demiflow.execution.contracts import dataflow as d, dataflow_codec as c
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_kinds import kind_records, NATIVE
from demiflow.planning.dataflow_declaration import validate_native_operation
from demiflow.planning.dataflow_registry import operator_registry


SHA = 'a' * 64
BOUNDS = d.Bounds(
    max_nodes=128, max_edges=128, max_partitions=32, max_depth=64,
    max_control_bytes=65536, max_row_bytes=65536, max_batch_bytes=65536,
    max_resident_bytes=1048576, max_spill_bytes=1048576, max_state_bytes=65536,
    max_pending_events=128, max_open_files=32, max_output_rows=1024, timeout_ms=1000,
)


def wire_payload(type_name, payload):
    return json.dumps({'schema': c.WIRE_SCHEMA, 'type': type_name, 'payload': payload}).encode()


def round_trip(value):
    name = type(value).__name__
    return c.decode_wire(c.encode_wire(value, type_name=name, bounds=BOUNDS),
                         type_name=name, bounds=BOUNDS)


@pytest.mark.parametrize('name', ['QueueBinding', 'QueueCommand', 'QueueReply'])
def test_retired_queue_dto_is_not_constructible_or_decodable(name):
    assert not hasattr(d, name)
    with pytest.raises(DataflowError, match='unknown wire type') as error:
        c.decode_wire(wire_payload(name, {}), type_name=name, bounds=BOUNDS)
    assert error.value.code == 'INVALID_CONTRACT'
    with pytest.raises(DataflowError, match='unknown wire type'):
        c.encode_wire(object(), type_name=name, bounds=BOUNDS)


def test_no_queue_service_can_be_bound_through_common_protocols():
    assert not hasattr(d.WorkerJournalPort, 'queue')
    assert not hasattr(d.DriverAuthority, 'bind_queue')
    assert not hasattr(c, 'decode_queue_command')
    assert not hasattr(d, 'NATIVE_STREAM_LANCE_SCHEMA')
    assert 'queue' not in d.JOURNAL_EVENT_KINDS


def event_fields(kind):
    return dict(schema='demiflow.dataflow_event.v3', kind=kind,
                operation_id=SHA, run_id='run', attempt=1, fence='fence',
                allocation_id='allocation', boot_id='boot', plan_revision=0,
                scope_id='scope', controller_epoch=0, payload_ref=None, payload={},
                work_id=None, assignment_epoch=None)


def test_queue_event_rejected_before_dispatch_in_both_entry_paths():
    fields = event_fields('queue')
    with pytest.raises(DataflowError) as error:
        d.WorkerEvent(**fields)
    assert error.value.code == 'INVALID_CONTRACT'
    with pytest.raises(DataflowError) as error:
        c.decode_wire(wire_payload('WorkerEvent', fields), type_name='WorkerEvent', bounds=BOUNDS)
    assert error.value.code == 'INVALID_CONTRACT'


@pytest.mark.parametrize('name', [
    'raw_fetch', 'queue_produce', 'queue_ack', 'save_lance', 'SaveLanceOp',
    'fetch', 'enqueue', 'ack_queue', 'search_web',
])
def test_retired_declaration_and_alias_cannot_reenter_common_registry(name):
    assert name not in operator_registry()
    with pytest.raises(DataflowError) as error:
        validate_native_operation(name, {}, bindings={})
    assert error.value.code == 'UNSUPPORTED_CAPABILITY'


def test_search_has_one_standard_native_declaration_and_original_typed_kernel():
    validate_native_operation('map_search_web', {}, bindings={})
    assert kind_records()['map_search_web'].entry == NATIVE
    declaration = operator_registry()['map_search_web']
    typed = operator_registry()['SearchWebOp']
    assert declaration.inputs == typed.inputs == ('main',)
    assert declaration.kernel_symbol == typed.kernel_symbol


def test_stream_lance_operation_rejected_without_remapping_to_generic_write():
    ref = d.ArtifactRef(SHA, 1, 'run', 'objects/' + SHA, 'application/octet-stream')
    fields = dict(operation_id=SHA, operation='stream_lance', action_id='action',
                  node_id='node', request_key='request', request_ref=asdict(ref),
                  value_ref=None, reservation=None, options={})
    with pytest.raises(DataflowError) as error:
        c.decode_native_command(fields)
    assert error.value.code == 'INVALID_CONTRACT'
    with pytest.raises(DataflowError) as error:
        c.decode_wire(wire_payload('NativeJournalCommand', fields),
                      type_name='NativeJournalCommand', bounds=BOUNDS)
    assert error.value.code == 'INVALID_CONTRACT'
    for operation in ('lookup', 'write', 'batch_membership'):
        retained = {**fields, 'operation': operation}
        assert round_trip(c.decode_native_command(retained)).operation == operation


@pytest.mark.parametrize('dto, fields, retired', [
    (d.SourceSnapshot, dict(source_id=SHA, kind='range', immutable_identity={},
                           finite=True, replay='seek', manifest_ref=None),
     {'replay': 'lease_queue'}),
    (d.FiniteScope, dict(scope_id='scope', generation=0, membership=('partition',),
                        completion_condition='input_eoi'),
     {'completion_condition': 'queue_drain_declared'}),
])
def test_queue_only_recovery_semantics_are_rejected_and_generic_semantics_survive(dto, fields, retired):
    assert round_trip(dto(**fields)) == dto(**fields)
    old = {**fields, **retired}
    with pytest.raises(DataflowError) as error:
        dto(**old)
    assert error.value.code == 'INVALID_CONTRACT'
    with pytest.raises(DataflowError) as error:
        c.decode_wire(wire_payload(dto.__name__, old), type_name=dto.__name__, bounds=BOUNDS)
    assert error.value.code == 'INVALID_CONTRACT'


def test_transport_credit_and_ordinary_authority_are_not_business_queue_protocols():
    credit = d.CreditLease(SHA, 'channel', 'reader', 2, 512)
    assert round_trip(credit) == credit
    for kind in ('reserve', 'read_action', 'native_request', 'progress'):
        fields = event_fields(kind)
        fields.update(schema="demiflow.dataflow_event.v4", work_id=SHA, assignment_epoch=1, payload={"operation_id": SHA})
        event = d.WorkerEvent(**fields)
        assert round_trip(event) == event
    scope = d.resource_budget_scope('action', 'node', SHA, SHA)
    command = d.NativeJournalCommand(
        d.resource_budget_operation_id('action', 'node', scope, 'open', 1),
        'resource_budget', 'action', 'node', scope, None, None, None,
        dict(step='open', scope_id=scope, sequence=1, record_id=SHA, declaration_digest=SHA),
    )
    assert round_trip(command) == command
