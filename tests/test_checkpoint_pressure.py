"""Capacity pressure wakes the original coordinator without granting authority."""
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.contracts.dataflow_codec import decode_wire, encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_checkpoint_control import captured_event, case


def pressure(**changes):
    _, _, work, _ = case()
    return replace(captured_event(), kind='checkpoint_pressure',
        payload={'partition_id': work.partition_id, 'sequence': 1, **changes})


def test_pressure_roundtrips_only_with_original_work_and_closed_finite_shape():
    event = pressure()
    _, _, _, bounds = case()
    assert decode_wire(encode_wire(event, type_name='WorkerEvent', bounds=bounds),
                       type_name='WorkerEvent', bounds=bounds) == event
    with pytest.raises(DataflowError):
        replace(event, schema='demiflow.dataflow_event.v3', work_id=None, assignment_epoch=None)


@pytest.mark.parametrize('changes', [
    {'sequence': True}, {'sequence': 0}, {'sequence': 2**63},
    {'partition_id': ''}, {'reserved_bytes': 1}, {'cut_id': 'a' * 64},
])
def test_pressure_cannot_claim_a_cut_bytes_or_open_unbounded_shape(changes):
    with pytest.raises(DataflowError):
        pressure(**changes)


def test_driver_deduplicates_original_pressure_and_rejects_foreign_work():
    _, _, work, _ = case()
    event = pressure()
    execution = DataflowExecution.__new__(DataflowExecution)
    execution._phase_work_assignments = {event.work_id: (
        event.allocation_id, event.boot_id, event.assignment_epoch)}
    execution._checkpoint_pressure_sequences = {}
    execution._physical = SimpleNamespace(checkpoint_storage_bytes=1024)
    requested = []
    execution.request_checkpoint = lambda: requested.append(True)
    execution._accept_checkpoint_pressure(event, work)
    execution._accept_checkpoint_pressure(event, work)
    assert len(requested) == 1
    execution._accept_checkpoint_pressure(pressure(sequence=2), work)
    assert len(requested) == 2
    for foreign in (replace(event, assignment_epoch=event.assignment_epoch + 1),
                    replace(event, boot_id='foreign'), pressure(partition_id='foreign')):
        with pytest.raises(DataflowError, match='original work'):
            execution._accept_checkpoint_pressure(foreign, work)
    execution._physical = SimpleNamespace(checkpoint_storage_bytes=None)
    with pytest.raises(DataflowError, match='sealed hard window'):
        execution._accept_checkpoint_pressure(pressure(sequence=3), work)
    assert len(requested) == 2
