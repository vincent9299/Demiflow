"""Two rules carried over from the retired 11-10 graph worker tests (P8 batch 1).

The v3 code has both rules; no v3 test asserted them:

  - data that carries another route epoch is fenced at delivery
    (was tests/test_u3_credit.py::test_crd_old_route_epoch_data_fenced);
  - a control request that gets no reply before its deadline stays unknown and is sent once
    (was tests/test_upgrade_v2_unit_L035.py::test_timeout_keeps_cut_unknown_without_resend).
"""
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.worker import mailbox as mailbox_module
from demiflow.execution.contracts.dataflow import ExchangeSpec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from dataclasses import replace
from test_runtime_v3_c import bounds as contract_bounds, make as contract_value


@pytest.mark.parametrize('command_epoch', [0, 2, None])
def test_memory_delivery_from_another_route_epoch_is_fenced(tmp_path, command_epoch):
    from test_runtime_v3_b import worker_env, _start_with_source_credit, _events, _send
    from demiflow.execution.contracts.dataflow import thaw_record_value
    with worker_env(tmp_path) as env:
        producer, consumer = env.make(), env.make('transform')
        _start_with_source_credit(producer.worker)
        _start_with_source_credit(consumer.worker)
        producer.worker.step(max_records=1, deadline_ms=1000)
        event = next(event for event in _events(producer) if event.kind == 'data')
        command = dict(thaw_record_value(event.payload), kind='data')
        original_epoch = command['route_epoch']
        if command_epoch is None:
            del command['route_epoch']
        else:
            command['route_epoch'] = original_epoch + (-1 if command_epoch == 0 else 1)
            # Epochs are nonnegative in the closed wire; choose an earlier
            # valid foreign epoch only when the original plan has one.
            if command['route_epoch'] < 0:
                command['route_epoch'] = original_epoch + 2
        runner = consumer.worker._runner
        if command_epoch is None:
            with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
                _send(consumer.worker, command)
            assert not runner._queue
        else:
            _send(consumer.worker, command)
            with pytest.raises(DataflowError, match='FENCED'):
                consumer.worker.step(max_records=1, deadline_ms=1000)
        assert runner._memory_frontiers == {}
        assert not [event for event in _events(consumer) if event.kind == 'ack']


def test_control_request_without_a_reply_stays_unknown_and_is_sent_once():
    bounds = replace(contract_bounds(), max_control_bytes=1 << 24,
                     max_spill_bytes=1 << 30, max_pending_events=8, timeout_ms=2000)
    mailbox = mailbox_module.ControlMailbox(bounds=bounds, check_stop=lambda: None)
    event = contract_value('WorkerEvent', kind='progress', operation_id=identity('contribution'))
    with pytest.raises(DataflowError) as failure:
        mailbox.request(event, deadline_ms=50)
    assert failure.value.code == 'UNKNOWN_EFFECT'
    sent = mailbox.drain(max_events=8)
    assert [item.operation_id for item in sent] == [event.operation_id]
    assert len(mailbox.drain(max_events=8)) == 0  # the deadline did not queue a second copy
