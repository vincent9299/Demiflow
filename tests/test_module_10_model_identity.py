"""Stale effects never cross work."""
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import EffectCommand
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.operator_bindings.dataflow_models import make_effect_transport


def test_stopped_effect_does_not_dispatch_and_late_response_stays_fenced():
    stopped, sent = [True], []
    def check():
        if stopped[0]:
            raise DataflowError('FENCED', 'original work stopped')
    def effect(command):
        sent.append(command)
        stopped[0] = True
        return SimpleNamespace(operation_id=command.operation_id)
    transport = make_effect_transport(SimpleNamespace(effect=effect), actor_id='node',
        bounds=None, check_active=check)
    command = EffectCommand(operation_id='a'*64, kind='lookup', effect_id='effect',
        actor_id='node', request_digest='b'*64, payload_ref=None, budget={})
    with pytest.raises(DataflowError, match='original work stopped'):
        transport.lookup(command)
    assert not sent
    stopped[0] = False
    with pytest.raises(DataflowError, match='original work stopped'):
        transport.lookup(command)
    assert sent == [command]
