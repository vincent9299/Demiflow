"""Real-provider probes, kept separate from M03 contract-double verification."""
from dataclasses import replace
from types import SimpleNamespace as NS
import time
from demiflow.execution.contracts.dataflow_errors import DataflowError


def test_gap_saved_unknown_adoption_keeps_original_command_and_real_receipt(monkeypatch):
    """Real 03/13/16; only the original 08 endpoint port is a test double."""
    from demiflow.execution.action_driver.gap_handoff import GapHandoff
    from test_module_13_input_gap_contracts import gap_fixture,adopted_event
    owner,pending,works,boundary,binding,registration,saved,holds,_=gap_fixture(monkeypatch)
    calls=[];receipt=[]
    def adopt(command,*,deadline_ms):
        calls.append(command)
        if len(calls)==1:raise DataflowError('UNKNOWN_EFFECT','lost original receipt')
        if not receipt:receipt.append(adopted_event(owner,command))
        return receipt[0]
    endpoint=NS(adopt_checkpoint_gap=adopt,acknowledge_checkpoint_release=lambda e:calls.append(e))
    ex=NS(_checkpoint=owner,_checkpoint_deadline=time.monotonic()+10,
        _control_residency=NS(reserve_retained=lambda *a,**kw:None))
    handoff=GapHandoff(NS(execution=ex))
    fragment=dict(endpoint=endpoint,adoption=None,adopted=None,released=False)
    handoff.fragments[registration.capture_id]=fragment
    assert handoff.observe(saved)
    assert fragment['adoption'] is calls[0] and fragment['adopted'] is None
    assert holds and not handoff.all_released
    handoff._adopt(fragment)
    assert calls[1] is calls[0]
    assert fragment['adopted'] is receipt[0]
    assert pending.gap_adopted[registration.capture_id] is receipt[0]
    assert handoff.observe(saved) and calls[2]==calls[0]
    released=replace(saved,kind='checkpoint_released',
        payload={key:saved.payload[key] for key in ('cut_id','capture_id')})
    assert handoff.observe(released) and handoff.all_released
