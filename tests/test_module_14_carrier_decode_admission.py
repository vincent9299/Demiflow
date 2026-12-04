"""14 retains exact authenticated bytes until caller admits JSON allocation."""
import hashlib
import time
import pytest
from demiflow.execution.storage import reading
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import PlanContractError

@pytest.mark.parametrize('fault', [None, 'budget', 'corrupt', 'expired'])
def test_private_carrier_admits_original_bytes_before_decode(tmp_path, monkeypatch, fault):
    raw = b'{"wide":"' + b'x' * 8192 + b'","nodes":[0,1,2]}'
    digest = hashlib.sha256(raw).hexdigest()
    path = tmp_path / 'state' / (digest + '.json')
    path.parent.mkdir(); path.write_bytes(raw if fault != 'corrupt' else raw.replace(b'x', b'y', 1))
    ref = dict(path='state/' + path.name, bytes=len(raw), sha256=digest)
    events = []
    original = reading.json.loads
    def decode(value, *args, **kwargs):
        events.append('decode')
        assert events == ['admit', 'decode']
        return original(value, *args, **kwargs)
    monkeypatch.setattr(reading.json, 'loads', decode)
    def admit(value):
        events.append('admit')
        assert type(value) is bytearray and value == raw
        if fault == 'budget':
            raise DataflowError('BUDGET_EXCEEDED', 'original caller refused decode')
    deadline = time.monotonic() + (-1 if fault == 'expired' else 30)
    if fault:
        with pytest.raises(PlanContractError if fault == 'corrupt' else DataflowError):
            reading.read_plan_artifact(tmp_path, ref, max_bytes=len(raw), deadline=deadline, decode_admit=admit)
        assert events == (['admit'] if fault == 'budget' else [])
    else:
        value = reading.read_plan_artifact(tmp_path, ref, max_bytes=len(raw), deadline=deadline, decode_admit=admit)
        assert value == {'wide': 'x' * 8192, 'nodes': [0, 1, 2]}
        assert events == ['admit', 'decode']
