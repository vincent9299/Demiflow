"""An external binding query carries exact passive coordinates, never a material grant."""
import json

import pytest

from demiflow.execution.contracts.dataflow import NativeJournalCommand
from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from test_runtime_v3_x import make_bounds


def query():
    store = dict(directory='/declared/content', read_domain='host', domain_id=None,
                 store_id='objects', layout='sha256_prefix2')
    key = identity(['external-content-binding-query-v1', 'local_sha256_v1', store])
    operation = identity(['external-content-binding-query-v1', 'action', 'node', key])
    return NativeJournalCommand(operation, 'external_content_binding', 'action', 'node', key,
                                None, None, None, dict(provider='local_sha256_v1', store_identity=store))


def test_closed_query_roundtrip_does_not_inspect_or_authorize_content(monkeypatch):
    value, bounds = query(), make_bounds()
    def forbidden(*args, **kwargs):
        pytest.fail('Protocol validation attempted content I/O')
    monkeypatch.setattr('builtins.open', forbidden)
    copied = decode_wire(encode_wire(value, type_name='NativeJournalCommand', bounds=bounds),
                         type_name='NativeJournalCommand', bounds=bounds)
    assert copied == value
    assert copied.request_ref is copied.value_ref is copied.reservation is None


@pytest.mark.parametrize('change', ['action', 'key', 'grant', 'provider', 'store', 'domain'])
def test_wire_rejects_changed_owner_or_open_ended_authority(change):
    value, bounds = query(), make_bounds()
    frame = json.loads(encode_wire(value, type_name='NativeJournalCommand', bounds=bounds))
    payload = frame['payload']
    if change == 'action':
        payload['action_id'] = 'another-action'
    elif change == 'key':
        payload['request_key'] = 'b' * 64
    elif change == 'grant':
        payload['options']['authorized'] = True
    elif change == 'provider':
        payload['options']['provider'] = 'business_loader'
    elif change == 'store':
        payload['options']['store_identity']['loader'] = 'business_loader'
    else:
        payload['options']['store_identity']['domain_id'] = 'invented-host'
    with pytest.raises(DataflowError):
        decode_wire(json.dumps(frame).encode(), type_name='NativeJournalCommand', bounds=bounds)
