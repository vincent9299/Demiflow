"""Access proof evolution never turns a read challenge into delete authority."""
from dataclasses import replace
import json

import pytest

from demiflow.execution.contracts.dataflow import DomainProof
from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire_document
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from test_runtime_v3_x import make_bounds


def original():
    return DomainProof('local', 'run', 'a'*64, 'b'*64, True)


def online():
    root = {'schema': 'demiflow.shared_posix_reclamation.v1', 'provider_id': 'local',
            'store_id': 'run', 'host_ids': ['local'], 'root_v2': [2, 1, 2, 3, 'a'*32],
            'object_identity': 'root_nonce_inode_digest_v1',
            'semantics': {key: True for key in ('stable_cross_host_identifiers', 'coherent_flock',
                       'atomic_link', 'atomic_rename', 'durable_fsync')}}
    protocol = 'shared-posix-object-lease-v1'
    return replace(original(), online_reclamation=True, reclamation_protocol=protocol,
                   root_identity=root, capability_digest=identity([protocol, root]))


def test_original_domain_proof_keeps_wire_shape_and_new_semantics_need_v6():
    b = make_bounds()
    old = json.loads(encode_wire(original(), type_name='DomainProof', bounds=b))
    assert old == dict(schema='demiflow.runtime_wire.v3', type='DomainProof', payload={
        'host_id': 'local', 'store_id': 'run', 'challenge_digest': 'a'*64,
        'namespace_digest': 'b'*64, 'durable': True})
    assert decode_wire_document(old, type_name='DomainProof', bounds=b) == original()
    new = json.loads(encode_wire(online(), type_name='DomainProof', bounds=b))
    assert new['schema'] == 'demiflow.runtime_wire.v6'
    assert decode_wire_document(new, type_name='DomainProof', bounds=b) == online()
    for version in (3, 4, 5):
        new['schema'] = f'demiflow.runtime_wire.v{version}'
        with pytest.raises(DataflowError, match='wire schema'):
            decode_wire_document(new, type_name='DomainProof', bounds=b)
    new['schema'] = 'demiflow.runtime_wire.v6'
    del new['payload']['reclamation_protocol']
    with pytest.raises(DataflowError, match='closed'):
        decode_wire_document(new, type_name='DomainProof', bounds=b)


@pytest.mark.parametrize('change', [dict(online_reclamation=1), dict(online_reclamation=True),
    dict(reclamation_protocol='claimed'), dict(capability_digest='a'*64), dict(root_identity={'x': 1})])
def test_missing_or_contradictory_online_proof_is_rejected(change):
    with pytest.raises(DataflowError):
        replace(original(), **change)


def test_provider_identity_is_frozen_bounded_and_digest_bound():
    value = online()
    assert replace(value) == value  # Frozen values remain valid under identity-preserving replace.
    with pytest.raises(TypeError):
        value.root_identity['semantics']['coherent_flock'] = False
    with pytest.raises(DataflowError, match='digest'):
        replace(value, capability_digest='0'*64)
    with pytest.raises(DataflowError, match='durable'):
        replace(value, durable=False)
    for root in ({'x': 'x'*65536}, {'x': [[[[[[[[[1]]]]]]]]]}):
        with pytest.raises(DataflowError, match='budget'):
            replace(value, root_identity=root, capability_digest=identity([value.reclamation_protocol, root]))
