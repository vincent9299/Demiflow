"""Bounded original host domain facts; physical permission stays with 08/14."""
import json

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import UnprovenGC
from demiflow.execution.contracts.recovery_contract import document, identifier, identity, RecoveryContractError

SCHEMA = 'demiflow.artifact_domain_proof.v1'
MAX_BYTES = 1024 * 1024


def bound(max_bytes):
    if type(max_bytes) is not int or not 0 < max_bytes <= MAX_BYTES:
        raise DataflowError('INVALID_CONTRACT', 'Domain fact needs a bounded original byte limit')
    return max_bytes


def key(action_id, store_id, host_id):
    for value in (action_id, store_id, host_id):
        identifier(value)
    return identity(['artifact-domain-proof-v1', action_id, store_id, host_id])


def _pairs(items):
    result = {}
    for name, value in items:
        if name in result:
            raise UnprovenGC('Original domain fact contains duplicate fields')
        result[name] = value
    return result


def validate(db, source_key, raw, size, *, max_bytes):
    """Validate the recorded wire through 16's existing closed DTO grammar."""
    from demiflow.execution.contracts.dataflow_codec import _frame_payload, _validate_payload, _construct_payload
    if type(size) is not int or not 0 < size <= bound(max_bytes) or raw is None:
        raise UnprovenGC('Original domain fact exceeds its bounded read')
    try:
        value = json.loads(raw, object_pairs_hook=_pairs)
        document(value, max_bytes)
        if (type(value) is not dict or set(value) != {'schema', 'action_id', 'store_id', 'host_id', 'challenge_ref', 'proof'}
                or value['schema'] != SCHEMA
                or source_key != key(value['action_id'], value['store_id'], value['host_id'])):
            raise UnprovenGC('Domain fact differs from its original source identity')
        if not db.execute('SELECT 1 FROM runtime_actions WHERE action_id=?', (value['action_id'],)).fetchone():
            raise UnprovenGC('Domain fact has no original action')
        challenge = ArtifactRef(**value['challenge_ref'])
        payload = _frame_payload(value['proof'], 'DomainProof')
        _validate_payload(payload, 'DomainProof')
        proof = _construct_payload(payload, 'DomainProof')
        if ((proof.host_id, proof.store_id) != (value['host_id'], value['store_id'])
                or challenge.key != challenge.digest
                or (challenge.store_id, challenge.digest, challenge.size_bytes, challenge.media_type)
                != (proof.store_id, proof.challenge_digest, 32, 'application/octet-stream')):
            raise UnprovenGC('Domain proof differs from its original host, store or challenge')
    except (ValueError, TypeError, KeyError, RecursionError, DataflowError, RecoveryContractError) as exc:
        raise UnprovenGC('Original domain fact has invalid closed metadata') from exc
    return value


def scope_action(db, allocation_scope_id):
    """Return an original scope's action identity, without a recovery grant."""
    identifier(allocation_scope_id)
    if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_artifact_scopes'").fetchone():
        raise UnprovenGC('Domain fact has no original allocation scope')
    row = db.execute('SELECT CASE WHEN length(CAST(s.action_id AS BLOB))<=128 THEN s.action_id END '
        'FROM runtime_artifact_scopes s JOIN runtime_actions a ON a.action_id=s.action_id '
        'WHERE s.scope_id=?', (allocation_scope_id,)).fetchone()
    if row is None or row[0] is None:
        raise UnprovenGC('Domain fact has no bounded original allocation scope and action')
    try:
        return identifier(row[0])
    except RecoveryContractError as exc:
        raise UnprovenGC('Original allocation scope action is invalid') from exc


def read(db, *, store_id, host_id, action_id=None, allocation_scope_id=None, max_bytes):
    """Read the same source fact inside a caller's original transaction."""
    maximum = bound(max_bytes)
    if (action_id is None) == (allocation_scope_id is None):
        raise DataflowError('INVALID_CONTRACT', 'Domain fact needs exactly one original action or scope')
    if allocation_scope_id is not None:
        action_id = scope_action(db, allocation_scope_id)
    source_key = key(action_id, store_id, host_id)
    row = db.execute('SELECT length(CAST(document AS BLOB)), '
        'CASE WHEN length(CAST(document AS BLOB))<=? THEN document END '
        'FROM runtime_sources WHERE action_id=?', (maximum, source_key)).fetchone()
    if row is None:
        raise UnprovenGC('Original action has no recorded host domain proof')
    return validate(db, source_key, row[1], row[0], max_bytes=maximum)
