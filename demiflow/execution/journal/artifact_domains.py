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


def reclamation_binding(db, *, store_id):
    """Read the original provider binding with a SQL byte cap before decoding."""
    from demiflow.execution.storage.lease import validate_reclamation_binding
    identifier(store_id)
    row = db.execute('SELECT length(CAST(document AS BLOB)), '
        'CASE WHEN length(CAST(document AS BLOB))<=65536 THEN document END '
        'FROM runtime_sources WHERE action_id=?',
        (identity(['artifact-reclamation-binding-v1', store_id]),)).fetchone()
    if row is None or row[1] is None or not 0 < row[0] <= 65536:
        raise DataflowError('FENCED', 'Missing bounded original reclamation binding')
    binding = validate_reclamation_binding(json.loads(row[1], object_pairs_hook=_pairs), store_id=store_id)
    if binding is None:
        raise DataflowError('FENCED', 'Missing original reclamation capability')
    return binding


def require_collector(journal, db, *, binding, store_id, host_id,
                      action_id=None, allocation_scope_id=None):
    """Recheck 14's actually held observation inside the original transaction."""
    from demiflow.execution.storage.lease import collector_fact_here, validate_reclamation_binding, journal_identity
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.dataflow_codec import _frame_payload, _construct_payload
    protocol = journal._dataflow_gc_protocol_row(db)
    if (binding is None or protocol is None or not protocol[2]
            or binding['root_identity']['root_v2'] != journal_identity(protocol)):
        raise DataflowError('FENCED', 'Collector lacks its original verified provider')
    fact = read(db, store_id=store_id, host_id=host_id, action_id=action_id,
                allocation_scope_id=allocation_scope_id, max_bytes=65536)
    observed = collector_fact_here(journal.directory / '.dataflow-store', store_id=store_id, host_id=host_id)
    if thaw_json(observed) != fact:
        raise DataflowError('FENCED', 'Collector observation differs from its original transaction fact')
    domain = _construct_payload(_frame_payload(fact['proof'], 'DomainProof'), 'DomainProof')
    if (not domain.durable or not domain.online_reclamation
            or domain.namespace_digest != identity([store_id, list(binding['root_identity']['root_v2'])])
            or validate_reclamation_binding(dict(reclamation_protocol=domain.reclamation_protocol,
                root_identity=domain.root_identity, capability_digest=domain.capability_digest),
                store_id=store_id) != binding):
        raise DataflowError('FENCED', 'Collector domain cannot authorize this original reclamation binding')
