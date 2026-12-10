"""Bounded original host domain facts; physical permission stays with 08/14."""
import json
from contextlib import contextmanager

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import UnprovenGC
from demiflow.execution.contracts.recovery_contract import document, identifier, identity, RecoveryContractError

SCHEMA = 'demiflow.artifact_domain_proof.v1'
MAX_BYTES = 1024 * 1024
EXTERNAL_CHALLENGE = 'demiflow.external_content_challenge.v1'
EXTERNAL_PUBLICATION = 'demiflow.external_content_challenge_publication.v1'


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
    return _validate_fact(db, source_key, raw, size, max_bytes=max_bytes)[0]


def _validate_fact(db, source_key, raw, size, *, max_bytes):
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
    return value, proof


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
    return _read_fact(db, store_id=store_id, host_id=host_id, action_id=action_id,
                      allocation_scope_id=allocation_scope_id, max_bytes=max_bytes)[0]


def _read_fact(db, *, store_id, host_id, action_id=None, allocation_scope_id=None, max_bytes):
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
    return _validate_fact(db, source_key, row[1], row[0], max_bytes=maximum)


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
    protocol = journal._dataflow_gc_protocol_row(db)
    if (binding is None or protocol is None or not protocol[2]
            or binding['root_identity']['root_v2'] != journal_identity(protocol)):
        raise DataflowError('FENCED', 'Collector lacks its original verified provider')
    fact, domain = _read_fact(db, store_id=store_id, host_id=host_id, action_id=action_id,
                allocation_scope_id=allocation_scope_id, max_bytes=65536)
    observed = collector_fact_here(journal.directory / '.dataflow-store', store_id=store_id, host_id=host_id)
    if thaw_json(observed) != fact:
        raise DataflowError('FENCED', 'Collector observation differs from its original transaction fact')
    if (not domain.durable or not domain.online_reclamation
            or domain.namespace_digest != identity([store_id, list(binding['root_identity']['root_v2'])])
            or validate_reclamation_binding(dict(reclamation_protocol=domain.reclamation_protocol,
                root_identity=domain.root_identity, capability_digest=domain.capability_digest),
                store_id=store_id) != binding):
        raise DataflowError('FENCED', 'Collector domain cannot authorize this original reclamation binding')


def _external_maximum(bounds):
    from demiflow.execution.contracts.dataflow import Bounds
    if type(bounds) is not Bounds:
        raise DataflowError('INVALID_CONTRACT', 'External facts require original Bounds')
    return min(bounds.max_control_bytes, bounds.max_state_bytes, 65536)


def _source(db, source_key, maximum, *, memory_admission=None):
    """Reject large original metadata in SQLite, before materializing its text."""
    identifier(source_key)
    if memory_admission is not None:
        size = db.execute('SELECT length(CAST(document AS BLOB)) FROM runtime_sources WHERE action_id=?',
                          (source_key,)).fetchone()
        if size is None:
            return None
        if type(size[0]) is not int or not 0 < size[0] <= maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Original external fact exceeds its metadata ceiling')
        memory_admission.reserve_raw(size[0])
        maximum = min(maximum, size[0])
    row = db.execute('SELECT length(CAST(document AS BLOB)), '
        'CASE WHEN length(CAST(document AS BLOB))<=? THEN document END '
        'FROM runtime_sources WHERE action_id=?', (maximum, source_key)).fetchone()
    if row is None:
        return None
    if row[1] is None or not 0 < row[0] <= maximum:
        raise DataflowError('BUDGET_EXCEEDED', 'Original external fact exceeds its metadata ceiling')
    try:
        if memory_admission is not None:
            return memory_admission.decode(row[1], object_pairs_hook=_pairs)
        return json.loads(row[1], object_pairs_hook=_pairs)
    except (ValueError, RecursionError) as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'Invalid original external fact') from exc


def _external_sealed(journal, action_id, occurrence_id, declaration, bounds, *, target_identity=None):
    from demiflow.objects import validate_external_content_declaration
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    from demiflow.execution.outputs.sinks import write_external_content_declarations
    identifier(action_id)
    identifier(occurrence_id)
    maximum = _external_maximum(bounds)
    declared = thaw_json(validate_external_content_declaration(declaration))
    document(declared, maximum)
    sealed = load_execution_plan(journal.directory, action_id,
                                 _max_carrier_bytes=bounds.max_control_bytes)
    node = next((node for node in sealed['graph'].nodes if node.occurrence_id == occurrence_id), None)
    if node is None:
        raise DataflowError('FENCED', 'External content has no matching original sealed occurrence')
    readers = (node.kernel.configuration.get('external_content_stores', ())
               if node.kernel.configuration.get('material_output') is True else ())
    writers = write_external_content_declarations(node.kernel)
    if declared not in [thaw_json(value) for value in (*readers, *writers)]:
        raise DataflowError('FENCED', 'External content has no matching original sealed occurrence')
    if target_identity is not None and (not writers
            or thaw_json(node.kernel.configuration['target']) != target_identity):
        raise DataflowError('FENCED', 'External publication differs from its original sealed target')
    return declared, sealed['facts'], sealed['physical'].bounds


def _external_current(db, action_id, facts, maximum, *, memory_admission=None):
    if (_source(db, action_id + '-dataflow-sealed', maximum, memory_admission=memory_admission) != facts
            or not db.execute('SELECT 1 FROM runtime_actions WHERE action_id=?', (action_id,)).fetchone()):
        raise DataflowError('FENCED', 'External content changed its original sealed action')


def _challenge_key(action_id, occurrence_id, declaration):
    return identity(['external-content-challenge-v1', action_id, occurrence_id, declaration])


def _publication_key(operation_id):
    return identity(['external-content-challenge-publication-v1', operation_id])


def _challenge_reference_key(action_id, declaration, challenge_ref):
    return identity(['external-content-challenge-reference-v1', action_id, declaration, challenge_ref])


def _immutable_source(db, source_key, value, maximum):
    raw = document(value, maximum).decode()
    prior = _source(db, source_key, maximum)
    if prior is not None and prior != value:
        raise DataflowError('FENCED', 'Original external source identity changed')
    db.execute('INSERT OR IGNORE INTO runtime_sources(action_id,document) VALUES (?,?)', (source_key, raw))


def _challenge_intent(value, operation_id, maximum):
    from hashlib import sha256
    from pathlib import Path
    from demiflow.objects import validate_external_content_declaration
    from demiflow.execution.contracts.dataflow import thaw_json
    if (type(value) is not dict or set(value) != {'schema', 'operation_id', 'action_id', 'occurrence_id',
            'declaration', 'nonce_hex', 'challenge_ref', 'pending_name'} or value['schema'] != EXTERNAL_CHALLENGE
            or value['operation_id'] != operation_id):
        raise DataflowError('FENCED', 'Missing original external challenge intent')
    identifier(value['action_id'])
    identifier(value['occurrence_id'])
    declared = thaw_json(validate_external_content_declaration(value['declaration']))
    nonce = value['nonce_hex']
    if (type(nonce) is not str or len(nonce) != 64 or any(c not in '0123456789abcdef' for c in nonce)
            or _challenge_key(value['action_id'], value['occurrence_id'], declared) != operation_id):
        raise DataflowError('FENCED', 'Original external challenge changed its nonce or source')
    digest = sha256(bytes.fromhex(nonce)).hexdigest()
    reference = dict(uri=(Path(declared['store_identity']['directory']) / digest[:2] / digest).as_uri(), sha256=digest)
    if (value['challenge_ref'] != reference
            or value['pending_name'] != '.pending-demiflow-challenge-' + operation_id):
        raise DataflowError('FENCED', 'External challenge differs from its original paths')
    document(value, maximum)
    return value


def _external_observation(journal, intent, maximum):
    from demiflow.execution.storage.owned_content import external_challenge_here
    from demiflow.execution.contracts.dataflow import thaw_json
    observed = thaw_json(external_challenge_here(journal.directory, operation_id=intent['operation_id']))
    return _validate_external_observation(observed, intent, maximum)


def _validate_external_observation(observed, intent, maximum):
    if (type(observed) is not dict or set(observed) != {'declaration', 'challenge_ref', 'namespace_digest',
            'physical_version', 'pending_absent'} or observed['declaration'] != intent['declaration']
            or observed['challenge_ref'] != intent['challenge_ref'] or observed['pending_absent'] is not True):
        raise DataflowError('FENCED', 'External challenge lacks its actual original publication context')
    version, digest = observed['physical_version'], observed['namespace_digest']
    if (type(version) is not dict or set(version) != {'dev', 'ino', 'size', 'mtime_ns', 'ctime_ns'}
            or any(type(v) is not int or not 0 <= v < 2**63 for v in version.values()) or version['size'] != 32
            or type(digest) is not str or len(digest) != 64 or any(c not in '0123456789abcdef' for c in digest)):
        raise DataflowError('FENCED', 'External challenge lacks a bounded actual namespace and version')
    document(observed, maximum)
    return observed


def _external_publication(db, intent, maximum):
    value = _source(db, _publication_key(intent['operation_id']), maximum)
    if value is None:
        _challenge_charge(db, intent['operation_id'], 64)
        return None
    if (type(value) is not dict or set(value) != {'schema', 'operation_id', 'declaration', 'challenge_ref',
            'namespace_digest', 'physical_version', 'pending_absent'}
            or value['schema'] != EXTERNAL_PUBLICATION or value['operation_id'] != intent['operation_id']):
        raise DataflowError('FENCED', 'Original external publication has invalid metadata')
    _validate_external_observation({k: v for k, v in value.items() if k not in ('schema', 'operation_id')}, intent, maximum)
    _challenge_charge(db, intent['operation_id'], 32)
    return value


def _challenge_charge(db, operation_id, expected):
    row = db.execute('SELECT amount,request_binding FROM runtime_reservations '
        "WHERE name='artifact_staging_bytes' AND reservation_id=?", (operation_id,)).fetchone()
    if row != (expected, None):
        raise DataflowError('FENCED', 'External challenge lost its original storage charge')


def external_challenge_charge_is_settled(db, operation_id, *, maximum):
    """Recognize permanently charged provider bytes for original run GC.

    Only the complete original 32-byte publication proves that its pending
    file is gone. This does not refund or authorize deletion of provider data.
    An unfinished 64-byte intent, unknown charge or invalid history still
    blocks collection. Reads stay inside the existing external fact envelope.
    """
    maximum = min(bound(maximum), 65536)
    try:
        value = _source(db, operation_id, maximum)
        if type(value) is not dict or value.get('schema') != EXTERNAL_CHALLENGE:
            return False
        intent = _challenge_intent(value, operation_id, maximum)
        if (_external_publication(db, intent, maximum) is None
                or not db.execute('SELECT 1 FROM runtime_actions WHERE action_id=?',
                                  (intent['action_id'],)).fetchone()
                or _source(db, intent['action_id'] + '-dataflow-sealed', maximum) is None):
            return False
        return True
    except (DataflowError, RecoveryContractError, UnprovenGC, ValueError, TypeError, KeyError, RecursionError):
        return False


def prepare_external_challenge(journal, fence, *, action_id, occurrence_id, declaration, bounds):
    """Persist the original nonce and admit both files before any provider IO."""
    from hashlib import sha256
    from pathlib import Path
    import secrets
    from demiflow.execution.contracts.dataflow import _freeze_json
    declared, facts, original_bounds = _external_sealed(journal, action_id, occurrence_id, declaration, bounds)
    maximum = _external_maximum(bounds)
    operation_id = _challenge_key(action_id, occurrence_id, declared)
    with journal.execution_guard(fence) as db:
        _external_current(db, action_id, facts, bounds.max_control_bytes)
        prior = _source(db, operation_id, maximum)
        if prior is not None:
            value = _challenge_intent(prior, operation_id, maximum)
            _external_publication(db, value, maximum)
            _immutable_source(db, _challenge_reference_key(action_id, declared, value['challenge_ref']),
                              dict(operation_id=operation_id), maximum)
            return _freeze_json(value, 'Original external challenge')
        if not db.execute('SELECT 1 FROM runtime_actions WHERE action_id=? AND result IS NULL',
                          (action_id,)).fetchone():
            raise DataflowError('FENCED', 'Completed action cannot admit a new external challenge')
        nonce = secrets.token_bytes(32)
        digest = sha256(nonce).hexdigest()
        value = dict(schema=EXTERNAL_CHALLENGE, operation_id=operation_id, action_id=action_id,
            occurrence_id=occurrence_id, declaration=declared, nonce_hex=nonce.hex(),
            challenge_ref=dict(uri=(Path(declared['store_identity']['directory']) / digest[:2] / digest).as_uri(),
                               sha256=digest), pending_name='.pending-demiflow-challenge-' + operation_id)
        raw = document(_challenge_intent(value, operation_id, maximum), maximum).decode()
        journal.reserve_budgets_in_transaction(db, operation_id,
            {'artifact_staging_bytes': (64, original_bounds.max_spill_bytes)})
        db.execute('INSERT INTO runtime_sources(action_id,document) VALUES (?,?)', (operation_id, raw))
        _immutable_source(db, _challenge_reference_key(action_id, declared, value['challenge_ref']),
                          dict(operation_id=operation_id), maximum)
    return _freeze_json(value, 'Original external challenge')


def settle_external_challenge(journal, fence, *, operation_id, bounds):
    """Release only the actual gone pending file; permanent provider bytes stay U."""
    maximum = _external_maximum(bounds)
    with journal._connection() as db:
        intent = _challenge_intent(_source(db, operation_id, maximum), operation_id, maximum)
    _, facts, _ = _external_sealed(journal, intent['action_id'], intent['occurrence_id'], intent['declaration'], bounds)
    with journal.execution_guard(fence) as db:
        _external_current(db, intent['action_id'], facts, bounds.max_control_bytes)
        if _source(db, operation_id, maximum) != intent:
            raise DataflowError('FENCED', 'External challenge intent changed before settlement')
        _settle_external_challenge(journal, db, intent, maximum)


def _settle_external_challenge(journal, db, intent, maximum):
    operation_id = intent['operation_id']
    prior = _external_publication(db, intent, maximum)
    observed = _external_observation(journal, intent, maximum)
    value = dict(schema=EXTERNAL_PUBLICATION, operation_id=operation_id, **observed)
    if prior is not None:
        if prior != value:
            raise DataflowError('FENCED', 'External challenge publication changed its original physical version')
        return
    db.execute("UPDATE runtime_reservations SET amount=32 WHERE name='artifact_staging_bytes' AND reservation_id=?",
               (operation_id,))
    changed = db.execute("UPDATE runtime_budgets SET consumed=consumed-32 "
                         "WHERE name='artifact_staging_bytes' AND consumed>=64").rowcount
    if changed != 1:
        raise DataflowError('FENCED', 'External challenge has no original aggregate charge')
    journal._storage_usage(db)
    db.execute('INSERT INTO runtime_sources(action_id,document) VALUES (?,?)',
               (_publication_key(operation_id), document(value, maximum).decode()))


@contextmanager
def external_challenge_publication(journal, fence, *, operation_id, bounds):
    """Keep original writer custody from permission through physical publication.

    None permits the original 64-byte intent. A published fact permits only
    reinspection, never recreation of missing final or temporary bytes. The
    caller keeps 14's actual read handles and observation alive through exit.
    """
    from demiflow.execution.contracts.dataflow import _freeze_json
    maximum = _external_maximum(bounds)
    with journal._connection() as db:
        intent = _challenge_intent(_source(db, operation_id, maximum), operation_id, maximum)
    _, facts, _ = _external_sealed(journal, intent['action_id'], intent['occurrence_id'], intent['declaration'], bounds)
    with journal.execution_guard(fence) as db:
        _external_current(db, intent['action_id'], facts, bounds.max_control_bytes)
        if _source(db, operation_id, maximum) != intent:
            raise DataflowError('FENCED', 'External challenge intent changed before physical publication')
        prior = _external_publication(db, intent, maximum)
        yield None if prior is None else _freeze_json(prior, 'Original external publication')
        _settle_external_challenge(journal, db, intent, maximum)


def _external_proof(value):
    from demiflow.execution.contracts.dataflow import DomainProof
    if type(value) is not DomainProof:
        raise DataflowError('INVALID_CONTRACT', 'External binding requires the original DomainProof')
    if not value.durable or value.online_reclamation:
        raise DataflowError('FENCED', 'Persistent external read proof cannot grant engine reclamation')
    return value


def _external_key(provider, proof):
    return identity(['external-content-domain-proof-v1', provider, proof.store_id,
                     proof.host_id, proof.namespace_digest, proof.challenge_digest])


def _external_link_key(action_id, occurrence_id, provider, store_identity, host_id):
    return identity(['external-content-occurrence-binding-v1', action_id, occurrence_id,
                     provider, store_identity, host_id])


def _external_binding(db, source_key, maximum, *, memory_admission=None):
    """Read a registered provider fact, retaining its original sealed provenance."""
    from dataclasses import asdict
    from demiflow.objects import ObjectRef, validate_external_content_declaration
    from demiflow.execution.contracts.dataflow import DomainProof, thaw_json
    value = _source(db, source_key, maximum, memory_admission=memory_admission)
    if (type(value) is not dict or set(value) != {'schema', 'action_id', 'occurrence_id', 'operation_id',
            'provider', 'store_identity', 'declaration', 'proof', 'challenge_ref', 'sealed_digest'}
            or value['schema'] != 'demiflow.external_content_binding.v1'):
        raise DataflowError('FENCED', 'Missing registered original external binding')
    declared = thaw_json(validate_external_content_declaration(value['declaration']))
    proof = _external_proof(DomainProof(**value['proof']))
    challenge = ObjectRef(**value['challenge_ref'])
    if (source_key != _external_key(value['provider'], proof)
            or value['provider'] != declared['provider'] or value['store_identity'] != declared['store_identity']
            or proof.store_id != declared['store_identity']['store_id'] or proof.challenge_digest != challenge.sha256):
        raise DataflowError('FENCED', 'External binding differs from its original provider identity')
    intent = _challenge_intent(_source(db, value['operation_id'], maximum,
        memory_admission=memory_admission), value['operation_id'], maximum)
    published = _source(db, _publication_key(value['operation_id']), maximum, memory_admission=memory_admission)
    if (value['action_id'] != intent['action_id'] or value['declaration'] != intent['declaration']
            or value['challenge_ref'] != intent['challenge_ref'] or type(published) is not dict
            or set(published) != {'schema', 'operation_id', 'declaration', 'challenge_ref',
                                  'namespace_digest', 'physical_version', 'pending_absent'}
            or published['schema'] != EXTERNAL_PUBLICATION or published['operation_id'] != value['operation_id']
            or published['declaration'] != declared or published['challenge_ref'] != asdict(challenge)
            or published['namespace_digest'] != proof.namespace_digest or published['pending_absent'] is not True):
        raise DataflowError('FENCED', 'External binding lost its actual original challenge publication')
    _challenge_charge(db, value['operation_id'], 32)
    return value


def register_external_content_binding(journal, fence, *, action_id, occurrence_id,
                                      declaration, proof, challenge_ref, bounds):
    """Record 08's original host result while 14 still holds the verified domain."""
    from dataclasses import asdict
    from demiflow.objects import ObjectRef
    declared, facts, _ = _external_sealed(journal, action_id, occurrence_id, declaration, bounds)
    proof = _external_proof(proof)
    maximum = _external_maximum(bounds)
    if (type(challenge_ref) is not ObjectRef or proof.store_id != declared['store_identity']['store_id']
            or proof.challenge_digest != challenge_ref.sha256):
        raise DataflowError('FENCED', 'External proof differs from its original challenge')
    challenge = asdict(challenge_ref)
    with journal.execution_guard(fence) as db:
        _external_current(db, action_id, facts, bounds.max_control_bytes)
        index = _source(db, _challenge_reference_key(action_id, declared, challenge), maximum)
        if type(index) is not dict or set(index) != {'operation_id'}:
            raise DataflowError('FENCED', 'External proof has no original admitted challenge')
        operation_id = index['operation_id']
        intent = _challenge_intent(_source(db, operation_id, maximum), operation_id, maximum)
        if (intent['action_id'] != action_id or intent['declaration'] != declared or intent['challenge_ref'] != challenge):
            raise DataflowError('FENCED', 'External proof changed its original challenge provenance')
        observed = _external_observation(journal, intent, maximum)
        if (_source(db, _publication_key(operation_id), maximum)
                != dict(schema=EXTERNAL_PUBLICATION, operation_id=operation_id, **observed)
                or observed['namespace_digest'] != proof.namespace_digest):
            raise DataflowError('FENCED', 'External domain has no matching settled actual publication')
        _challenge_charge(db, operation_id, 32)
        source_key = _external_key(declared['provider'], proof)
        prior = _source(db, source_key, maximum)
        value = dict(schema='demiflow.external_content_binding.v1', action_id=action_id,
            occurrence_id=occurrence_id, operation_id=operation_id, provider=declared['provider'],
            store_identity=declared['store_identity'], declaration=declared, proof=asdict(proof),
            challenge_ref=challenge, sealed_digest=identity(facts))
        if prior is not None:
            # Another original occurrence can use the same proved immutable
            # domain. Its link adds provenance; the original origin stays put.
            original = _external_binding(db, source_key, maximum)
            if any(original[name] != value[name] for name in value if name != 'occurrence_id'):
                raise DataflowError('FENCED', 'External domain proof changed its original provider or source')
        else:
            _immutable_source(db, source_key, value, maximum)
        link = dict(schema='demiflow.external_content_binding_link.v1', action_id=action_id,
                    occurrence_id=occurrence_id, binding_key=source_key, host_id=proof.host_id,
                    provider=declared['provider'], store_identity=declared['store_identity'], sealed_digest=identity(facts))
        _immutable_source(db, _external_link_key(action_id, occurrence_id,
            declared['provider'], declared['store_identity'], proof.host_id), link, maximum)


def external_content_binding(journal, reference, *, bounds):
    """Locate the exact original persistent dependency; never inspect a URI."""
    from dataclasses import asdict
    from demiflow.execution.contracts.dataflow import ExternalContent, _freeze_json
    if type(reference) is ExternalContent and reference.provider == 'run_owned_sha256_v1':
        from .owned_content_facts import binding
        return binding(journal, reference, bounds=bounds)
    if type(reference) is not ExternalContent or reference.retention != 'provider_persistent':
        raise DataflowError('FENCED', 'External dependency requires its original persistent provider')
    maximum = _external_maximum(bounds)
    with journal._connection() as db:
        db.execute('BEGIN')
        value = _external_binding(db, _external_key(reference.provider, reference.domain), maximum)
        facts = _source(db, value['action_id'] + '-dataflow-sealed', bounds.max_control_bytes)
        if facts is None or identity(facts) != value['sealed_digest']:
            raise DataflowError('FENCED', 'External dependency lost its original sealed provenance')
    if (value['proof'] != asdict(reference.domain) or value['provider'] != reference.provider
            or value['store_identity']['store_id'] != reference.store_id):
        raise DataflowError('FENCED', 'External dependency differs from its original domain proof')
    return _freeze_json(value, 'Original external content binding')


def worker_external_binding(journal, *, action_id, occurrence_id, host_id, provider, store_identity,
                            bounds, memory_admission):
    """Read the binding for this authenticated work's actual lease host."""
    from demiflow.execution.contracts.dataflow import _freeze_json, thaw_json
    from demiflow.objects import validate_external_content_declaration
    declaration = dict(provider=provider, store_identity=store_identity, retention='provider_persistent')
    declared = thaw_json(validate_external_content_declaration(declaration))
    for name in (action_id, occurrence_id, host_id):
        identifier(name)
    if memory_admission is None:
        raise DataflowError('FENCED', 'External binding read requires its original control memory admission')
    maximum = _external_maximum(bounds)
    with journal._connection() as db:
        db.execute('BEGIN')
        value = _occurrence_external_binding(db, action_id=action_id, occurrence_id=occurrence_id,
            host_id=host_id, declared=declared, maximum=maximum, bounds=bounds,
            memory_admission=memory_admission)
    result = {name: value[name] for name in ('provider', 'store_identity', 'proof')}
    memory_admission.admit_value(result)
    return _freeze_json(result, 'Original worker external content binding')


def _occurrence_external_binding(db, *, action_id, occurrence_id, host_id, declared,
                                 maximum, bounds, memory_admission):
    """Read the same registered occurrence/host provenance for either caller."""
    facts = _source(db, action_id + '-dataflow-sealed', bounds.max_control_bytes,
                    memory_admission=memory_admission)
    if facts is None or not db.execute('SELECT 1 FROM runtime_actions WHERE action_id=?', (action_id,)).fetchone():
        raise DataflowError('FENCED', 'External binding lost its original sealed action')
    link = _source(db, _external_link_key(action_id, occurrence_id, declared['provider'],
        declared['store_identity'], host_id), maximum, memory_admission=memory_admission)
    expected = dict(schema='demiflow.external_content_binding_link.v1', action_id=action_id,
                    occurrence_id=occurrence_id, host_id=host_id, provider=declared['provider'],
                    store_identity=declared['store_identity'], sealed_digest=identity(facts))
    if type(link) is not dict or set(link) != {*expected, 'binding_key'} or any(
            link[name] != value for name, value in expected.items()):
        raise DataflowError('FENCED', 'External binding has no original occurrence and admitted host')
    value = _external_binding(db, link['binding_key'], maximum, memory_admission=memory_admission)
    if (value['proof']['host_id'] != host_id or value['declaration'] != declared
            or value['action_id'] != action_id or value['sealed_digest'] != link['sealed_digest']):
        raise DataflowError('FENCED', 'External binding differs from its original action or host')
    return value


class _PublicationRead:
    """Bound the one Driver query's retained metadata and decode workspace."""
    def __init__(self, bounds, retained):
        self.bounds, self.retained = bounds, retained

    def _admit(self, size):
        from demiflow.execution.contracts.record_codec import admit_workspace
        admit_workspace(self.retained + size, self.bounds)

    def reserve_raw(self, size):
        self._admit(4096 + 6 * size)

    def decode(self, raw, *, object_pairs_hook=None):
        from demiflow.execution.contracts.record_codec import raw_workspace
        from demiflow.execution.contracts.control_memory import json_memory
        self._admit(6 * len(raw) + 3 * raw_workspace(raw.encode(), typed=False))
        value = json.loads(raw, object_pairs_hook=object_pairs_hook)
        # Keep every intermediate document charged until this bounded call
        # returns, even when a helper can release one earlier.
        self.retained += json_memory(value, maximum=self.bounds.max_resident_bytes)
        self._admit(0)
        return value

    def admit_value(self, value):
        from demiflow.execution.contracts.control_memory import json_memory
        self._admit(3 * json_memory(value, maximum=self.bounds.max_resident_bytes))


def external_publication_binding(journal, fence, *, parent_action_id, scope_action_id,
                                 occurrence_id, target_identity, provider, store_identity,
                                 host_id, bounds):
    """Select already proved Driver content for the original WriteOp child.

    14 supplies the host observed by 08 immediately before this query. A host
    name alone grants nothing: its original occurrence/domain registration,
    actual challenge publication, sealed target and child parent must agree.
    No GC capability, Worker work or business factory is required or created.
    """
    from demiflow.execution.contracts.dataflow import thaw_json, _freeze_json
    from demiflow.execution.contracts.control_memory import json_memory
    maximum = _external_maximum(bounds)
    for value in (parent_action_id, scope_action_id, occurrence_id, host_id):
        identifier(value)
    target_identity = thaw_json(target_identity)
    declared, facts, _ = _external_sealed(journal, parent_action_id, occurrence_id,
        dict(provider=provider, store_identity=store_identity, retention='provider_persistent'),
        bounds, target_identity=target_identity)
    original = journal.native_recovery_commit_scope(fence, scope_action_id, bounds=bounds)
    declaration = original['declaration']
    if (original['parent_action_id'] != parent_action_id or declaration.get('schema') != 'demiflow.write.v1'
            or declaration.get('node_id') != occurrence_id or declaration.get('sink_id') != occurrence_id
            or declaration.get('target') != target_identity or declaration.get('no_effect') is not None):
        raise DataflowError('FENCED', 'External publication has no original child scope and target')
    memory = _PublicationRead(bounds, 4096 + json_memory(original, maximum=bounds.max_resident_bytes)
                              + json_memory(facts, maximum=bounds.max_resident_bytes))
    memory._admit(0)
    with journal._execution_read(fence) as db:
        _external_current(db, parent_action_id, facts, bounds.max_control_bytes, memory_admission=memory)
        value = _occurrence_external_binding(db, action_id=parent_action_id, occurrence_id=occurrence_id,
            host_id=host_id, declared=declared, maximum=maximum, bounds=bounds, memory_admission=memory)
        result = {name: value[name] for name in ('provider', 'store_identity', 'proof')}
        memory.admit_value(result)
        return _freeze_json(result, 'Original Driver external publication binding')
