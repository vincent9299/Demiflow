"""Original object tombstones and scope indexes; physical removal stays in 14."""
from __future__ import annotations

import json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identity, identifier


GC_FIELDS = ('gc_id', 'store_id', 'digest', 'bytes', 'charge_id', 'device', 'inode', 'status',
             'mode', 'allocation_scope_id', 'root_revision', 'physical_proof')
OBJECT_FIELDS = ('store_id', 'digest', 'bytes', 'charge_id', 'mode', 'allocation_scope_id', 'root_revision')


def intent(row):
    value = dict(zip(GC_FIELDS, row))
    value['physical_proof'] = json.loads(value['physical_proof']) if value['physical_proof'] else None
    return value


def where(*, mode=None, action_id=None, mode_column='g.mode'):
    if mode not in (None, 'run_exclusive', 'chunk_object'):
        raise ValueError('Unsupported GC mode')
    terms, values = [], []
    if mode is not None:
        terms.append(mode_column + '=?')
        values.append(mode)
    if action_id is not None:
        identifier(action_id)
        terms.append('EXISTS (SELECT 1 FROM runtime_artifact_scopes s '
                     'WHERE s.scope_id=g.allocation_scope_id AND s.action_id=?)')
        values.append(action_id)
    return ''.join(' AND ' + term for term in terms), tuple(values)


def require_unowned(db, store_id, digest):
    """Publication, membership and tombstone claims serialize in the same DB."""
    if (db.execute('SELECT 1 FROM artifact_owner WHERE store_id=? AND digest=? LIMIT 1',
                   (store_id, digest)).fetchone()
            or db.execute('SELECT 1 FROM runtime_artifact_closure_members m '
                'JOIN runtime_artifact_closures c ON c.operation_id=m.operation_id '
                "WHERE m.store_id=? AND m.digest=? AND c.status!='released' LIMIT 1",
                (store_id, digest)).fetchone()
            or db.execute("SELECT 1 FROM runtime_artifact_closures WHERE store_id=? AND digest=? "
                "AND status!='released' LIMIT 1", (store_id, digest)).fetchone()
            or db.execute('SELECT 1 FROM runtime_dataflow_staging s '
                'LEFT JOIN runtime_dataflow_settlements d USING(reservation_id) '
                'WHERE d.reservation_id IS NULL AND s.store_id=? '
                "AND json_extract(s.publication,'$.digest')=? LIMIT 1", (store_id, digest)).fetchone()
            or db.execute("SELECT 1 FROM runtime_artifact_scope_members WHERE store_id=? AND digest=? "
                          "AND status='live' LIMIT 1", (store_id, digest)).fetchone()):
        raise DataflowError('FENCED', 'GC object still has an original owner or pending publication')


def require_candidate(db, *, scope_id, revision, store_id, digest, charge_id):
    """A query is not authorization: recheck every original producer and role."""
    identifier(scope_id)
    if type(revision) is not int or not 0 < revision < 2**63:
        raise DataflowError('INVALID_CONTRACT', 'Invalid original scope revision')
    row = db.execute('SELECT status,revision,unused_bytes FROM runtime_artifact_scopes WHERE scope_id=?',
                     (scope_id,)).fetchone()
    if row is None or row[0] not in ('closed', 'settled') or row[1:] != (revision, 0):
        raise DataflowError('FENCED', 'GC scope is not at its original closed revision')
    if (not db.execute('SELECT 1 FROM runtime_artifact_scope_members WHERE scope_id=? AND store_id=? '
                       'AND digest=? AND charge_id=?', (scope_id, store_id, digest, charge_id)).fetchone()
            or db.execute("SELECT 1 FROM runtime_artifact_scope_producers WHERE scope_id=? AND status!='retired' LIMIT 1",
                          (scope_id,)).fetchone()
            or db.execute('SELECT 1 FROM runtime_dataflow_staging s LEFT JOIN runtime_dataflow_settlements d '
                          'USING(reservation_id) WHERE s.allocation_scope_id=? AND d.reservation_id IS NULL LIMIT 1',
                          (scope_id,)).fetchone()
            or db.execute('SELECT 1 FROM runtime_artifact_scope_members m JOIN runtime_artifact_scopes s '
                "ON s.scope_id=m.scope_id WHERE m.store_id=? AND m.digest=? AND s.status NOT IN ('closed','settled') LIMIT 1",
                (store_id, digest)).fetchone()):
        raise DataflowError('FENCED', 'GC scope retains a producer or unfinished responsibility')
    require_unowned(db, store_id, digest)


def physical(journal, db, item, proof, *, phase):
    """Validate the original provider witness and actual lock held by 14."""
    from demiflow.execution.storage.lease import (validate_reclamation_binding, journal_identity,
        exclusive_object_here, collector_fact_here)
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.dataflow_codec import _frame_payload, _construct_payload
    from demiflow.execution.journal import artifact_domains
    from demiflow.execution.storage.gc import gc_paths
    original = db.execute('SELECT length(CAST(document AS BLOB)), '
        'CASE WHEN length(CAST(document AS BLOB))<=65536 THEN document END '
        'FROM runtime_sources WHERE action_id=?',
        (identity(['artifact-reclamation-binding-v1', item['store_id']]),)).fetchone()
    if original is None or original[1] is None or not 0 < original[0] <= 65536:
        raise DataflowError('FENCED', 'Object GC lacks its bounded original reclamation binding')
    binding = validate_reclamation_binding(json.loads(original[1], object_pairs_hook=artifact_domains._pairs),
                                          store_id=item['store_id'])
    protocol = journal._dataflow_gc_protocol_row(db)
    if (binding is None or protocol is None or not protocol[2]
            or binding['root_identity']['root_v2'] != journal_identity(protocol)):
        raise DataflowError('FENCED', 'Object GC lacks its original verified provider')
    if not isinstance(proof, dict):
        raise DataflowError('FENCED', 'Object GC lacks its actual physical proof')
    proof = json.loads(document(proof, 65536))
    if (set(proof) != {'schema', 'capability_digest', 'lock_domain', 'object_version', 'creator_host'}
            or proof['schema'] != 'demiflow.object_lease_proof.v1'
            or proof['capability_digest'] != binding['capability_digest']
            or proof['lock_domain'] != identity(['artifact-lock-domain-v1', binding['reclamation_protocol'],
                                               binding['root_identity']['root_v2']])
            or proof['creator_host'] not in binding['root_identity']['host_ids']
            or type(proof['object_version']) is not str or len(proof['object_version']) != 64
            or any(c not in '0123456789abcdef' for c in proof['object_version'])):
        raise DataflowError('FENCED', 'GC physical proof differs from the authenticated provider')
    root = journal.directory / '.dataflow-store'
    fact = artifact_domains.read(db, store_id=item['store_id'], host_id=proof['creator_host'],
                                 allocation_scope_id=item['allocation_scope_id'], max_bytes=65536)
    # 14 holds this process's original challenge observation and root SH. The
    # SQL fact must still agree inside this same fenced mutation transaction.
    observed = collector_fact_here(root, store_id=item['store_id'], host_id=proof['creator_host'])
    if thaw_json(observed) != fact:
        raise DataflowError('FENCED', 'Collector observation differs from its original transaction fact')
    domain = _construct_payload(_frame_payload(fact['proof'], 'DomainProof'), 'DomainProof')
    if (not domain.durable or not domain.online_reclamation
            or domain.namespace_digest != identity([item['store_id'], list(binding['root_identity']['root_v2'])])
            or validate_reclamation_binding(dict(reclamation_protocol=domain.reclamation_protocol,
                root_identity=domain.root_identity, capability_digest=domain.capability_digest),
                store_id=item['store_id']) != binding):
        raise DataflowError('FENCED', 'Collector domain cannot authorize this original reclamation binding')
    old = item.get('physical_proof')
    if old is not None and any(proof[k] != old[k] for k in ('schema','capability_digest','lock_domain','object_version')):
        raise DataflowError('FENCED', 'GC physical object version changed')
    target, quarantine = gc_paths(journal, item)
    if phase == 'prepare':
        if proof['object_version'] != identity(['artifact-object-v1', binding['root_identity']['root_v2'],
                item['store_id'], item['digest'], item['inode'], item['bytes']]):
            raise DataflowError('FENCED', 'GC object inode/size differs from its actual held version')
        held = exclusive_object_here(root, item['store_id'], item['digest'], proof['object_version'], path=target)
    elif phase == 'quarantine':
        if target.exists() or not quarantine.exists():
            raise DataflowError('FENCED', 'GC has no unique actual quarantine')
        held = exclusive_object_here(root, item['store_id'], item['digest'], proof['object_version'], path=quarantine)
    else:
        if target.exists() or quarantine.exists() or item['status'] not in ('quarantined', 'done'):
            raise DataflowError('FENCED', 'GC physical removal is not confirmed')
        held = exclusive_object_here(root, item['store_id'], item['digest'], proof['object_version'], removed=True)
        if not held:
            # Original quarantined intent, immutable object version and the
            # still-held original root lock are all required after an unlink crash.
            from demiflow.execution.storage.lease import shared_here
            held = shared_here(root, binding['root_identity']['root_v2'])
    if not held:
        raise DataflowError('FENCED', 'GC lacks the original held physical lock')
    return document(proof, 65536).decode()
