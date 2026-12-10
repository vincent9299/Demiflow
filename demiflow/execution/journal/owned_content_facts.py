"""Run-owned external content in the original private artifact authority.

The existing artifact row remains the only byte charge. A typed binding records
which already registered object the material refers to; it never adopts a URI,
creates a file, or derives physical deletion authority from a retention label.
"""
from pathlib import Path
import json

from demiflow.execution.contracts.dataflow import Bounds, ExternalContent, _freeze_json
from demiflow.execution.contracts.dataflow_codec import encode_record_material_reference
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identifier, identity

SCHEMA = 'demiflow.run-owned-content-binding.v1'
PROVIDER = 'run_owned_sha256_v1'
MAXIMUM = 32768


def migrate(db):
    """Extend existing registrations without granting old rows new authority."""
    columns = {row[1] for row in db.execute('PRAGMA table_info(runtime_artifacts)')}
    for name in ('external_identity', 'external_binding', 'external_reclamation'):
        if name not in columns:
            db.execute('ALTER TABLE runtime_artifacts ADD COLUMN ' + name + ' TEXT')
    db.execute('CREATE UNIQUE INDEX IF NOT EXISTS artifact_external_identity '
               'ON runtime_artifacts(external_identity) WHERE external_identity IS NOT NULL')


def reference_identity(reference):
    """Identify only the fixed run-owned typed format, never arbitrary URIs."""
    if (type(reference) is not ExternalContent or reference.provider != PROVIDER
            or reference.retention != 'engine_owned' or reference.domain.online_reclamation):
        raise DataflowError('FENCED', 'Content lacks the original run-owned provider')
    return identity(encode_record_material_reference(reference))


def _maximum(bounds):
    if type(bounds) is not Bounds:
        raise DataflowError('INVALID_CONTRACT', 'Owned content requires original finite Bounds')
    return min(MAXIMUM, bounds.max_control_bytes, bounds.max_state_bytes)


def _decode(raw, bounds, *, maximum=None, container=dict):
    """Admit one SQL-bounded document before decoding its original metadata."""
    from demiflow.execution.contracts.record_codec import admit_workspace, raw_workspace
    from .artifact_domains import _pairs
    from demiflow.execution.contracts.errors import UnprovenGC
    if type(raw) is not str:
        raise DataflowError('CORRUPT_ARTIFACT', 'Owned metadata must be original JSON text')
    encoded = raw.encode()
    if not 0 < len(encoded) <= (maximum if maximum is not None else _maximum(bounds)):
        raise DataflowError('BUDGET_EXCEEDED', 'Owned metadata exceeds its original byte bound')
    try:
        admit_workspace(4096 + 6 * len(encoded) + 3 * raw_workspace(encoded, typed=False), bounds)
        value = json.loads(raw, object_pairs_hook=_pairs)
    except (ValueError, TypeError, RecursionError, UnprovenGC) as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'Owned metadata is not original closed JSON') from exc
    if type(value) is not container:
        raise DataflowError('CORRUPT_ARTIFACT', 'Owned metadata has an invalid original container')
    return value


def _resource(db, resource):
    if (type(resource) is not dict or set(resource) != {'root_id', 'logical_root', 'physical_root', 'run_id'}
            or any(type(value) is not str for value in resource.values())):
        raise DataflowError('FENCED', 'Owned content requires its original registered root')
    document(resource, 8192)
    row = db.execute('SELECT CASE WHEN length(CAST(logical_root AS BLOB))<=4096 THEN logical_root END,'
                     'CASE WHEN length(CAST(physical_root AS BLOB))<=8192 THEN physical_root END,'
                     'CASE WHEN length(CAST(run_id AS BLOB))<=128 THEN run_id END '
                     'FROM runtime_object_roots WHERE root_id=?',
                     (resource['root_id'],)).fetchone()
    if (row != tuple(resource[key] for key in ('logical_root', 'physical_root', 'run_id'))
            or db.execute("SELECT json_extract(document,'$.run_id') FROM runtime_identity").fetchone()
            != (resource['run_id'],)):
        raise DataflowError('FENCED', 'Owned content differs from the original root and run')


def _physical_version(value, size):
    if (type(value) is not dict or set(value) != {'dev', 'ino', 'size', 'mtime_ns', 'ctime_ns'}
            or any(type(item) is not int or not 0 <= item < 2**63 for item in value.values())
            or value['size'] != size):
        raise DataflowError('FENCED', 'Owned content has no exact original physical version')
    return value


def _sealed_store(db, action_id, artifact_store_id, bounds):
    # The original seal belongs to the run's control budget. A retained
    # object's lookup window bounds the scalar projection, not that seal.
    row = db.execute('SELECT CASE WHEN length(CAST(document AS BLOB))<='
                     "(SELECT json_extract(document,'$.limits.max_control_bytes') FROM runtime_identity) "
                     'AND json_valid(document) '
                     'THEN CASE WHEN json_type(document,\'$.physical_ref.store_id\')=\'text\' '
                     'AND length(json_extract(document,\'$.physical_ref.store_id\'))<=? '
                     'THEN json_extract(document,\'$.physical_ref.store_id\') END END '
                     'FROM runtime_sources WHERE action_id=?',
                     (min(128, bounds.max_control_bytes), action_id + '-dataflow-sealed')).fetchone()
    if row != (artifact_store_id,):
        raise DataflowError('FENCED', 'Owned content has no original sealed artifact store')


def _shape(action_id, resource, reference, fact, content_identity, artifact_store_id, bounds):
    from demiflow.execution.contracts.record_codec import admit_workspace, metadata_bytes
    identifier(action_id)
    identifier(artifact_store_id)
    key = reference_identity(reference)
    maximum = _maximum(bounds)
    if (type(fact) is not dict or set(fact) != {'path', 'bytes', 'sha256'}
            or type(fact['path']) is not str or len(fact['path']) > 8192
            or type(fact['bytes']) is not int or not 0 <= fact['bytes'] <= 64 * 1024**2
            or fact['bytes'] != reference.size_bytes or fact['sha256'] != reference.object_ref['sha256']):
        raise DataflowError('FENCED', 'Owned content differs from the original registered file')
    if (type(resource) is not dict or set(resource) != {'root_id', 'logical_root', 'physical_root', 'run_id'}
            or any(type(value) is not str for value in resource.values())
            or type(content_identity) is not dict
            or set(content_identity) != {'directory', 'read_domain', 'domain_id', 'store_id', 'layout'}
            or type(content_identity['directory']) is not str or len(content_identity['directory']) > 8192
            or content_identity['read_domain'] not in ('host', 'shared')
            or type(content_identity['domain_id']) not in (str, type(None))
            or content_identity['layout'] != 'sha256_prefix2' or reference.store_id != resource.get('root_id')):
        raise DataflowError('FENCED', 'Owned content differs from its original namespace')
    identifier(content_identity['store_id'])
    root, directory = Path(resource['physical_root']), Path(content_identity['directory'])
    if (not root.is_absolute() or not directory.is_absolute() or '..' in directory.parts
            or not directory.is_relative_to(root)):
        raise DataflowError('FENCED', 'Owned content leaves the original namespace')
    components = directory.relative_to(root).parts
    if len(components) != 2 or components[0] not in (action_id, action_id + '-stream'):
        raise DataflowError('FENCED', 'Owned content has no original action and sink directory')
    identifier(components[1])
    target = directory / fact['sha256'][:2] / fact['sha256']
    expected = Path('materializations') / ('@objects-' + resource['root_id']) / target.relative_to(root)
    if reference.object_ref['uri'] != target.as_uri() or fact['path'] != str(expected):
        raise DataflowError('FENCED', 'Owned material URI differs from its exact registered object')
    value = dict(schema=SCHEMA, action_id=action_id, resource=resource,
        reference=encode_record_material_reference(reference), fact=fact, content_identity=content_identity,
        artifact_store_id=artifact_store_id)
    document(value, maximum)
    admit_workspace(4096 + 4 * metadata_bytes(value), bounds)
    return key, value


def register(journal, fence, *, action_id, resource, reference, fact, content_identity, artifact_store_id, bounds):
    """Bind an existing charged body while 14 retains its full physical proof."""
    from demiflow.execution.storage.owned_content import engine_owned_content_registration_here
    key, value = _shape(action_id, resource, reference, fact, content_identity, artifact_store_id, bounds)
    with journal.execution_guard(fence) as db:
        _resource(db, resource)
        if not db.execute('SELECT 1 FROM runtime_actions WHERE action_id=?', (action_id,)).fetchone():
            raise DataflowError('FENCED', 'Owned content has no original native action')
        _sealed_store(db, action_id, artifact_store_id, bounds)
        row = db.execute('SELECT bytes,CASE WHEN length(external_identity)<=64 THEN external_identity END,'
                         'CASE WHEN length(CAST(external_binding AS BLOB))<=? THEN external_binding END,'
                         'external_reclamation IS NOT NULL,length(CAST(external_binding AS BLOB)) '
                         'FROM runtime_artifacts WHERE path=?', (_maximum(bounds), fact['path'])).fetchone()
        if (row is None or row[0] != fact['bytes'] or row[3]
                or row[4] is not None and row[2] is None):
            raise DataflowError('FENCED', 'Owned content is absent, changed or being reclaimed')
        observed = engine_owned_content_registration_here(journal.directory, reference=reference)
        if (type(observed) is not dict or set(observed) != {'resource', 'content_identity', 'fact', 'physical_version', 'artifact_store_id'}
                or any(observed[name] != value[name] for name in ('resource', 'content_identity', 'fact', 'artifact_store_id'))):
            raise DataflowError('FENCED', 'Owned content lost its original held registration proof')
        value['physical_version'] = _physical_version(observed['physical_version'], fact['bytes'])
        raw = document(value, _maximum(bounds)).decode()
        if row[1:3] != (None, None) and row[1:3] != (key, raw):
            raise DataflowError('FENCED', 'Owned content registration changed its original identity')
        db.execute('UPDATE runtime_artifacts SET external_identity=?,external_binding=? WHERE path=?',
                   (key, raw, fact['path']))


def _check_binding(db, value, reference, bounds):
    """Use the same closed original shape for a live row and its final receipt."""
    if (type(value) is not dict or set(value) != {'schema', 'action_id', 'resource', 'reference',
            'fact', 'content_identity', 'physical_version', 'artifact_store_id'} or value['schema'] != SCHEMA
            or value['reference'] != encode_record_material_reference(reference)):
        raise DataflowError('FENCED', 'Owned content differs from its recorded typed binding')
    expected_key, expected = _shape(value['action_id'], value['resource'], reference, value['fact'],
                                    value['content_identity'], value['artifact_store_id'], bounds)
    if expected_key != reference_identity(reference) or any(value[name] != item for name, item in expected.items()):
        raise DataflowError('FENCED', 'Owned content binding lost its original registration')
    _resource(db, value['resource'])
    _sealed_store(db, value['action_id'], value['artifact_store_id'], bounds)
    _physical_version(value['physical_version'], reference.size_bytes)


def read(db, reference, *, bounds, include_reclamation=False):
    """Read the original indexed binding with SQL and lexical decode admission."""
    from demiflow.execution.contracts.record_codec import admit_workspace
    key, maximum = reference_identity(reference), _maximum(bounds)
    row = db.execute('SELECT length(CAST(external_binding AS BLOB)),bytes,'
                     'length(CAST(external_reclamation AS BLOB)),typeof(external_binding),'
                     'typeof(external_reclamation) FROM runtime_artifacts '
                     'WHERE external_identity=?', (key,)).fetchone()
    if row is None:
        raise DataflowError('FENCED', 'Owned content has no original file registration')
    if row[3] != 'text' or row[4] not in ('text', 'null'):
        raise DataflowError('CORRUPT_ARTIFACT', 'Owned content lost its original typed metadata')
    if type(row[0]) is not int or not 0 < row[0] <= maximum or row[2] is not None and row[2] > maximum:
        raise DataflowError('BUDGET_EXCEEDED', 'Owned content binding exceeds its metadata bound')
    if row[2] is not None and not include_reclamation:
        raise DataflowError('UNKNOWN_EFFECT', 'Owned content has a pending original reclamation')
    admit_workspace(4096 + 6 * (row[0] + (row[2] or 0)), bounds)
    raw, reclamation = db.execute('SELECT external_binding,external_reclamation FROM runtime_artifacts '
                                  'WHERE external_identity=?', (key,)).fetchone()
    value = _decode(raw, bounds)
    if type(row[1]) is not int or row[1] != reference.size_bytes:
        raise DataflowError('FENCED', 'Owned content differs from its original physical charge')
    _check_binding(db, value, reference, bounds)
    if reclamation is not None:
        candidate = _decode(reclamation, bounds)
        _intent(reclamation, reference, value['physical_version'], candidate.get('retiring_closure'), bounds)
    return value, reclamation


def binding(journal, reference, *, bounds):
    """Read only the registered original provider; no file is adopted or opened."""
    with journal._connection() as db:
        db.execute('BEGIN')
        value, _ = read(db, reference, bounds=bounds)
    return _freeze_json(value, 'Original run-owned material binding')


def _operation(reference, version):
    return identity(['run-owned-reclamation-v1', reference_identity(reference), version])


def _receipt_source(db, operation, bounds):
    """Read the original deletion receipt only after raw and decode admission."""
    from demiflow.execution.contracts.record_codec import admit_workspace
    identifier(operation)
    row = db.execute('SELECT typeof(document),length(CAST(document AS BLOB)) '
                     'FROM runtime_sources WHERE action_id=?', (operation,)).fetchone()
    if row is None:
        return None
    if row[0] != 'text':
        raise DataflowError('CORRUPT_ARTIFACT', 'Owned deletion receipt is not original JSON text')
    if type(row[1]) is not int or not 0 < row[1] <= _maximum(bounds):
        raise DataflowError('BUDGET_EXCEEDED', 'Owned deletion receipt exceeds its original metadata bound')
    admit_workspace(4096 + 6 * row[1], bounds)
    raw = db.execute('SELECT document FROM runtime_sources WHERE action_id=?', (operation,)).fetchone()[0]
    return _decode(raw, bounds)


def _external_members(db, operation_id, bounds):
    """Validate one bounded ownership index; corrupt counts never mean empty."""
    from demiflow.execution.contracts.dataflow_codec import decode_record_material_reference
    from demiflow.execution.contracts.record_codec import admit_workspace
    maximum = min(bounds.max_control_bytes, bounds.max_state_bytes)
    row = db.execute('SELECT external_count,typeof(external_dependencies),'
        'length(CAST(external_dependencies AS BLOB)) FROM runtime_artifact_closures '
        'WHERE operation_id=?', (operation_id,)).fetchone()
    if row is None:
        raise DataflowError('CORRUPT_ARTIFACT', 'Original external closure disappeared')
    count, kind, size = row
    if count is None and kind == 'null':
        return []  # Original pre-extension closure, not a new empty index.
    if type(count) is not int or not 0 <= count <= 16384:
        raise DataflowError('CORRUPT_ARTIFACT', 'Original external member count is invalid')
    if count == 0 and kind == 'null':
        return []
    if kind != 'text':
        raise DataflowError('CORRUPT_ARTIFACT', 'Original external members are not JSON text')
    if type(size) is not int or not 0 < size <= maximum:
        raise DataflowError('BUDGET_EXCEEDED', 'Original external members exceed their metadata bound')
    admit_workspace(4096 + 6 * size, bounds)
    raw = db.execute('SELECT external_dependencies FROM runtime_artifact_closures '
                     'WHERE operation_id=?', (operation_id,)).fetchone()[0]
    members = _decode(raw, bounds, maximum=maximum, container=list)
    if len(members) != count:
        raise DataflowError('CORRUPT_ARTIFACT', 'Original external membership is incomplete')
    seen = set()
    for member in members:
        if (type(member) is not dict or set(member) != {'reference', 'physical_version', 'role'}
                or member['role'] != 'material'):
            raise DataflowError('CORRUPT_ARTIFACT', 'Original external member has no closed material proof')
        reference = decode_record_material_reference(member['reference'])
        if (type(reference) is not ExternalContent
                or (reference.provider, reference.retention) not in (
                    (PROVIDER, 'engine_owned'), ('local_sha256_v1', 'provider_persistent'))):
            raise DataflowError('CORRUPT_ARTIFACT', 'Original external member has an unknown provider')
        _physical_version(member['physical_version'], reference.size_bytes)
        key = identity(member['reference'])
        if key in seen:
            raise DataflowError('CORRUPT_ARTIFACT', 'Original external membership contains duplicates')
        seen.add(key)
    return members


def _retiring_member(db, reference, operation_id, bounds):
    """Find one exact relation in a single admitted original closure document."""
    identifier(operation_id)
    row = db.execute('SELECT status,closure_state,'
        'EXISTS(SELECT 1 FROM runtime_artifact_closure_dependencies '
        'WHERE dependency_id=runtime_artifact_closures.operation_id) '
        'FROM runtime_artifact_closures WHERE operation_id=?', (operation_id,)).fetchone()
    if row is None or row[0] != 'released' or row[1] not in ('live', 'retiring') or row[2]:
        raise DataflowError('FENCED', 'Owned reclamation lacks its original released closure')
    expected = encode_record_material_reference(reference)
    for index, value in enumerate(_external_members(db, operation_id, bounds)):
        if value['reference'] == expected:
            return index, value['physical_version']
    raise DataflowError('FENCED', 'Owned reclamation has no exact original material member')


def _retiring_version(db, reference, operation_id, bounds):
    return _retiring_member(db, reference, operation_id, bounds)[1]


def _eligible(db, value, reference, retiring_closure, bounds):
    """Check every original file/descriptor/closure hold in this transaction."""
    if retiring_closure is not None and _retiring_version(db, reference, retiring_closure, bounds) != value['physical_version']:
        raise DataflowError('FENCED', 'Retiring material changed its original physical incarnation')
    row = db.execute('SELECT protected,commit_id,reference_commit_id,material_store_id,material_digest '
                     'FROM runtime_artifacts WHERE external_identity=?', (reference_identity(reference),)).fetchone()
    if row is None:
        raise DataflowError('FENCED', 'Owned reclamation lost its original artifact row')
    if row[0] or row[1] is not None and db.execute(
            'SELECT 1 FROM runtime_commits WHERE commit_id=? AND prepared IS NOT NULL', (row[1],)).fetchone():
        return False
    if row[2] is not None and db.execute('SELECT 1 FROM runtime_commits WHERE commit_id=? AND status!=?',
                                       (row[2], 'acked')).fetchone():
        return False
    if row[3:] != (None, None):
        if None in row[3:]:
            raise DataflowError('CORRUPT_ARTIFACT', 'Owned file has an incomplete original descriptor binding')
        for table in ('artifact_owner', 'runtime_artifact_closure_members'):
            if db.execute('SELECT 1 FROM ' + table + ' WHERE store_id=? AND digest=? LIMIT 1', row[3:]).fetchone():
                return False
    # No count or JSON layout is itself proof that all other owners are absent.
    # Read bounded metadata pages, and decode at most one original closure at a
    # time. Legacy NULL/NULL is explicitly distinct from damaged new metadata.
    expected = encode_record_material_reference(reference)
    if db.execute("SELECT 1 FROM runtime_artifact_closures WHERE typeof(operation_id)!='text' "
                  'OR length(CAST(operation_id AS BLOB)) NOT BETWEEN 1 AND 1024 LIMIT 1').fetchone():
        raise DataflowError('CORRUPT_ARTIFACT', 'Original closure identity cannot be completely inspected')
    after, inspected = '', 0
    while True:
        rows = db.execute('SELECT CASE WHEN typeof(operation_id)=\'text\' '
            'AND length(CAST(operation_id AS BLOB))<=1024 THEN operation_id END '
            'FROM runtime_artifact_closures WHERE operation_id>? ORDER BY operation_id LIMIT 64',
            (after,)).fetchall()
        if not rows:
            return True
        for (operation,) in rows:
            identifier(operation)
            inspected += 1
            if inspected > 16384:
                raise DataflowError('BUDGET_EXCEEDED', 'Original external ownership exceeds its finite index')
            members = _external_members(db, operation, bounds)
            if operation != retiring_closure and any(member['reference'] == expected for member in members):
                return False
        after = rows[-1][0]


def _intent(raw, reference, version, retiring_closure, bounds):
    if raw is None:
        return None
    value = _decode(raw, bounds)
    if retiring_closure is not None:
        identifier(retiring_closure)
    expected = dict(schema='demiflow.run-owned-reclamation.v1', operation_id=_operation(reference, version),
        reference_identity=reference_identity(reference), physical_version=version,
        quarantine_name='.reclaim-' + _operation(reference, version), retiring_closure=retiring_closure)
    if (type(value) is not dict or set(value) != {*expected, 'status', 'quarantine_version'}
            or any(value[name] != item for name, item in expected.items())
            or value['status'] not in ('prepared', 'quarantined')):
        raise DataflowError('FENCED', 'Owned reclamation differs from its original durable intent')
    if value['status'] == 'quarantined':
        _physical_version(value['quarantine_version'], reference.size_bytes)
    elif value['quarantine_version'] is not None:
        raise DataflowError('FENCED', 'Owned reclamation invented a quarantine confirmation')
    return value


def _held(journal, reference, intent, *, phase):
    from demiflow.execution.storage.owned_content import engine_owned_reclamation_here
    observed = engine_owned_reclamation_here(journal.directory, reference=reference,
                                             operation_id=intent['operation_id'])
    fields = {'reference_identity', 'operation_id', 'phase', 'physical_version', 'quarantine_name', 'namespace_digest'}
    if (type(observed) is not dict or set(observed) != fields or observed['phase'] != phase
            or any(observed[name] != intent[name] for name in ('reference_identity', 'operation_id', 'quarantine_name'))
            or observed['namespace_digest'] != reference.domain.namespace_digest):
        raise DataflowError('FENCED', 'Owned reclamation lacks its actual original held physical phase')
    return _physical_version(observed['physical_version'], reference.size_bytes)


def prepare_reclamation(journal, fence, reference, *, retiring_closure, bounds, materialized_release=None):
    """Tombstone an actually verified, unheld body before 14 renames any bytes."""
    from .materialized_release import reclamation_guard
    with reclamation_guard(journal, fence, materialized_release, reference, retiring_closure, bounds) as db:
        value, raw = read(db, reference, bounds=bounds, include_reclamation=True)
        if not _eligible(db, value, reference, retiring_closure, bounds):
            return None
        version = value['physical_version']
        prior = _intent(raw, reference, version, retiring_closure, bounds)
        if prior is not None:
            return _freeze_json(prior, 'Original owned reclamation intent')
        # Reserve finite history space before physical changes. A settled
        # receipt cannot be lost when its original charged artifact row goes.
        limit = db.execute("SELECT json_extract(document,'$.limits.max_artifacts') FROM runtime_identity").fetchone()[0]
        receipts = db.execute("SELECT count(*) FROM runtime_sources WHERE json_extract(document,'$.schema')="
                              "'demiflow.run-owned-deletion.v1'").fetchone()[0]
        pending = db.execute('SELECT count(*) FROM runtime_artifacts WHERE external_reclamation IS NOT NULL').fetchone()[0]
        if receipts + pending >= limit:
            raise DataflowError('BUDGET_EXCEEDED', 'Owned reclamation exceeds original finite history capacity')
        intent = dict(schema='demiflow.run-owned-reclamation.v1', operation_id=_operation(reference, version),
            reference_identity=reference_identity(reference), physical_version=version,
            quarantine_name='.reclaim-' + _operation(reference, version), retiring_closure=retiring_closure,
            status='prepared', quarantine_version=None)
        # The durable receipt must fit BEFORE the physical rename/unlink. A
        # larger ctime after rename cannot make settlement permanently unwritable.
        final_intent = dict(intent, status='quarantined',
                            quarantine_version={name: (reference.size_bytes if name == 'size' else 2**63 - 1)
                                                for name in version})
        document(dict(schema='demiflow.run-owned-deletion.v1', operation_id=intent['operation_id'],
            reference=encode_record_material_reference(reference), binding=value, intent=final_intent,
            bytes=reference.size_bytes), _maximum(bounds))
        if _held(journal, reference, intent, phase='original') != version:
            raise DataflowError('FENCED', 'Owned body changed before its original reclamation intent')
        db.execute('UPDATE runtime_artifacts SET external_reclamation=? WHERE external_identity=?',
                   (document(intent, _maximum(bounds)).decode(), reference_identity(reference)))
        return _freeze_json(intent, 'Original owned reclamation intent')


def confirm_quarantine(journal, fence, reference, *, operation_id, retiring_closure, bounds, materialized_release=None):
    """Record 14's verified, fsynced quarantine before any physical unlink."""
    from .materialized_release import reclamation_guard
    with reclamation_guard(journal, fence, materialized_release, reference, retiring_closure, bounds) as db:
        value, raw = read(db, reference, bounds=bounds, include_reclamation=True)
        intent = _intent(raw, reference, value['physical_version'], retiring_closure, bounds)
        if intent is None or intent['operation_id'] != operation_id:
            raise DataflowError('FENCED', 'Owned quarantine has no original committed intent')
        if not _eligible(db, value, reference, retiring_closure, bounds):
            raise DataflowError('CAPACITY_PENDING', 'Owned quarantine still has an original material holder')
        observed = _held(journal, reference, intent, phase='quarantined')
        if any(observed[key] != value['physical_version'][key] for key in ('dev', 'ino', 'size', 'mtime_ns')):
            raise DataflowError('FENCED', 'Owned quarantine replaced the original verified inode')
        if intent['quarantine_version'] not in (None, observed):
            raise DataflowError('FENCED', 'Owned quarantine changed its original physical version')
        intent.update(status='quarantined', quarantine_version=observed)
        db.execute('UPDATE runtime_artifacts SET external_reclamation=? WHERE external_identity=?',
                   (document(intent, _maximum(bounds)).decode(), reference_identity(reference)))


def finish_reclamation(journal, fence, reference, *, operation_id, retiring_closure, bounds, materialized_release=None):
    """Settle the original charge exactly once after a durable real deletion."""
    from .materialized_release import reclamation_guard
    from .artifact_domains import _immutable_source
    with reclamation_guard(journal, fence, materialized_release, reference, retiring_closure, bounds) as db:
        prior = _receipt_source(db, operation_id, bounds)
        if prior is not None:
            if type(prior) is not dict or type(prior.get('binding')) is not dict:
                raise DataflowError('CORRUPT_ARTIFACT', 'Owned deletion has an invalid original receipt')
            version = _physical_version(prior['binding'].get('physical_version'), reference.size_bytes)
            receipt = _done(db, reference, version, bounds)
            if (receipt is None or receipt['operation_id'] != operation_id
                    or receipt['intent']['retiring_closure'] != retiring_closure):
                raise DataflowError('FENCED', 'Owned deletion operation belongs to another original body')
            return 0
        value, raw = read(db, reference, bounds=bounds, include_reclamation=True)
        intent = _intent(raw, reference, value['physical_version'], retiring_closure, bounds)
        if intent is None or intent['operation_id'] != operation_id or intent['status'] != 'quarantined':
            raise DataflowError('FENCED', 'Owned deletion has no original verified durable quarantine')
        if not _eligible(db, value, reference, retiring_closure, bounds):
            raise DataflowError('CAPACITY_PENDING', 'Deleted owned body acquired an unresolved original holder')
        if _held(journal, reference, intent, phase='deleted') != intent['quarantine_version']:
            raise DataflowError('FENCED', 'Owned deletion differs from its original quarantine version')
        # Keep the one definitive receipt in the existing necessary-fact table
        # in the SAME transaction as removing the original physical byte row.
        receipt = dict(schema='demiflow.run-owned-deletion.v1', operation_id=operation_id,
            reference=encode_record_material_reference(reference), binding=value, intent=intent,
            bytes=reference.size_bytes)
        _immutable_source(db, operation_id, receipt, _maximum(bounds))
        db.execute('DELETE FROM runtime_artifacts WHERE external_identity=?', (reference_identity(reference),))
        return reference.size_bytes


def _done(db, reference, version, bounds):
    operation = _operation(reference, version)
    value = _receipt_source(db, operation, bounds)
    if value is None:
        return None
    if (type(value) is not dict or set(value) != {'schema', 'operation_id', 'reference', 'binding', 'intent', 'bytes'}
            or value['schema'] != 'demiflow.run-owned-deletion.v1' or value['operation_id'] != operation
            or value['reference'] != encode_record_material_reference(reference)
            or type(value['bytes']) is not int or value['bytes'] != reference.size_bytes
            or type(value['binding']) is not dict or type(value['intent']) is not dict
            or value['binding'].get('physical_version') != version
            or value['intent'].get('status') != 'quarantined'):
        raise DataflowError('CORRUPT_ARTIFACT', 'Owned deletion lost its original exact receipt')
    intent = _intent(document(value['intent'], _maximum(bounds)).decode(), reference, version,
                     value['intent'].get('retiring_closure'), bounds)
    if intent is None or intent['operation_id'] != operation:
        raise DataflowError('CORRUPT_ARTIFACT', 'Owned deletion lost its original exact intent')
    _check_binding(db, value['binding'], reference, bounds)
    return value


def reclamation_status(journal, reference, *, retiring_closure, bounds):
    """Select actual original intent, or the former member's definitive receipt."""
    with journal._connection() as db:
        db.execute('BEGIN')
        if retiring_closure is not None:
            version = _retiring_version(db, reference, retiring_closure, bounds)
            done = _done(db, reference, version, bounds)
            if done is not None:
                return _freeze_json(dict(binding=done['binding'], intent=done['intent'], done=True),
                                    'Original owned deletion status')
        value, raw = read(db, reference, bounds=bounds, include_reclamation=True)
        intent = _intent(raw, reference, value['physical_version'], retiring_closure, bounds)
        return _freeze_json(dict(binding=value, intent=intent, done=False), 'Original owned deletion status')


def reclamation_page(journal, *, after, limit, bounds):
    """Page original pending artifact rows; no absent row is deletion evidence."""
    from demiflow.execution.contracts.record_codec import admit_workspace, raw_workspace
    from demiflow.execution.contracts.dataflow_codec import decode_record_material_reference
    if type(limit) is not int or not 1 <= limit <= 32:
        raise DataflowError('INVALID_CONTRACT', 'Owned reclamation page is unbounded')
    if after is not None:
        identifier(after)
    maximum = _maximum(bounds)
    admit_workspace(4096 + (limit + 1) * 512, bounds)
    with journal._connection() as db:
        db.execute('BEGIN')
        rows = db.execute('SELECT CASE WHEN typeof(external_identity)=\'text\' '
            'AND length(CAST(external_identity AS BLOB))=64 THEN external_identity END,'
            'length(CAST(external_binding AS BLOB)),typeof(external_binding),'
            'length(CAST(external_reclamation AS BLOB)),typeof(external_reclamation) '
            'FROM runtime_artifacts WHERE external_reclamation IS NOT NULL AND external_identity>? '
            'ORDER BY external_identity LIMIT ?', (after or '', limit + 1)).fetchall()
        values = []
        retained = 4096 + (limit + 1) * 512
        for key, size, kind, intent_size, intent_kind in rows[:limit]:
            if key is None or kind != 'text' or intent_kind != 'text':
                raise DataflowError('CORRUPT_ARTIFACT', 'Pending owned reclamation has invalid typed metadata')
            if (type(size) is not int or not 0 < size <= maximum
                    or type(intent_size) is not int or not 0 < intent_size <= maximum):
                raise DataflowError('BUDGET_EXCEEDED', 'Owned reclamation lost its original bounded registration')
            retained += 12 * (size + intent_size)
            admit_workspace(retained, bounds)
            raw, raw_pending = db.execute('SELECT external_binding,external_reclamation FROM runtime_artifacts '
                                          'WHERE external_identity=?', (key,)).fetchone()
            admit_workspace(retained + 6 * (raw_workspace(raw.encode(), typed=False)
                                          + raw_workspace(raw_pending.encode(), typed=False)), bounds)
            original = _decode(raw, bounds)
            if 'reference' not in original:
                raise DataflowError('CORRUPT_ARTIFACT', 'Owned reclamation lost its original reference')
            reference = decode_record_material_reference(original['reference'])
            value, raw_intent = read(db, reference, bounds=bounds, include_reclamation=True)
            candidate = _decode(raw_intent, bounds)
            intent = _intent(raw_intent, reference, value['physical_version'], candidate.get('retiring_closure'), bounds)
            if key != reference_identity(reference) or intent is None:
                raise DataflowError('CORRUPT_ARTIFACT', 'Pending owned reclamation lost its original identity')
            values.append(_freeze_json(dict(reference=value['reference'], binding=value, intent=intent),
                                       'Original pending owned reclamation'))
        return tuple(values), rows[limit - 1][0] if len(rows) > limit else None


def retiring_member(db, operation_id):
    """Return one fixed owned dependency only after local members/edges retire."""
    from demiflow.execution.seal.sealed_plans import sealed_read_bounds
    from demiflow.execution.contracts.dataflow_codec import decode_record_material_reference
    bounds = sealed_read_bounds()
    for member in _external_members(db, operation_id, bounds):
        reference = decode_record_material_reference(member['reference'])
        if reference.provider == PROVIDER:
            _retiring_version(db, reference, operation_id, bounds)
            return reference
    return None


def retire_member(db, operation_id, reference):
    """Remove a relation only after real deletion or another original holder."""
    from demiflow.execution.seal.sealed_plans import sealed_read_bounds
    bounds = sealed_read_bounds()
    index, version = _retiring_member(db, reference, operation_id, bounds)
    done = _done(db, reference, version, bounds)
    if done is None:
        value, intent = read(db, reference, bounds=bounds, include_reclamation=True)
        if intent is not None or _eligible(db, value, reference, operation_id, bounds):
            raise DataflowError('UNKNOWN_EFFECT', 'Last owned relation requires original definitive physical deletion')
    db.execute('UPDATE runtime_artifact_closures SET external_count=external_count-1,'
        'external_dependencies=json_remove(external_dependencies,?) WHERE operation_id=?',
        ('$[' + str(index) + ']', operation_id))


def orphan_reference(db, path, bounds):
    """Project one original typed orphan instead of bypassing its lifecycle."""
    from demiflow.execution.contracts.dataflow_codec import decode_record_material_reference
    row = db.execute('SELECT external_identity,length(CAST(external_binding AS BLOB)),'
        'CASE WHEN typeof(external_binding)=\'text\' AND length(CAST(external_binding AS BLOB))<=? '
        'THEN external_binding END '
        'FROM runtime_artifacts WHERE path=?', (_maximum(bounds), path)).fetchone()
    if row is None or row[0] is None:
        return None
    if row[2] is None or not 0 < row[1] <= _maximum(bounds):
        raise DataflowError('CORRUPT_ARTIFACT', 'Owned orphan lost its bounded original registration')
    original = _decode(row[2], bounds)
    if 'reference' not in original:
        raise DataflowError('CORRUPT_ARTIFACT', 'Owned orphan lost its original reference')
    reference = decode_record_material_reference(original['reference'])
    value, raw = read(db, reference, bounds=bounds, include_reclamation=True)
    if value['fact']['path'] != path:
        raise DataflowError('FENCED', 'Owned orphan path differs from its original body')
    retiring = None
    if raw is not None:
        candidate = _decode(raw, bounds)
        intent = _intent(raw, reference, value['physical_version'], candidate.get('retiring_closure'), bounds)
        retiring = intent['retiring_closure']
    return reference, retiring
