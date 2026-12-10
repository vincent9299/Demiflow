"""Read-only semantic roots from original journal facts, never business JSON."""
from dataclasses import asdict
import json

from demiflow.execution.contracts.dataflow import ArtifactRef, Bounds
from demiflow.execution.contracts.errors import UnprovenGC
from demiflow.execution.contracts.dataflow_errors import DataflowError

_REF_BYTES = 4096
_MAXIMUM = 16384


def _bound(value, maximum):
    if type(value) is not int or not 0 < value <= maximum:
        raise UnprovenGC('Collector requires a finite original root bound')
    return value


def _decode(raw, size, limit):
    if type(size) is not int or not 0 < size <= limit or raw is None:
        raise UnprovenGC('Journal root exceeds its original decode bound')
    try:
        value = json.loads(raw)
    except (ValueError, TypeError) as exc:
        raise UnprovenGC('Original journal root is not valid JSON') from exc
    if type(value) is not dict:
        raise UnprovenGC('Original journal root is not an object')
    return value


def _reference(raw, size):
    value = _decode(raw, size, _REF_BYTES)
    try:
        return asdict(ArtifactRef(**value))
    except (TypeError, ValueError, DataflowError) as exc:
        raise UnprovenGC('Original root has no closed artifact identity') from exc


def _column(name):
    return 'length(CAST(' + name + ' AS BLOB)), CASE WHEN length(CAST(' + name + ' AS BLOB))<=? THEN ' + name + ' END'


def _write_roots(db, action, commit, prepared, *, limit, bounds):
    """Select one original participant's facts before asking 12 for its grammar."""
    from demiflow.execution.contracts.recovery_contract import identity, MAX_SINKS
    from demiflow.execution.outputs.material_roots import write_material_roots
    row = db.execute('SELECT sequence,status,' + _column('intent') +
        ' FROM runtime_commits WHERE commit_id=? AND action_id=?', (limit, commit, action)).fetchone()
    original = db.execute("SELECT json_extract(document,'$.run_id') FROM runtime_identity").fetchone()
    if row is None or original is None or identity([original[0], action, row[0]]) != commit:
        raise UnprovenGC('Write roots differ from the original commit identity')
    intent = _decode(row[3], row[2], limit)
    sinks = intent.get('sinks')
    if (type(sinks) is not list or len(sinks) > MAX_SINKS
            or any(type(sink) is not str for sink in sinks) or len(set(sinks)) != len(sinks)
            or set(sinks) != set(prepared['sinks'])):
        raise UnprovenGC('Write roots differ from their original sink participants')
    # A Dataset.run declaration contains the complete business plan, but its
    # roots are the seal and the actual participant preparations/receipts.
    # Project only this known rootless declaration kind; write-scope grammars
    # still require their complete bounded original documents below.
    projection = ("CASE WHEN json_valid(declaration) THEN CASE WHEN "
        "json_type(declaration)='object' AND json_extract(declaration,'$.kind')='run' "
        "AND json_type(declaration,'$.schema') IS NULL THEN '{}' ELSE declaration END "
        "ELSE declaration END")
    declaration = db.execute('SELECT ' + _column(projection) +
        ' FROM runtime_actions WHERE action_id=?', (min(limit, 65536), action)).fetchone()
    if db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone():
        scope = db.execute('SELECT parent_action_id,' + _column('declaration') +
            ' FROM runtime_commit_scopes WHERE scope_id=?', (min(limit, 65536), action)).fetchone()
        if scope is not None:
            if declaration is not None or not db.execute('SELECT 1 FROM runtime_actions WHERE action_id=?', (scope[0],)).fetchone():
                raise UnprovenGC('Write scope has no unique original parent')
            declaration = scope[1:]
    if declaration is None:
        raise UnprovenGC('Write roots lost their original declaration')
    declaration = _decode(declaration[1], declaration[0], min(limit, 65536))
    receipt_rows = db.execute('SELECT sink_id,length(CAST(document AS BLOB)) '
        'FROM runtime_receipts WHERE commit_id=? LIMIT ?', (commit, MAX_SINKS + 1)).fetchall()
    if (len(receipt_rows) > MAX_SINKS or not {key for key, _ in receipt_rows} <= set(sinks)
            or sum(size for _, size in receipt_rows) > limit
            or row[1] in ('data_committed', 'checkpoint_committed', 'acked')
            and {key for key, _ in receipt_rows} != set(sinks)):
        raise UnprovenGC('Write receipt set differs from its bounded original participants')
    for sink in sinks:
        selected = db.execute('SELECT ' + _column('document') +
            ' FROM runtime_receipts WHERE commit_id=? AND sink_id=?', (limit, commit, sink)).fetchone()
        receipt = None if selected is None else _decode(selected[1], selected[0], limit)
        if receipt is not None and (receipt.get('commit_id'), receipt.get('sink_id')) != (commit, sink):
            raise UnprovenGC('Write receipt has another original commit or sink')
        if ('sink_id' in declaration and declaration.get('schema') == 'demiflow.write.v1'
                and declaration['sink_id'] != sink):
            raise UnprovenGC('Write participant differs from its original scope')
        for ref in write_material_roots(declaration=declaration, prepared=prepared['sinks'][sink],
                                        receipt=receipt, bounds=bounds):
            yield dict(role='material', reference=asdict(ref))


def _scope_roots(declaration, *, bounds):
    from demiflow.execution.outputs.material_roots import write_material_roots
    if declaration.get('schema') not in ('demiflow.write.v1', 'demiflow.stream_lance.v3'):
        return
    for ref in write_material_roots(declaration=declaration, prepared=None, receipt=None, bounds=bounds):
        yield dict(role='material', reference=asdict(ref))
    request = declaration.get('request')
    if (declaration.get('schema') == 'demiflow.write.v1' and type(request) is dict
            and request.get('scope') == 'batch'):
        # 12's fixed-batch grammar establishes data_ref as material. The
        # command manifest is retained as evidence without traversing its JSON.
        try:
            ref = ArtifactRef(**request['manifest'])
        except (KeyError, TypeError, ValueError, DataflowError) as exc:
            raise UnprovenGC('Write batch lost its original command evidence') from exc
        yield dict(role='evidence', reference=asdict(ref))


def documents(journal, *, max_document_bytes, bounds):
    limit = _bound(max_document_bytes, 64 * 1024**2)
    if type(bounds) is not Bounds:
        raise UnprovenGC('Journal roots require the original sealed bounds')
    from demiflow.execution.seal.plan import _validate_seal_marker
    from demiflow.execution.journal.recovery_generations import state_refs
    after, count = '', 0
    from demiflow.execution.journal.operator_checkpoints import roots as operator_roots
    for root in operator_roots(journal, max_document_bytes=limit):
        count += 1
        if count > _MAXIMUM:
            raise UnprovenGC('Local checkpoint roots exceed the original artifact count')
        yield root
    from .artifact_domains import SCHEMA as DOMAIN_SCHEMA, validate as domain_fact, MAX_BYTES as DOMAIN_BYTES
    while True:
        with journal._connection() as db:
            db.execute('BEGIN')
            row = db.execute('SELECT action_id,' + _column('document') + ' FROM runtime_sources '
                "WHERE action_id>? AND json_extract(document,'$.schema')=? ORDER BY action_id LIMIT 1",
                (min(limit, DOMAIN_BYTES), after, DOMAIN_SCHEMA)).fetchone()
            if row is None:
                break
            after, size, raw = row
            fact = domain_fact(db, after, raw, size, max_bytes=min(limit, DOMAIN_BYTES))
        count += 1
        if count > _MAXIMUM:
            raise UnprovenGC('Journal roots exceed the original artifact count')
        yield dict(role='material', reference=fact['challenge_ref'])
    after = ''
    while True:
        with journal._connection() as db:
            db.execute('BEGIN')
            row = db.execute('SELECT a.action_id,length(CAST(s.document AS BLOB)), '
                'CASE WHEN length(CAST(s.document AS BLOB))<=? THEN s.document END '
                'FROM runtime_actions a JOIN runtime_sources s ON s.action_id=a.action_id||? '
                'WHERE a.action_id>? ORDER BY a.action_id LIMIT 1',
                (limit, '-dataflow-sealed', after)).fetchone()
            if row is None:
                break
            after, size, raw = row
            marker = _decode(raw, size, limit)
            _validate_seal_marker(marker)
            run_id = db.execute("SELECT json_extract(document,'$.run_id') FROM runtime_identity").fetchone()[0]
            if marker['action_id'] != after or marker['run_id'] != run_id:
                raise UnprovenGC('Seal root differs from its original run and action')
        for field in ('logical_ref', 'physical_ref', 'code_pin_ref', 'identity_bridge_ref', 'constants_ref'):
            count += 1
            if count > _MAXIMUM:
                raise UnprovenGC('Journal roots exceed the original artifact count')
            yield dict(role='material', reference=asdict(ArtifactRef(**marker[field])))
        for field in ('programs', 'source_refs'):
            for ref in marker[field]:
                count += 1
                if count > _MAXIMUM:
                    raise UnprovenGC('Journal roots exceed the original artifact count')
                yield dict(role='material', reference=asdict(ArtifactRef(**ref)))
    # A bound write scope can precede its first commit/preparation. Its fixed
    # input still belongs to the original recovery operation in that window.
    after, scanned = '', 0
    while True:
        with journal._connection() as db:
            db.execute('BEGIN')
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone():
                break
            row = db.execute('SELECT scope_id,parent_action_id,' + _column('declaration') +
                ' FROM runtime_commit_scopes WHERE scope_id>? ORDER BY scope_id LIMIT 1',
                (min(limit, 65536), after)).fetchone()
            if row is None:
                break
            after, parent, size, raw = row
            scanned += 1
            if scanned > _MAXIMUM or not db.execute('SELECT 1 FROM runtime_actions WHERE action_id=?', (parent,)).fetchone():
                raise UnprovenGC('Write scopes exceed or differ from the original action history')
            declaration = _decode(raw, size, min(limit, 65536))
        for root in _scope_roots(declaration, bounds=bounds):
            count += 1
            if count > _MAXIMUM:
                raise UnprovenGC('Journal roots exceed the original artifact count')
            yield root
    after, scanned = '', 0
    while True:
        with journal._connection() as db:
            db.execute('BEGIN')
            columns = {row[1] for row in db.execute('PRAGMA table_info(runtime_commits)')}
            generation = 'recovery_generation_revision' if 'recovery_generation_revision' in columns else 'NULL'
            row = db.execute('SELECT commit_id,action_id,' + generation + ',length(CAST(prepared AS BLOB)), '
                'CASE WHEN length(CAST(prepared AS BLOB))<=? THEN prepared END '
                'FROM runtime_commits WHERE commit_id>? AND prepared IS NOT NULL '
                'ORDER BY commit_id LIMIT 1', (limit, after)).fetchone()
            if row is None:
                break
            after, action, revision, size, raw = row
            scanned += 1
            if scanned > _MAXIMUM:
                raise UnprovenGC('Prepared history exceeds the original commit count')
            prepared = _decode(raw, size, limit)
            if set(prepared) != {'state', 'sinks'} or type(prepared['state']) is not dict or type(prepared['sinks']) is not dict:
                raise UnprovenGC('Unknown original prepared root grammar')
            if prepared['sinks']:
                for root in _write_roots(db, action, after, prepared, limit=limit, bounds=bounds):
                    count += 1
                    if count > _MAXIMUM:
                        raise UnprovenGC('Journal roots exceed the original artifact count')
                    yield root
            if revision is not None:
                state_refs(db, action, after)  # Positive generation is projected separately.
                continue
            states = tuple(prepared['state'].items())
        for state_id, ref in states:
            if (type(ref) is not dict or set(ref) != {'state_id', 'path', 'bytes', 'sha256'}
                    or ref['state_id'] != state_id or type(ref['sha256']) is not str
                    or len(ref['sha256']) != 64 or any(c not in '0123456789abcdef' for c in ref['sha256'])
                    or ref['path'] != 'state/' + ref['sha256'] + '.json'
                    or type(ref['bytes']) is not int or not 0 <= ref['bytes'] < 2**63):
                raise UnprovenGC('Prepared state lacks its original closed file identity')
            count += 1
            if count > _MAXIMUM:
                raise UnprovenGC('Journal roots exceed the original artifact count')
            yield dict(role='prepared_state', reference=dict(ref))


def owners(journal, *, maximum):
    maximum = _bound(maximum, 2**63 - 1)
    maximum = min(maximum, _MAXIMUM)
    from demiflow.execution.journal.artifact_closures import SCHEMA, complete
    after, count = '', 0
    while True:
        with journal._connection() as db:
            db.execute('BEGIN')
            columns = {r[1] for r in db.execute('PRAGMA table_info(runtime_artifact_closures)')}
            if not columns:
                break
            typed = 'closure_schema' in columns
            role = 'closure_role' if typed else 'NULL'
            recovery_role = 'recovery_role' if 'recovery_role' in columns else 'NULL'
            schema = 'closure_schema' if typed else 'NULL'
            state = 'closure_state' if typed else 'NULL'
            row = db.execute('SELECT operation_id,store_id,digest,key,status,' +
                ','.join((role, recovery_role, schema, state)) + ',length(CAST(root_document AS BLOB)), '
                'CASE WHEN length(CAST(root_document AS BLOB))<=? THEN root_document END '
                'FROM runtime_artifact_closures c WHERE operation_id>? AND (status!=\'released\' OR '
                'EXISTS (SELECT 1 FROM runtime_artifact_closure_members m WHERE m.operation_id=c.operation_id)' +
                (' OR closure_state=\'live\'' if typed else '') + ') ORDER BY operation_id LIMIT 1',
                (_REF_BYTES, after)).fetchone()
            if row is None:
                break
            after, store, digest, key, status, role, recovery_role, schema, state, size, raw = row
            if schema not in (None, SCHEMA) or status not in ('registering', 'complete', 'released'):
                raise UnprovenGC('Closure retirement has not discharged its original holds')
            if status == 'released' and (schema is None or state != 'live'):
                raise UnprovenGC('Interrupted closure retirement must drain its original member holds')
            if status != 'registering' and not complete(db, after):
                raise UnprovenGC('Closure root lost its original complete descriptor')
            role = role if role is not None else recovery_role or 'material'
            if role not in ('material', 'evidence') or recovery_role not in (None, role):
                raise UnprovenGC('Closure root has conflicting original material/evidence roles')
            ref = _reference(raw, size)
            if (ref['store_id'], ref['digest'], ref['key']) != (store, digest, key):
                raise UnprovenGC('Closure root changed its original physical identity')
        count += 1
        if count > maximum:
            raise UnprovenGC('Owner roots exceed the original artifact bound')
        yield dict(role=role, reference=ref)
    after = 0
    while True:
        with journal._connection() as db:
            db.execute('BEGIN')
            # Aggregate membership is not independent material authority. This
            # includes the internal owner of a released, dependency-held proof.
            row = db.execute('SELECT o.rowid,o.store_id,o.digest,o.key,o.owner,o.direct FROM artifact_owner o '
                'WHERE o.rowid>? AND (o.direct=1 OR NOT EXISTS ('
                'SELECT 1 FROM runtime_artifact_closure_members m WHERE m.store_id=o.store_id '
                'AND m.digest=o.digest AND m.key=o.key AND m.owner=o.owner)) '
                'ORDER BY o.rowid LIMIT 1', (after,)).fetchone()
            if row is None:
                break
            after, store, digest, key, owner, direct = row
            if not direct:
                from demiflow.execution.journal.chunk_scopes import has_owner
                scope_schema = db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_artifact_scope_members'").fetchone()
                if not scope_schema or not has_owner(db, (digest, store, key, owner)):
                    raise UnprovenGC('Aggregate owner lost its original closure or scope hold')
            if key != digest:
                raise UnprovenGC('Owner has no original content-addressed publication identity')
        publication, found = '', False
        while True:
            with journal._connection() as db:
                db.execute('BEGIN')
                row = db.execute('SELECT s.reservation_id,d.bytes,length(CAST(s.publication AS BLOB)), '
                    'CASE WHEN length(CAST(s.publication AS BLOB))<=? THEN s.publication END '
                    'FROM runtime_dataflow_staging s JOIN runtime_dataflow_settlements d USING(reservation_id) '
                    'WHERE s.store_id=? AND d.store_id=s.store_id AND d.digest=? '
                    'AND s.publication IS NOT NULL AND s.reservation_id>? ORDER BY s.reservation_id LIMIT 1',
                    (_REF_BYTES, store, digest, publication)).fetchone()
                if row is None:
                    break
                publication, size, length, raw = row
                ref = _reference(raw, length)
                if (ref['store_id'], ref['digest'], ref['key'], ref['size_bytes']) != (store, digest, key, size):
                    raise UnprovenGC('Owner publication differs from its original settled physical fact')
            count += 1
            if count > maximum:
                raise UnprovenGC('Owner publications exceed the original artifact bound')
            found = True
            yield dict(role='material', reference=ref)
        if not found:
            raise UnprovenGC('Owner lacks its original settled typed publication')
