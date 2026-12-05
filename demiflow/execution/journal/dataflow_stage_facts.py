"""Read-only projection of original native stage ACKs and sealed identities.

No table-head lookup, reconciliation, publication or independent ledger occurs
here. These facts are views of RunJournal's child scopes and CommitCoordinator
receipts, suitable for the checked-product adapter and historical result reads.
"""

from demiflow.execution.contracts.dataflow_errors import DataflowError
import json
from .run_reader import _text_column
from demiflow.execution.contracts.recovery_contract import identifier, COMMIT_STATES
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.storage.reading import read_plan_artifact

SCHEMA = 'demiflow.native_stage_commit.v3'
_NATIVE = 'demiflow.stream_lance.v3'
_WRITE_SCHEMAS = frozenset({_NATIVE, 'demiflow.write.v1'})


def stage_binding(journal, directory, parent, node, report_digest):
    seal = journal.source_binding(parent + '-dataflow-sealed')
    original = journal.recovery_identity()
    if (not seal or not original or seal.get('schema') not in {'demiflow.dataflow_seal.v3', 'demiflow.dataflow_seal.v4'}
            or seal.get('action_id') != parent
            or seal.get('run_id') != original['run_id']):
        raise RecoveryContractError('Native stage has no original sealed action')
    ref = journal.source_binding(parent + '-identity-bridge')
    if ref is None:
        raise RecoveryContractError('Native stage has no sealed report identity bridge')
    from demiflow.execution.seal.plan import read_sealed_projection
    from demiflow.execution.seal.sealed_plans import sealed_read_bounds
    from demiflow.execution.contracts.dataflow_codec import decode_history_reference
    from demiflow.execution.storage.objects import readonly_run_store
    from demiflow.execution.storage.reading import read_json_artifact
    bounds = sealed_read_bounds()
    import time
    from contextlib import closing
    deadline = getattr(journal, 'deadline', None)
    if deadline is None:
        deadline = time.monotonic() + bounds.timeout_ms / 1000
    bridge = read_plan_artifact(directory, ref, max_bytes=1024 * 1024, deadline=deadline)
    physical_ref = decode_history_reference(seal['physical_ref'], 'physical_ref')
    store = readonly_run_store(directory, store_id=physical_ref.store_id, bounds=bounds)
    try:
        with closing(store.native_owner_lease(deadline=deadline)):
            projection = read_sealed_projection(directory, parent, store=store, bounds=bounds,
                _reader=journal, _max_carrier_bytes=bounds.max_control_bytes, _deadline=deadline)
            from demiflow.execution.contracts.control_memory import owned_control_memory
            retained = owned_control_memory((seal, original, ref, bridge, projection),
                                            maximum=bounds.max_resident_bytes, unique=True)
            sealed_bridge = read_json_artifact(store, projection['sealed'].identity_bridge_ref,
                                              max_bytes=1024 * 1024, bounds=bounds, retained=retained)
            if time.monotonic() >= deadline:
                raise DataflowError('BUDGET_EXCEEDED', 'Historical read deadline exceeded')
            if bridge != sealed_bridge or journal.source_binding(parent + '-identity-bridge') != ref:
                raise RecoveryContractError('Native stage report bridge differs from its original sealed carrier')
    finally:
        store.close()
    if (bridge.get('schema') != 'demiflow.identity_bridge.v1'
            or bridge.get('action_id') != parent or bridge.get('dag_id') != seal['dag_id']
            or bridge.get('report_digest') != report_digest):
        raise RecoveryContractError('Native stage report identity bridge differs')
    entries = bridge.get('entries')
    if type(entries) is not list or len(entries) > 1024:
        raise RecoveryContractError('Native stage bridge exceeds its bounded contract')
    matches = [entry for entry in entries if entry.get('occurrence_id') == node]
    if len(matches) != 1:
        raise RecoveryContractError('Native stage has no unique report occurrence')
    return seal, matches[0]


def native_stage_commit(journal, directory, *, scope_id, commit_id, report_digest):
    with journal._connection() as db:
        row = db.execute('SELECT ' + _text_column('parent_action_id', 128) + ',substr(CAST(declaration AS BLOB),1,65537) FROM runtime_commit_scopes '
                         'WHERE scope_id=?', (scope_id,)).fetchone()
    if row is None or len(row[1]) > 65536:
        raise RecoveryContractError('Native stage scope is missing or oversized')
    parent, raw = row
    identifier(parent)
    declaration = json.loads(raw)
    if declaration.get('schema') != _NATIVE:
        raise RecoveryContractError('Scope is not a native stream publication')
    node = declaration['node_id']
    seal, binding = stage_binding(journal, directory, parent, node, report_digest)
    fact = journal.execution_commit(commit_id)
    if (not fact or fact['action_id'] != scope_id or fact['sequence'] != 1
            or fact['status'] != 'acked'):
        raise RecoveryContractError('Native stage publication has no original ACK')
    receipt = fact['receipts'].get('lance', {})
    data = receipt.get('data', {})
    if (receipt.get('commit_id') != commit_id or receipt.get('sink_id') != 'lance'
            or receipt.get('status') != 'committed'
            or data.get('request_key') != declaration['request_key']):
        raise RecoveryContractError('Native stage receipt differs from its original scope')
    reference = data.get('reference')
    if reference is None:
        return None
    if (type(reference) is not dict or set(reference) != {'uri', 'version'}
            or type(reference['uri']) is not str or type(reference['version']) is not int
            or reference['version'] < 1):
        raise RecoveryContractError('Native stage receipt has no fixed table reference')
    return dict(schema=SCHEMA, parent_action_id=parent, node_id=node,
                scope_id=scope_id, commit_id=commit_id, dag_id=seal['dag_id'],
                report_node_id=binding['report_node_id'], report_occurrence=binding['report_occurrence'],
                report_digest=report_digest, schema_identity=declaration['schema_identity'],
                ordinal=declaration['request']['ordinal'], reference=reference)


def iter_native_stage_commits(journal, directory, *, parents, report_digest):
    """Yield original ACKs in source ordinal order, using bounded pages."""
    if len(parents) > 32:
        raise RecoveryContractError('Native stage parent action budget exceeded')
    count = 0
    limit = (journal.recovery_identity() or {}).get('limits', {}).get('max_commits', 16384)
    with journal._connection() as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone():
            return
    for parent in parents:
        previous = (-1, '')
        while True:
            with journal._connection() as db:
                rows = db.execute('SELECT ' + _text_column('s.scope_id', 128) + ',' + _text_column('c.commit_id', 128) +
                    ",CAST(json_extract(s.declaration,'$.request.ordinal') AS INTEGER) ord "
                    "FROM runtime_commit_scopes s JOIN runtime_commits c ON c.action_id=s.scope_id "
                    "WHERE s.parent_action_id=? AND json_extract(s.declaration,'$.schema')=? AND c.status='acked' "
                    "AND (ord>? OR (ord=? AND s.scope_id>?)) ORDER BY ord,s.scope_id LIMIT 64",
                    (parent,_NATIVE,previous[0],previous[0],previous[1])).fetchall()
            if not rows:
                break
            for scope, commit, ordinal in rows:
                identifier(scope)
                identifier(commit)
                count += 1
                if type(ordinal) is not int or ordinal < 0 or count > limit:
                    raise RecoveryContractError('Native stage history exceeds bounded scope contract')
                previous = (ordinal, scope)
                fact = native_stage_commit(journal, directory, scope_id=scope,
                    commit_id=commit, report_digest=report_digest)
                if fact is not None:
                    yield fact


def stream_scopes(journal, fence, action_id, node, *, max_commits, max_control_bytes,
                  schema='demiflow.write.v1', write_scope=None, readonly=False):
    if (schema not in _WRITE_SCHEMAS or write_scope not in (None, 'batch', 'whole')
            or type(max_commits) is not int or not 1 <= max_commits <= 16384
            or type(max_control_bytes) is not int or max_control_bytes < 1):
        raise DataflowError('INVALID_CONTRACT', 'Invalid bounded stream scope request')
    # The original table remains the authority. Its expression index orders
    # bounded pages without materializing every saved request in Python.
    with journal._connection() as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone():return
    ordinal="CAST(json_extract(declaration,'$.request.ordinal') AS INTEGER)"
    owner="json_extract(declaration,'$.node_id')"
    if not readonly:
        with journal.execution_guard(fence) as db:
            db.execute('CREATE INDEX IF NOT EXISTS runtime_stream_lance_order ON runtime_commit_scopes '
                       '(parent_action_id,'+owner+','+ordinal+',scope_id)')
    predicate = '' if write_scope is None else "AND json_extract(declaration,'$.request.scope')=? "
    values = () if write_scope is None else (write_scope,)
    previous=(-1,'');count=0
    while True:
        with journal._connection() as db:
            row=db.execute('SELECT ' + _text_column('scope_id', 128) + ',substr(CAST(declaration AS BLOB),1,?),'+ordinal+' FROM runtime_commit_scopes '
                'WHERE parent_action_id=? AND '+owner+"=? AND json_extract(declaration,'$.schema')=? " + predicate +
                'AND ('+ordinal+'>? OR ('+ordinal+'=? AND scope_id>?)) '
                'ORDER BY '+ordinal+',scope_id LIMIT 1',
                (min(65536,max_control_bytes)+1,action_id,node,schema,*values,previous[0],previous[0],previous[1])).fetchone()
        if row is None:return
        key,raw,current=row;count+=1
        identifier(key)
        if (type(current) is not int or current<0 or count>max_commits
                or type(raw) is not bytes or len(raw)>min(65536,max_control_bytes)):
            raise DataflowError('CORRUPT_ARTIFACT','Native stream scope exceeds bounded recovery contract')
        previous=(current,key)
        yield key,json.loads(raw)

def stream_scope(journal, action_id, key):
    with journal._connection() as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone():return None
        row=db.execute('SELECT ' + _text_column('parent_action_id', 128) + ',substr(CAST(declaration AS BLOB),1,65537) '
                       'FROM runtime_commit_scopes WHERE scope_id=?',(key,)).fetchone()
    if row is None:return None
    if row[0]!=action_id:raise DataflowError('FENCED','Stream scope belongs to another action')
    if type(row[1]) is not bytes or len(row[1]) > 65536:
        raise DataflowError('CORRUPT_ARTIFACT', 'Stream scope exceeds bounded recovery contract')
    value = json.loads(row[1])
    if type(value) is not dict or value.get('schema') not in _WRITE_SCHEMAS:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Unknown stream scope schema')
    return value


def iter_graph_write_facts(journal, action_id, occurrences, *, bounds):
    """Yield bounded original scope facts, checking each ordered ACKed prefix.

    Occurrences maps sealed write nodes to batch/whole. Pending scopes are also
    yielded, with their original status (None before an intent exists), so resume
    admission can distinguish a confirmed prefix from unresolved later effects.
    This read performs no target inspection, reconciliation or journal writes.
    """

    if len(occurrences) > bounds.max_nodes:
        raise DataflowError('BUDGET_EXCEEDED', 'Write receipt occurrences exceed graph bounds')
    maximum = min(16384, (journal.recovery_identity() or {}).get('limits', {}).get('max_commits', 16384))
    declaration_bytes = min(65536, bounds.max_control_bytes)
    with journal._connection() as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone():
            return
        if not db.in_transaction:
            db.execute('BEGIN')
        for occurrence, scope_kind in occurrences.items():
            previous = None
            work = partition = None
            finished = False
            next_ordinal = 0
            rows = db.execute(
                'SELECT ' + _text_column('s.scope_id', 128) + ',substr(CAST(s.declaration AS BLOB),1,?),' +
                "CASE WHEN c.action_id IS NULL THEN NULL ELSE coalesce(" + _text_column('c.commit_id', 128) + ", '') END,c.sequence," +
                "CASE WHEN c.action_id IS NULL THEN NULL ELSE coalesce(" + _text_column('c.status', 32) + ", '') END "
                "FROM runtime_commit_scopes s LEFT JOIN runtime_commits c ON c.action_id=s.scope_id "
                "WHERE s.parent_action_id=? AND json_extract(s.declaration,'$.schema')='demiflow.write.v1' "
                "AND json_extract(s.declaration,'$.node_id')=? "
                "ORDER BY CAST(json_extract(s.declaration,'$.request.ordinal') AS INTEGER),s.scope_id,c.sequence",
                (declaration_bytes + 1, action_id, occurrence))
            count = 0
            for scope_id, raw, commit_id, sequence, status in rows:
                identifier(scope_id)
                if commit_id is not None:
                    identifier(commit_id)
                    if type(sequence) is not int or sequence < 1 or status not in COMMIT_STATES:
                        raise DataflowError('CORRUPT_ARTIFACT', 'Write commit has invalid original phase or sequence')
                count += 1
                if count > maximum or len(raw) > declaration_bytes:
                    raise DataflowError('BUDGET_EXCEEDED', 'Write scope facts exceed original metadata bounds')
                declaration = json.loads(raw)
                body = declaration.get('request', {})
                ordinal = body.get('ordinal')
                if (body.get('scope') != scope_kind or type(ordinal) is not int or ordinal < 0
                        or scope_kind not in {'whole', 'batch'}):
                    raise DataflowError('CORRUPT_ARTIFACT', 'Write scope differs from its sealed occurrence')
                if status != 'acked':
                    yield dict(occurrence_id=occurrence, scope_id=scope_id, declaration=declaration,
                               commit_id=commit_id, status=status, receipt=None)
                    continue
                if sequence != 1 or ordinal != next_ordinal or finished:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Write receipts lack one ordered ACKed prefix')
                if previous is None:
                    work, partition = body.get('work_id'), body.get('partition')
                if body.get('work_id') != work or body.get('partition') != partition:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Write receipt prefix changed its original work')
                if scope_kind == 'whole':
                    if ordinal != 0:
                        raise DataflowError('CORRUPT_ARTIFACT', 'Whole write has more than one scope')
                    finished = True
                else:
                    if (declaration.get('previous_scope') != previous
                            or type(declaration.get('batch', {}).get('finish')) is not bool):
                        raise DataflowError('CORRUPT_ARTIFACT', 'Batch receipt lacks its original predecessor')
                    finished = declaration['batch']['finish']
                receipts = db.execute(
                    'SELECT ' + _text_column('sink_id', 128) + ',substr(CAST(document AS BLOB),1,?) FROM runtime_receipts WHERE commit_id=? LIMIT 2',
                    (bounds.max_control_bytes + 1, commit_id)).fetchall()
                if len(receipts) != 1 or len(receipts[0][1]) > bounds.max_control_bytes:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Write ACK lacks its one bounded target receipt')
                sink_id, receipt_raw = receipts[0]
                identifier(sink_id)
                receipt = json.loads(receipt_raw)
                if receipt.get('commit_id') != commit_id or receipt.get('sink_id') != sink_id:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Write receipt identity differs from its ACK')
                previous = [scope_id, commit_id]
                next_ordinal += 1
                yield dict(occurrence_id=occurrence, scope_id=scope_id, declaration=declaration,
                           commit_id=commit_id, status=status, receipt=receipt)


def confirmed_write_receipts(journal, action_id, occurrences, *, bounds):
    """Project one last ACK per write node; full batch history stays in the run."""
    from demiflow.execution.contracts.recovery_contract import document

    result = {}
    entries = iter_graph_write_facts(journal, action_id, occurrences, bounds=bounds)
    try:
        for entry in entries:
            if entry['status'] == 'acked':
                result[entry['occurrence_id']] = entry['receipt']
                document(result, bounds.max_control_bytes)
    finally:
        entries.close()
    return result
