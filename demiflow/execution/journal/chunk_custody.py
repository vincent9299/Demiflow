"""Scope transitions under the existing run fence and complete closure receipts."""
from __future__ import annotations

import json
from demiflow.execution.contracts.dataflow import ArtifactRef, WorkChunk, WorkCompletion
from demiflow.execution.contracts.dataflow_codec import encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identifier


def prepare(journal, scope_id, root, *, bounds):
    """14 has read the typed root and full material; 15 loads its sealed limits."""
    if scope_id is None:
        if root is not None:
            raise DataflowError('INVALID_CONTRACT', 'Chunk root requires its original scope')
        return None
    identifier(scope_id)
    if type(root) not in (WorkChunk, WorkCompletion):
        raise DataflowError('INVALID_CONTRACT', 'Scope closure requires its typed original chunk root')
    chunk = root if type(root) is WorkChunk else root.chunk
    if chunk is None or type(chunk.input_ref) is not ArtifactRef:
        raise DataflowError('INVALID_CONTRACT', 'Durable scope requires reliable original input')
    with journal._connection() as db:
        scope = db.execute('SELECT action_id,physical_digest,domain_id,split_ordinal,chunk_ordinal '
                           'FROM runtime_artifact_scopes WHERE scope_id=?', (scope_id,)).fetchone()
    if scope is None:
        raise DataflowError('FENCED', 'Closure has no original admitted scope')
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    sealed = load_execution_plan(journal.directory, scope[0], _max_carrier_bytes=bounds.max_control_bytes)
    physical = sealed['physical']
    policy = physical.chunk_policies.get(scope[2])
    if (physical.plan_id != scope[1] or policy is None
            or (chunk.domain_id, chunk.split_ordinal, chunk.chunk_ordinal) != scope[2:]
            or chunk.row_count > policy.max_rows or chunk.encoded_bytes > policy.max_input_bytes):
        raise DataflowError('FENCED', 'Complete chunk differs from its sealed original limits')
    raw = json.loads(encode_wire(chunk, type_name='WorkChunk', bounds=bounds))['payload']
    source_id = next(split.source_id for split in physical.splits if split.split_id == chunk.start_cursor.split_id)
    source_stage = next(stage.stage_id for stage in physical.stages if source_id in stage.occurrences)
    return root, document(raw, bounds.max_control_bytes).decode(), sealed['facts'], source_stage


def complete(journal, db, *, scope_id, context, origin, owner, ref, operation_id, seal=True):
    """Seal only in the transaction that completes every original root member."""
    if scope_id is None:
        return
    root, chunk_raw, facts, source_stage = context
    scope = db.execute('SELECT action_id,status,start_document,chunk_document FROM runtime_artifact_scopes WHERE scope_id=?',
                       (scope_id,)).fetchone()
    marker = db.execute('SELECT document FROM runtime_sources WHERE action_id=?',
                        (scope[0] + '-dataflow-sealed',)).fetchone()
    if marker is None or json.loads(marker[0]) != facts:
        raise DataflowError('FENCED', 'Chunk seal changed before complete custody')
    chunk = root if type(root) is WorkChunk else root.chunk
    raw = json.loads(chunk_raw)
    if (json.loads(scope[2]) != raw['start_cursor'] or scope[1] not in ('building', 'sealed')
            or scope[3] is not None and scope[3] != chunk_raw):
        raise DataflowError('FENCED', 'Chunk root changed its original source range')
    producer = db.execute('SELECT stage_id,owner,status FROM runtime_artifact_scope_producers '
                         'WHERE scope_id=? AND worker_origin=?', (scope_id, origin)).fetchone() if origin else None
    if producer is not None and ((type(root) is WorkChunk) != (producer[0] == source_stage)):
        raise DataflowError('FENCED', 'Producer final root differs from its original source/stage role')
    if scope[1] == 'building':
        # A driver receipt cannot create the source's ready fact. Its source
        # producer must first publish and hold the real typed input descriptor.
        if type(root) is not WorkChunk or producer is None or producer[1:] != (owner, 'live'):
            raise DataflowError('FENCED', 'Only the actual source can seal its complete building chunk')
        if seal:
            db.execute("UPDATE runtime_artifact_scopes SET chunk_document=?,status='sealed',revision=revision+1 WHERE scope_id=?",
                       (chunk_raw, scope_id))
    if producer is not None and owner == producer[1]:
        if producer[2] != 'live':
            raise DataflowError('FENCED', 'Original producer has already closed this scope')
        if type(root) is WorkCompletion:
            original = json.loads(origin)
            if ((root.allocation_id, root.boot_id, root.work_id, root.assignment_epoch) != tuple(original)
                    or root.action_id != scope[0] or root.stage_id != producer[0]):
                raise DataflowError('FENCED', 'Chunk output belongs to another original producer')
        reference = document(dict(digest=ref.digest, size_bytes=ref.size_bytes, store_id=ref.store_id,
                                  key=ref.key, media_type=ref.media_type)).decode()
        previous = db.execute('SELECT root_document,operation_id FROM runtime_artifact_scope_roots '
                              'WHERE scope_id=? AND owner=?', (scope_id, owner)).fetchone()
        if previous is not None and previous != (reference, operation_id):
            raise DataflowError('FENCED', 'Producer changed its original final root')
        if seal:
            db.execute('INSERT OR IGNORE INTO runtime_artifact_scope_roots VALUES (?,?,?,?)',
                       (scope_id, owner, reference, operation_id))


def _cleanup(journal, db, origin, *, require_closed_scope=True):
    # Borrow the same read-only 08 predicate inside this original 15 writer
    # transaction. No copied cleanup policy or caller-provided boolean.
    from demiflow.execution.hosts.run_state import RunResourceState
    allocation, boot, _, _ = json.loads(origin)
    binding = db.execute('SELECT document FROM runtime_worker_bindings WHERE allocation_id=?',
                         (allocation,)).fetchone()
    if binding is None:
        return False
    original = json.loads(binding[0])
    run_id = json.loads(db.execute('SELECT document FROM runtime_identity').fetchone()[0])['run_id']
    return RunResourceState(journal).confirmed_work_exit(run_id=run_id, fence=original['fence'],
        allocation_id=allocation, boot_id=boot, registered_boot=original['boot_id'], _db=db,
        require_closed_scope=require_closed_scope)


def _release_exited_closures(journal, fence, scope_id, origin, *, deadline=None, require_closed_scope=True):
    """Release only this dead producer's complete/incomplete member roles.

    Complete receiver/recovery owners are untouched. The same original release
    routine pages members; changing a descriptor to absent is never a shortcut.
    """
    from demiflow.execution.contracts.recovery_contract import identity
    while True:
        if deadline is not None:
            import time
            if time.monotonic() >= deadline:
                raise DataflowError('DEADLINE_EXCEEDED', 'Original producer retirement exceeded its deadline')
        with journal.execution_guard(fence) as db:
            if not _cleanup(journal, db, origin, require_closed_scope=require_closed_scope):
                raise DataflowError('FENCED', 'Incomplete closure requires actual original producer exit')
            row = db.execute("SELECT operation_id,root_document,owner,status,release_operation_id FROM runtime_artifact_closures "
                "WHERE allocation_scope_id IS ? AND worker_origin=? AND status!='released' "
                'ORDER BY operation_id LIMIT 1', (scope_id, origin)).fetchone()
            if row is None:
                return
            release = row[4] or identity(['abort-chunk-incomplete-v1', scope_id, origin, row[0]])
            db.execute("UPDATE runtime_artifact_closures SET status='releasing',release_operation_id=? "
                       "WHERE operation_id=? AND status IN ('registering','complete','releasing')", (release, row[0]))
        journal.release_artifact_closure(fence, ArtifactRef(**json.loads(row[1])),
                                        owner=row[2], operation_id=release)


def retire(journal, fence, scope_id, *, owner, transfer_operation_id, binding):
    from .artifact_closures import drain
    drain(journal, fence=fence)
    identifier(scope_id)
    identifier(owner)
    if transfer_operation_id is not None:
        identifier(transfer_operation_id)
    with journal.execution_guard(fence) as db:
        origin = journal._artifact_worker_origin(db, binding, cleanup=True)
        producer = db.execute('SELECT stage_id,worker_origin,status,transfer_operation_id '
            'FROM runtime_artifact_scope_producers WHERE scope_id=? AND owner=?', (scope_id, owner)).fetchone()
        if producer is None or origin is not None and origin != producer[1]:
            raise DataflowError('FENCED', 'Retirement has no original producer birth')
        if producer[2] == 'retired':
            if producer[3] != transfer_operation_id:
                raise DataflowError('FENCED', 'Retirement changed its original transfer receipt')
            return
        if db.execute('SELECT 1 FROM runtime_dataflow_staging s LEFT JOIN runtime_dataflow_settlements d '
                'USING(reservation_id) WHERE s.allocation_scope_id=? AND s.worker_origin=? '
                'AND d.reservation_id IS NULL LIMIT 1', (scope_id, producer[1])).fetchone():
            raise DataflowError('FENCED', 'Producer still has actual in-flight staging')
        if transfer_operation_id is None:
            if binding is not None or not _cleanup(journal, db, producer[1]):
                raise DataflowError('FENCED', 'Aborted producer lacks original physical cleanup confirmation')
        else:
            root = db.execute('SELECT root_document FROM runtime_artifact_scope_roots WHERE scope_id=? AND owner=?',
                              (scope_id, owner)).fetchone()
            receipt = db.execute('SELECT root_document,owner,status,allocation_scope_id FROM runtime_artifact_closures '
                                 'WHERE operation_id=?', (transfer_operation_id,)).fetchone()
            from .artifact_closures import complete as complete_closure
            if (root is None or receipt is None or receipt[0] != root[0] or receipt[1] == owner
                    or receipt[2] != 'complete' or receipt[3] != scope_id
                    or not complete_closure(db, transfer_operation_id)):
                raise DataflowError('FENCED', 'Producer lacks complete original final-root takeover')
        previous = producer[3]
        if producer[2] == 'retiring' and previous != transfer_operation_id:
            raise DataflowError('FENCED', 'In-flight retirement changed its original takeover')
        db.execute("UPDATE runtime_artifact_scope_producers SET status='retiring',transfer_operation_id=? "
                   'WHERE scope_id=? AND owner=?', (transfer_operation_id, scope_id, owner))
        db.execute('UPDATE runtime_artifact_scopes SET revision=revision+1 WHERE scope_id=?', (scope_id,))
    if transfer_operation_id is None:
        _release_exited_closures(journal, fence, scope_id, producer[1])
    with journal._connection() as db:
        own_root = db.execute('SELECT root_document FROM runtime_artifact_scope_roots WHERE scope_id=? AND owner=?',
                              (scope_id, owner)).fetchone()
    if own_root is not None and transfer_operation_id is not None:
        from demiflow.execution.contracts.recovery_contract import identity
        journal.release_artifact_closure(fence, ArtifactRef(**json.loads(own_root[0])), owner=owner,
            operation_id=identity(['retire-chunk-producer-root-v1', scope_id, owner, transfer_operation_id]), binding=binding)
    while True:
        with journal.execution_guard(fence) as db:
            journal._artifact_worker_origin(db, binding, cleanup=True)
            members = db.execute("SELECT store_id,digest,key FROM runtime_artifact_scope_members "
                "WHERE scope_id=? AND owner=? AND status='live' ORDER BY store_id,digest,key LIMIT 64",
                (scope_id, owner)).fetchall()
            for store, digest, key in members:
                db.execute("UPDATE runtime_artifact_scope_members SET status='retired' "
                           'WHERE scope_id=? AND owner=? AND store_id=? AND digest=? AND key=?',
                           (scope_id, owner, store, digest, key))
                aggregate = (digest, store, key, owner)
                from demiflow.execution.journal.chunk_scopes import has_owner
                if (not has_owner(db, aggregate) and not db.execute('SELECT 1 FROM runtime_artifact_closure_members '
                        'WHERE digest=? AND store_id=? AND key=? AND owner=?', aggregate).fetchone()):
                    db.execute('DELETE FROM artifact_owner WHERE digest=? AND store_id=? AND key=? AND owner=? AND direct=0', aggregate)
            if members:
                continue
            db.execute("UPDATE runtime_artifact_scope_producers SET status='retired' WHERE scope_id=? AND owner=?",
                       (scope_id, owner))
            # Future stages are not silently retired when a source finishes.
            # Aborting an entire scope is a separate physically-confirmed path.
            if not db.execute("SELECT 1 FROM runtime_artifact_scope_producers WHERE scope_id=? AND status!='retired' LIMIT 1",
                              (scope_id,)).fetchone():
                db.execute("UPDATE runtime_artifact_scopes SET status='closed',unused_bytes=0,revision=revision+1 WHERE scope_id=?",
                           (scope_id,))
            break
