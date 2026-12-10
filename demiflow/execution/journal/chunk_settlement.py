"""Original 15 writer facts for consumed domain responsibility, never refunds.

Only the current ACKed recovery generation qualifies a complete run publication
or evidence receipt. Physical bytes retain their original charge. 14's actual
GC is the only way a removed member or its refund can be recorded.
"""
from dataclasses import asdict
from contextlib import closing
import json
import time

from demiflow.execution.contracts.recovery_contract import identity, RecoveryContractError
from .artifact_closures import complete as complete_closure, contains as closure_contains


def _unchanged(db, action, generation):
    if db.execute('SELECT recovery_commit_id,recovery_revision FROM runtime_actions WHERE action_id=?',
            (action,)).fetchone() != (generation['confirmed_commit_id'], generation['revision']):
        raise RecoveryContractError('Scope takeover changed its original current generation')


def _closed(journal, db, scope, source_works):
    if (db.execute("SELECT 1 FROM runtime_artifact_scope_producers WHERE scope_id=? AND status!='retired' LIMIT 1",
                   (scope,)).fetchone()
            or db.execute('SELECT 1 FROM runtime_dataflow_staging s LEFT JOIN runtime_dataflow_settlements d '
                'USING(reservation_id) WHERE s.allocation_scope_id=? AND d.reservation_id IS NULL LIMIT 1', (scope,)).fetchone()
            or db.execute("SELECT 1 FROM runtime_artifact_closures WHERE allocation_scope_id=? AND status!='released' LIMIT 1",
                          (scope,)).fetchone()
            or db.execute("SELECT 1 FROM runtime_dataflow_gc WHERE allocation_scope_id=? AND status!='done' LIMIT 1",
                          (scope,)).fetchone()):
        return False
    # A source may already be doing a later chunk. Every non-source producer
    # must have released this exact work binding, not merely stopped business.
    rows = db.execute('SELECT worker_origin FROM runtime_artifact_scope_producers WHERE scope_id=?', (scope,)).fetchall()
    for (raw,) in rows:
        if raw is None:
            return False
        allocation, boot, work, epoch = json.loads(raw)
        if work in source_works:
            continue
        binding = db.execute('SELECT document FROM runtime_worker_bindings WHERE allocation_id=?', (allocation,)).fetchone()
        if binding is not None:
            value = json.loads(binding[0])
            if (value['boot_id'], value['work_id'], value['assignment_epoch']) == (boot, work, epoch):
                from .chunk_custody import _cleanup
                if not _cleanup(journal, db, raw):
                    return False
    return True


def _scope_pages(journal, fence, action_id, generation, *, limit, deadline):
    """Visit bounded pages once, including scopes behind a blocked first page."""
    after = ''
    while time.monotonic() < deadline:
        with journal.execution_guard(fence) as db:
            _unchanged(db, action_id, generation)
            rows = db.execute("SELECT scope_id,domain_id,split_ordinal,chunk_ordinal "
                "FROM runtime_artifact_scopes WHERE action_id=? AND status='closed' "
                "AND unused_bytes=0 AND scope_id>? ORDER BY scope_id LIMIT ?",
                (action_id, after, limit)).fetchall()
        if not rows:
            return
        for row in rows:
            if time.monotonic() >= deadline:
                return
            yield row
        after = rows[-1][0]


def reconcile(journal, fence, action_id, *, limit=64, deadline):
    """Reconcile a bounded original scope/member page against the same ACK.

    This is called by original 14 maintenance after staging/GC reconciliation.
    It neither accepts caller-selected roots nor manufactures consumption. The
    read-only settled_artifact_scopes remains the sole returned fact for 03.
    """
    from .recovery_generations import current, _read_image
    if type(limit) is not int or not 1 <= limit <= 64:
        raise ValueError('Scope settlement page exceeds budget')
    with journal.execution_guard(fence) as db:
        generation = current(db, action_id)
        if generation is None:
            return
        commit = generation['confirmed_commit_id']
        prepared = db.execute("SELECT prepared FROM runtime_commits WHERE commit_id=? AND action_id=? AND status='acked'",
                              (commit, action_id)).fetchone()
    decoded = _read_image(journal, action_id, commit, json.loads(prepared[0]))
    if decoded is None:
        return
    image, bounds, material, evidence, _ = decoded
    if image.schema != 'demiflow.dataflow_recovery_image.v6' or not evidence:
        return
    domains = {output.domain_id for output in image.drained_outputs}
    source_works = {key for key, work in image.cut.work_specs.items() if work.source_split_ids}
    # Only the original current publication and explicit evidence are eligible.
    # Generic recovery material (including resumable source input) is not.
    publication = set(image.confirmed_sinks.values())
    publication.update(output.data_ref for output in image.drained_outputs)
    publication.update(ref for value in image.contributions for ref in value.sinks.values()
                       if value.chunk is not None and value.chunk.domain_id in domains)
    from demiflow.execution.storage.objects import readonly_run_store
    from demiflow.execution.contracts.dataflow_codec import decode_wire
    remaining = bounds.max_control_bytes
    for domain in domains:
        for key, ref in image.chunk_frontiers[domain].retained_deliveries.items():
            if ref not in evidence or ref.size_bytes > remaining:
                raise RecoveryContractError('Publication takeover lacks its bounded original terminal evidence')
            if time.monotonic() >= deadline:
                return
            with closing(readonly_run_store(journal.directory, store_id=ref.store_id, bounds=bounds)) as store:
                with closing(store.read(ref, max_bytes=remaining)) as chunks:
                    value = decode_wire(b''.join(chunks), type_name='WorkCompletion', bounds=bounds)
            remaining -= ref.size_bytes
            if value.work_id != key or value.action_id != action_id or value.chunk.domain_id != domain:
                raise RecoveryContractError('Publication takeover changed original terminal membership')
            publication.update(value.sinks.values())
    operations = []
    for role, refs in (('material', publication), ('evidence', evidence)):
        owner = identity(['recovery-role-v1', action_id, commit, role])
        for ref in refs:
            if role == 'material' and ref not in material:
                raise RecoveryContractError('Publication takeover lacks its original material role')
            operations.append((identity(['recovery-role-hold-v1', owner, asdict(ref)]), owner, role, ref))
    if len(operations) > min(bounds.max_pending_events, journal.recovery_identity()['limits']['max_artifacts']):
        raise RecoveryContractError('Scope takeover receipts exceed their original bound')
    for scope, domain, split, chunk in _scope_pages(journal, fence, action_id, generation,
                                                   limit=limit, deadline=deadline):
        if time.monotonic() >= deadline:
            return
        frontier = image.chunk_frontiers.get(domain)
        if (domain not in domains or frontier is None or frontier.building_chunks or frontier.ready_work
                or frontier.completed or not frontier.released_position <= (split, chunk)
                    < (frontier.next_split_ordinal, frontier.next_chunk_ordinal)):
            continue
        with journal.execution_guard(fence) as db:
            _unchanged(db, action_id, generation)
            if not _closed(journal, db, scope, source_works):
                continue
            qualified = []
            for op, owner, role, ref in operations:
                row = db.execute('SELECT status,allocation_scope_id,recovery_action_id,recovery_commit_id,'
                    'recovery_role,owner,store_id,digest,key,member_count FROM runtime_artifact_closures '
                    'WHERE operation_id=?', (op,)).fetchone()
                if (row is None or row[:9] != ('complete', None, action_id, commit, role, owner,
                        ref.store_id, ref.digest, ref.key) or row[9] < 1
                        or not complete_closure(db, op)):
                    raise RecoveryContractError('Scope takeover lacks its exact complete current run receipt')
                qualified.append(op)
            rows = db.execute("SELECT store_id,digest,key,owner,charge_id,bytes FROM runtime_artifact_scope_members "
                "WHERE scope_id=? AND status!='removed' AND (transferred=0 OR takeover_commit_id IS NOT ?) "
                'ORDER BY store_id,digest,key,owner LIMIT ?', (scope, commit, limit)).fetchall()
            for store, digest, key, owner, charge, size in rows:
                if db.execute('SELECT charge_id,bytes FROM runtime_dataflow_objects WHERE store_id=? AND digest=?',
                              (store, digest)).fetchone() != (charge, size):
                    raise RecoveryContractError('Domain takeover lost its original physical charge')
                for op in qualified:
                    if closure_contains(db, op, store_id=store, digest=digest, key=key):
                        db.execute('UPDATE runtime_artifact_scope_members SET transferred=1,'
                            'takeover_operation_id=?,takeover_commit_id=? WHERE scope_id=? AND store_id=? '
                            'AND digest=? AND key=? AND owner=?', (op, commit, scope, store, digest, key, owner))
                        break
            if not db.execute("SELECT 1 FROM runtime_artifact_scope_members WHERE scope_id=? AND status!='removed' "
                    'AND (transferred=0 OR takeover_operation_id IS NULL OR takeover_commit_id IS NOT ?) LIMIT 1',
                    (scope, commit)).fetchone():
                db.execute("UPDATE runtime_artifact_scopes SET status='settled',revision=revision+1 "
                           "WHERE scope_id=? AND status='closed' AND unused_bytes=0", (scope,))
