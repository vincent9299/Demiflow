"""Interpret journal-proven historical cuts and their original recovery guarantees."""
from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass, replace
from demiflow.execution.contracts.dataflow import CapabilityReport, CutContribution, CutRequest, HistoricalBinding, RecoveryImage, SourceCursor
from demiflow.execution.contracts.dataflow_errors import DataflowError
_err = DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.contracts.dataflow_codec import history_carrier_reference as _carrier_ref
from demiflow.execution.storage.reading import read_history_carrier as _read_carrier, read_json_artifact as _store_read_json
from demiflow.execution.seal.plan import SEAL_SCHEMA as DATAFLOW_SEALED_SCHEMA, TRAINING_SEAL_SCHEMA
SEALED_PLAN_FACTS_SCHEMA = "demiflow.sealed_plan_facts.v1"
CHECKPOINT_MANIFEST_SCHEMA = "demiflow.checkpoint_manifest.v1"


_SOURCE_RECOVERY_KEYS = {
    'captures': ('action_id',),
    'closures': ('operation_id',),
    'closure_dependencies': ('operation_id', 'dependency_id'),
    'closure_members': ('operation_id', 'store_id', 'digest', 'key'),
    'owners': ('digest', 'store_id', 'key', 'owner'),
    'scopes': ('scope_id',),
    'producers': ('scope_id', 'stage_id', 'birth_index'),
    'scope_members': ('scope_id', 'store_id', 'digest', 'key', 'owner'),
    'scope_roots': ('scope_id', 'owner'),
    'staging': ('reservation_id',),
    'private_artifacts': ('path',),
    'gc': ('gc_id',),
    'effects': ('action_id', 'effect_id'),
    'workers': ('allocation_id',),
}


@dataclass(frozen=True, slots=True)
class _SourceRecoverySnapshot:
    """Volatile entry identities, never disposition or a second source ledger."""
    run_id: str
    attempt: int
    fence: str
    action_ids: tuple
    entries: tuple
    failure: tuple | None = None


def _source_recovery_pages(context, kind, bounds, *, retained=(), deadline=None):
    """Reserve each native page beside the caller's cumulative identities."""
    from demiflow.execution.contracts.control_memory import owned_control_memory
    after = ()
    while True:
        if deadline is not None and time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Original source inventory exceeded its entry deadline')
        held = owned_control_memory(retained, maximum=bounds.max_resident_bytes // 16, unique=True)
        remaining = bounds.max_resident_bytes // 16 - held
        if remaining < 4096:
            raise DataflowError('BUDGET_EXCEEDED', 'Original source inventory has no remaining page workspace')
        # 15 preflights its complete page before fetching; narrow that exact
        # reader budget so its page and our retained identities coexist.
        milliseconds = bounds.timeout_ms if deadline is None else int((deadline - time.monotonic()) * 1000)
        if milliseconds <= 0:
            raise DataflowError('DEADLINE_EXCEEDED', 'Original source inventory exceeded its entry deadline')
        page_bounds = replace(bounds, max_resident_bytes=remaining * 16,
                              timeout_ms=min(bounds.timeout_ms, milliseconds))
        page = context.journal.native_recovery_material_page(context.fence,
            kind=kind, bounds=page_bounds, after=after, limit=32)
        if deadline is not None and time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Original source inventory exceeded its entry deadline')
        if not page['available'] or page['missing_columns']:
            raise DataflowError('INCOMPATIBLE_HISTORY',
                'Original source recovery inventory is unavailable: ' + kind)
        yield page
        next_after = page['next_after']
        if next_after is None:
            return
        if type(next_after) is not tuple or next_after <= after:
            raise DataflowError('CORRUPT_ARTIFACT', 'Original source inventory did not advance')
        after = next_after
        del page


def _source_recovery_identity(kind, row, bounds, *, retained=()):
    """Keep primary keys and immutable origin digests, without copying bodies."""
    from demiflow.execution.contracts.recovery_contract import document
    key = tuple(row[name] for name in _SOURCE_RECOVERY_KEYS[kind])
    if any(type(value) not in (str, int) for value in key):
        raise DataflowError('CORRUPT_ARTIFACT', 'Original source inventory has no complete identity')
    # Mutable state, pending/recovery associations and byte charges are read
    # again at assertion time. They must never become cached disposal proof.
    fields = {
        'captures': ('checkpoint_cut_key', 'document'),
        'closures': ('owner', 'root_document', 'worker_origin', 'allocation_scope_id'),
        'closure_dependencies': (), 'closure_members': (),
        'owners': ('worker_origin',),
        'scopes': ('action_id', 'domain_id', 'split_ordinal', 'chunk_ordinal', 'physical_digest'),
        'producers': ('worker_origin',), 'scope_members': ('worker_origin',),
        'scope_roots': ('root_document',),
        'staging': ('store_id', 'device', 'inode', 'worker_origin', 'allocation_scope_id',
                    'checkpoint_cut_key', 'checkpoint_capture_id'),
        'private_artifacts': (), 'gc': ('store_id', 'digest', 'device', 'inode'),
        'effects': (), 'workers': (),
    }[kind]
    origin = [row[name] for name in fields]
    if kind == 'workers':
        worker = _source_recovery_decode(row['document'], retained, bounds, row)
        names = ('action_id', 'fence', 'boot_id')
        if type(worker) is not dict or any(type(worker.get(name)) is not str for name in names):
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Original worker has no complete physical origin')
        origin = [worker[name] for name in names]
    try:
        raw = document(origin, maximum=bounds.max_control_bytes)
    except RecoveryContractError as exc:
        raise DataflowError('BUDGET_EXCEEDED', 'Original source origin encoding exceeds its control bound') from exc
    return key, hashlib.sha256(raw).digest()


def capture_run_source_recovery(context, *, bounds):
    """Freeze original entry identities before any new action or preparation.

    01 calls this after the original claim and retains the opaque, bounded
    result. Historical inventory failures are deferred in that result so
    confirmed output reads remain available. A failed snapshot can never
    authorize source leasing; the later assertion raises its original error.
    No material body, disposition, or new durable authority is retained.
    """
    origin = context.ref.run_id, context.attempt, context.fence
    try:
        return _capture_run_source_recovery(context, origin, bounds)
    except DataflowError as exc:
        if exc.code not in ('INCOMPATIBLE_HISTORY', 'CORRUPT_ARTIFACT',
                            'BUDGET_EXCEEDED', 'DEADLINE_EXCEEDED'):
            raise
        return _SourceRecoverySnapshot(*origin, (), (), (exc.code,
            'Original entry source inventory could not be authenticated; ' + exc.code))


def _capture_run_source_recovery(context, origin, bounds):
    from demiflow.execution.contracts.control_memory import owned_control_memory
    from demiflow.execution.contracts.recovery_contract import document
    deadline = time.monotonic() + min(bounds.timeout_ms / 1000, max(0, context.deadline - time.time()))
    if time.monotonic() >= deadline:
        raise DataflowError('DEADLINE_EXCEEDED', 'Original source snapshot has no entry time remaining')
    held = owned_control_memory(origin, maximum=bounds.max_resident_bytes // 16, unique=True)
    remaining = bounds.max_resident_bytes // 16 - held
    if remaining < 4096:
        raise DataflowError('BUDGET_EXCEEDED', 'Original source snapshot has no action inventory workspace')
    actions = context.journal.native_recovery_action_ids(context.fence,
        bounds=replace(bounds, max_resident_bytes=remaining * 16, timeout_ms=max(1, min(bounds.timeout_ms,
            int((deadline - time.monotonic()) * 1000)))))
    if time.monotonic() >= deadline:
        raise DataflowError('DEADLINE_EXCEEDED', 'Original source snapshot exceeded its entry deadline')
    entries = []
    encoded_bytes = len(document([*origin, actions], maximum=bounds.max_control_bytes)) + 2
    for kind in _SOURCE_RECOVERY_KEYS:
        for page in _source_recovery_pages(context, kind, bounds, retained=(origin, actions, entries), deadline=deadline):
            for row in page['items']:
                # The native row and compact digest's encoding coexist before
                # construction; no raw JSON body survives in the snapshot.
                held = owned_control_memory((origin, actions, entries, page),
                    maximum=bounds.max_resident_bytes // 16, unique=True)
                # Only this row's identity projection is copied. All previous
                # entries and the native page stay in their original owners.
                owned_control_memory((row, row), maximum=bounds.max_resident_bytes // 16 - held)
                key, digest = _source_recovery_identity(kind, row, bounds, retained=(origin, actions, entries, page))
                item = kind, key, digest
                size = len(document([kind, key, digest.hex()], maximum=bounds.max_control_bytes)) + 1
                if encoded_bytes + size > bounds.max_control_bytes:
                    raise DataflowError('BUDGET_EXCEEDED', 'Original source recovery identities exceed the control bound')
                held = owned_control_memory((origin, actions, entries, page, item),
                                             maximum=bounds.max_resident_bytes // 16, unique=True)
                if held + 128 > bounds.max_resident_bytes // 16:
                    raise DataflowError('BUDGET_EXCEEDED', 'Original source identities cannot grow within their resident bound')
                entries.append(item)
                encoded_bytes += size
        del page
    held = owned_control_memory((origin, actions, entries), maximum=bounds.max_resident_bytes // 16, unique=True)
    if held + 256 + 8 * len(entries) > bounds.max_resident_bytes // 16:
        raise DataflowError('BUDGET_EXCEEDED', 'Original source snapshot cannot freeze within its resident bound')
    return _SourceRecoverySnapshot(*origin, actions, tuple(entries))


def _require_source_recovery_snapshot(context, snapshot):
    if (type(snapshot) is not _SourceRecoverySnapshot
            or (snapshot.run_id, snapshot.attempt, snapshot.fence)
               != (context.ref.run_id, context.attempt, context.fence)):
        raise DataflowError('FENCED', 'Source recovery requires this original entry snapshot')
    if snapshot.failure is not None:
        raise DataflowError(*snapshot.failure)



def _source_recovery_admit(state, bounds, *additional):
    from demiflow.execution.contracts.control_memory import owned_control_memory
    if type(state) is dict and 'deadline' in state and time.monotonic() >= state['deadline']:
        raise DataflowError('DEADLINE_EXCEEDED', 'Original source proof exceeded its deadline')
    return owned_control_memory((state, additional), maximum=bounds.max_resident_bytes // 16, unique=True)


def _source_recovery_reader_bounds(state, bounds, *additional):
    return _source_recovery_workspace_bounds(state, bounds, *additional, native=True)


def _source_recovery_workspace_bounds(state, bounds, *additional, native=False):
    held = _source_recovery_admit(state, bounds, *additional)
    remaining = bounds.max_resident_bytes // 16 - held
    if remaining < 4096:
        raise DataflowError('BUDGET_EXCEEDED', 'Original source proof has no remaining native reader workspace')
    milliseconds = int((state['deadline'] - time.monotonic()) * 1000)
    if milliseconds <= 0:
        raise DataflowError('DEADLINE_EXCEEDED', 'Original source proof exceeded its deadline')
    return replace(bounds, max_resident_bytes=remaining * (16 if native else 1),
                   timeout_ms=min(bounds.timeout_ms, milliseconds))


def _source_recovery_put(state, target, key, value, bounds, page=()):
    held = _source_recovery_admit(state, bounds, page, key, value)
    # Growing the builtin table may coexist with its old bucket array. Values
    # are borrowed, but charging only the new entry would miss that resize.
    if held + 512 + 128 * (len(target) + 1) > bounds.max_resident_bytes // 16:
        raise DataflowError('BUDGET_EXCEEDED', 'Run source proof exceeds its original metadata workspace')
    target[key] = value


def _source_recovery_decode(raw, state, bounds, page=()):
    from demiflow.execution.contracts.record_codec import decode_metadata
    held = _source_recovery_admit(state, bounds, page, raw)
    if type(raw) is not str or len(raw) > bounds.max_control_bytes:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Original source disposition lacks a bounded document')
    return decode_metadata(raw.encode(), bounds, resident_bytes=bounds.max_resident_bytes // 16, retained=held)


def _source_recovery_carrier(directory, ref, *, bounds, deadline, max_bytes):
    """Admit original reading bytes, then actual JSON structure before decode.

    14 authenticates the bounded bytes first and invokes our admission before
    json.loads. 16 scans that same bytearray without allocating the tree, so a
    wide identifier is not charged as one container for every encoded byte.
    The caller has already subtracted all retained source-recovery owners.
    """
    from demiflow.execution.contracts.record_codec import admit_workspace, raw_workspace
    from demiflow.execution.contracts.errors import PlanContractError
    from demiflow.execution.storage.reading import read_plan_artifact
    if type(ref) is not dict or type(ref.get('bytes')) is not int or ref['bytes'] < 0:
        raise DataflowError('CORRUPT_ARTIFACT', 'Original source carrier lacks its exact byte count')
    size = ref['bytes']
    if size > min(max_bytes, bounds.max_state_bytes, bounds.max_control_bytes):
        raise DataflowError('BUDGET_EXCEEDED', 'Original source carrier exceeds remaining byte bounds')
    def check():
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Original source carrier exceeded its entry deadline')
    check()
    # The reader's bounded chunk and bytearray resize coexist before decode.
    admit_workspace(2 * size + 65536, bounds)
    def admit_decode(raw):
        check()
        admit_workspace(raw_workspace(raw, typed=False) + 65536, bounds)
    try:
        value = read_plan_artifact(directory, ref, max_bytes=min(max_bytes, bounds.max_state_bytes,
            bounds.max_control_bytes), deadline=deadline, check_read=check,
            decode_admit=admit_decode)
    except PlanContractError as exc:
        code = 'BUDGET_EXCEEDED' if exc.reason == 'artifact_too_large' else 'CORRUPT_ARTIFACT'
        if exc.reason == 'unsafe_artifact':
            code = 'INVALID_CONTRACT'
        raise DataflowError(code, str(exc.detail)) from exc
    except (RecursionError, ValueError) as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'Original source carrier is not bounded JSON') from exc
    check()
    return value


def _source_recovery_private_rows(context, state, bounds):
    for page in _source_recovery_pages(context, 'private_artifacts', bounds,
                                     retained=state, deadline=state['deadline']):
        for row in page['items']:
            _source_recovery_put(state, state['private_rows'], row['path'], row, bounds, page)


def _source_recovery_publication(context, action_id, scope, fact, state, bounds):
    """Use 12's original participant grammar, then 14's actual typed material."""
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.outputs.material_roots import write_material_roots
    from demiflow.execution.outputs.write_history import confirmed_private_artifact_reference
    if fact['commit_id'] != identity([context.ref.run_id, scope, fact['sequence']]):
        raise DataflowError('FENCED', 'Original publication has another run or commit scope')
    action = context.journal.native_recovery_commit_scope(context.fence, scope,
        bounds=_source_recovery_reader_bounds(state, bounds, fact))
    if (action['scope_id'] != scope
            or action['parent_action_id'] != (None if scope == action_id else action_id)):
        raise DataflowError('FENCED', 'Original publication scope changed its native parent')
    declaration = action['declaration']
    prepared, receipts, intent = fact['prepared'], fact['receipts'], fact['intent']
    sinks = intent.get('sinks')
    if (type(sinks) is not list or len(sinks) != len(set(sinks))
            or set(sinks) != set(prepared['sinks']) or set(sinks) != set(receipts)):
        raise DataflowError('CORRUPT_ARTIFACT', 'Original ACK lost its exact publication participants')
    roots = []
    for sink in sinks:
        receipt = receipts[sink]
        if (receipt.get('commit_id'), receipt.get('sink_id')) != (fact['commit_id'], sink):
            raise DataflowError('FENCED', 'Original receipt has another commit or sink')
        selected = write_material_roots(declaration=declaration, prepared=prepared['sinks'][sink],
            receipt=receipt, bounds=_source_recovery_workspace_bounds(state, bounds, fact, action, roots))
        _source_recovery_admit(state, bounds, fact, action, roots, selected)
        roots.extend(selected)
    if roots:
        from demiflow.execution.storage.gc import material_closure_members
        material_closure_members(context,
            _source_recovery_workspace_bounds(state, bounds, fact, action, roots), roots)
        from demiflow.execution.contracts.record_codec import admit_workspace
        admit_workspace(512 + 512 * len(roots), _source_recovery_workspace_bounds(state, bounds, fact, action, roots))
        exact = frozenset((ref.store_id, ref.digest, ref.key) for ref in roots)
        _source_recovery_put(state, state['published'], fact['commit_id'], exact, bounds, (fact, action))
    for row in state['private_rows'].values():
        if (row['commit_id'] or row['reference_commit_id']) == fact['commit_id']:
            proof = confirmed_private_artifact_reference(row, declaration=declaration, commit=fact,
                bounds=_source_recovery_workspace_bounds(state, bounds, fact, action, roots))
            if proof is not None:
                _source_recovery_put(state, state['private_refs'], row['path'],
                    (fact['commit_id'], proof['bytes'], proof['sha256']), bounds, (fact, action))


def _source_recovery_commits(context, snapshot, state, bounds):
    """Every original native scope must finish its own publication protocol."""
    for action_id in snapshot.action_ids:
        if time.monotonic() >= state['deadline']:
            raise DataflowError('DEADLINE_EXCEEDED', 'Original source commit proof exceeded its deadline')
        live = {}
        _source_recovery_put(state, state, 'current_action', live, bounds)
        scopes = context.journal.native_recovery_commit_scopes(context.fence, action_id,
            bounds=_source_recovery_reader_bounds(state, bounds))
        _source_recovery_put(state, live, 'scopes', scopes, bounds)
        for scope in scopes:
            after = 0
            while True:
                # The previous parent ACK stays live while children are read.
                # The page port admits the next whole fact before decoding it.
                fact = context.journal.native_recovery_commit_page(context.fence, scope,
                    after_sequence=after, bounds=_source_recovery_workspace_bounds(state, bounds),
                    deadline=state['deadline'])
                if fact is None:
                    break
                _source_recovery_put(state, live, 'fact', fact, bounds)
                if (fact.get('action_id') != scope or type(fact.get('sequence')) is not int
                        or fact['sequence'] <= after):
                    raise DataflowError('CORRUPT_ARTIFACT', 'Original source commit page changed scope or failed to advance')
                after = fact['sequence']
                if fact['status'] != 'acked':
                    raise DataflowError('CAPACITY_PENDING', 'Original action or child scope still has an unconfirmed commit')
                commit = fact['commit_id']
                _source_recovery_put(state, state['acks'], commit, scope, bounds)
                prepared = fact['prepared']
                if type(prepared) is not dict or type(prepared.get('state')) is not dict:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Original ACK lost its prepared state')
                for ref in prepared['state'].values():
                    if type(ref) is not dict or not {'path', 'bytes', 'sha256'} <= ref.keys():
                        raise DataflowError('INCOMPATIBLE_HISTORY', 'Original ACK lacks a complete private state identity')
                    _source_recovery_put(state, state['states'], (commit, ref['path']),
                        (ref['bytes'], ref['sha256']), bounds)
                _source_recovery_publication(context, action_id, scope, fact, state, bounds)
                if scope == action_id:
                    live['latest'] = fact
                del fact, prepared
                # Loop variables can keep the old reference after its fact is
                # released; retain the compact proof, not an uncharged carrier.
                ref = None
                live.pop('fact')
        live.pop('scopes')
        del scopes
        generation = context.journal.recovery_generation(action_id,
            bounds=_source_recovery_workspace_bounds(state, bounds), deadline=state['deadline'])
        if generation is None:
            state.pop('current_action')
            del live
            continue
        _source_recovery_put(state, live, 'generation', generation, bounds)
        from demiflow.execution.seal.sealed_plans import load_execution_plan
        sealed = load_execution_plan(context.directory, action_id,
            bounds=_source_recovery_workspace_bounds(state, bounds), deadline=state['deadline'],
            purpose='confirmed_results')
        _source_recovery_put(state, live, 'plan', sealed, bounds)
        physical = sealed['physical']
        image = _checkpoint_image_from_fact(context.journal, context.directory, action_id, live.get('latest'),
            max_bytes=min(bounds.max_control_bytes, physical.bounds.max_control_bytes),
            bounds=_source_recovery_workspace_bounds(state, bounds), expected_plan_id=physical.plan_id,
            deadline=state['deadline'], run_identity={'run_id': context.ref.run_id})
        _source_recovery_put(state, live, 'image', image, bounds)
        if (image is None or image.commit_id != generation['confirmed_commit_id']
                or image.cut.plan_revision != physical.plan_revision):
            raise DataflowError('CORRUPT_ARTIFACT', 'Recovery generation differs from the latest original sealed ACK')
        from demiflow.execution.contracts.dataflow_codec import recovery_image_roots
        material, evidence = recovery_image_roots(image,
            bounds=_source_recovery_workspace_bounds(state, bounds))
        _source_recovery_put(state, live, 'roots', (material, evidence), bounds)
        # Only actual typed roots from the original ACK authorize retained
        # material. Evidence is verified as bytes, never followed as a new root.
        from demiflow.execution.storage.gc import material_closure_members
        from demiflow.execution.storage.objects import readonly_run_store
        from demiflow.execution.storage.reading import read_sealed_chunks
        held = _source_recovery_admit(state, bounds, image, material, evidence)
        remaining = bounds.max_resident_bytes // 16 - held
        if remaining < 4096:
            raise DataflowError('BUDGET_EXCEEDED', 'Source recovery has no remaining material proof workspace')
        from dataclasses import fields
        workspace = _source_recovery_workspace_bounds(state, bounds)
        trace_bounds = replace(physical.bounds, **{field.name:
            min(getattr(physical.bounds, field.name), getattr(workspace, field.name))
            for field in fields(workspace)})
        material_closure_members(context, trace_bounds, material)
        for ref in evidence:
            workspace = _source_recovery_workspace_bounds(state, bounds)
            trace_bounds = replace(trace_bounds, timeout_ms=min(trace_bounds.timeout_ms, workspace.timeout_ms))
            store = readonly_run_store(context.directory, store_id=ref.store_id, bounds=trace_bounds)
            try:
                for chunk in read_sealed_chunks(store, ref, media_type=ref.media_type,
                        max_bytes=physical.bounds.max_control_bytes):
                    _source_recovery_workspace_bounds(state, bounds, chunk)
                    del chunk
            finally:
                store.close()
        from demiflow.execution.contracts.record_codec import admit_workspace
        admit_workspace(512 + 512 * (len(material) + len(evidence)),
                        _source_recovery_workspace_bounds(state, bounds))
        roots = frozenset((role, ref.store_id, ref.digest, ref.key) for role, refs in
                          (('material', material), ('evidence', evidence)) for ref in refs)
        _source_recovery_put(state, state['generations'], action_id,
            (image.commit_id, roots), bounds)
        state.pop('current_action')
        del generation, sealed, physical, image, material, evidence, roots, live


def _source_recovery_closures(context, state, bounds):
    """Follow recorded descriptor dependencies from authenticated ACK roles."""
    for page in _source_recovery_pages(context, 'closures', bounds, retained=state, deadline=state['deadline']):
        for row in page['items']:
            op = row['operation_id']
            compact = row['status'], row['closure_state'], row['closure_revision']
            _source_recovery_put(state, state['closures'], op, compact, bounds, page)
            generation = state['generations'].get(row['recovery_action_id'])
            recovered = (generation is not None and row['recovery_commit_id'] == generation[0]
                and (row['recovery_role'], row['store_id'], row['digest'], row['key']) in generation[1])
            published = (row['store_id'], row['digest'], row['key']) in state['published'].get(row['owner'], ())
            independent = state['operator_closures'].get(op) == (
                row['owner'], row['store_id'], row['digest'], row['key'])
            if recovered or published or independent:
                if compact[:2] != ('complete', 'live'):
                    raise DataflowError('CORRUPT_ARTIFACT', 'Authenticated recovery root lost its complete descriptor')
                _source_recovery_put(state, state['adopted'], op, True, bounds, page)
    for depth in range(bounds.max_depth + 1):
        changed = False
        for page in _source_recovery_pages(context, 'closure_dependencies', bounds, retained=state, deadline=state['deadline']):
            for row in page['items']:
                if row['operation_id'] not in state['adopted']:
                    continue
                child = row['dependency_id']
                descriptor = state['closures'].get(child)
                if descriptor is None or descriptor[1:] != ('live', row['dependency_revision']):
                    raise DataflowError('CORRUPT_ARTIFACT', 'Recovery descriptor dependency changed its original revision')
                if child not in state['adopted']:
                    _source_recovery_put(state, state['adopted'], child, True, bounds, page)
                    changed = True
        if not changed:
            break
    else:
        raise DataflowError('BUDGET_EXCEEDED', 'Recovery descriptor dependencies exceed original depth')
    for page in _source_recovery_pages(context, 'closure_members', bounds, retained=state, deadline=state['deadline']):
        for row in page['items']:
            if row['operation_id'] in state['adopted']:
                owner = row['digest'], row['store_id'], row['key'], row['owner']
                _source_recovery_put(state, state['owners'], owner, True, bounds, page)


def assert_run_source_recovery(context, *, snapshot, bounds):
    """Verify disposal or original ACK custody of every entry-time obligation.

    The opaque snapshot must belong to this exclusive run entry. The method
    reads current native commits, descriptors and physical-exit evidence; it
    performs no cleanup, publication, retry, source grant or credit return.
    Unresolved original ownership raises CAPACITY_PENDING. A failed inventory
    snapshot raises its recorded error while separate confirmed reads remain
    available. 01 alone opens its existing source authority after success.
    """
    _require_source_recovery_snapshot(context, snapshot)
    context.assert_execution_control_ready()
    state = dict(snapshot=(snapshot.run_id, snapshot.attempt, snapshot.fence, snapshot.action_ids, snapshot.entries),
                 acks={}, states={}, generations={}, private_rows={}, private_refs={}, published={},
                 closures={}, adopted={}, owners={}, scopes={}, operator_closures={},
                 deadline=time.monotonic() + min(bounds.timeout_ms / 1000, max(0, context.deadline - time.time())))
    _source_recovery_private_rows(context, state, bounds)
    _source_recovery_commits(context, snapshot, state, bounds)
    state['private_rows'].clear()
    _source_recovery_operator_closures(context, snapshot, state, bounds)
    _source_recovery_closures(context, state, bounds)
    # Remember only original identities. New metadata created after entry is
    # not mistaken for a previous attempt's anonymous driver material.
    original = {}
    state['original'] = original
    for kind, key, digest in snapshot.entries:
        _source_recovery_put(state, original, (kind, key), digest, bounds)
    for kind in _SOURCE_RECOVERY_KEYS:
        for page in _source_recovery_pages(context, kind, bounds, retained=state, deadline=state['deadline']):
            for row in page['items']:
                key, digest = _source_recovery_identity(kind, row, bounds, retained=(state, page))
                previous = original.get((kind, key))
                if previous is None:
                    continue
                if digest != previous:
                    raise DataflowError('FENCED', 'Original source obligation changed its immutable origin')
                if not _source_recovery_disposed(context, kind, row, state, bounds, page):
                    raise DataflowError('CAPACITY_PENDING', 'Original source recovery still owns unresolved ' + kind)


def _source_recovery_operator_closures(context, snapshot, state, bounds):
    from ..journal.operator_checkpoints import confirmed_closures, confirmed_closure_authority
    from ..contracts.dataflow import ArtifactRef
    from ..storage.gc import material_closure_members
    for action_id in snapshot.action_ids:
        authority = confirmed_closure_authority(context.journal, action_id, fence=context.fence,
            bounds=_source_recovery_workspace_bounds(state, bounds), deadline=state['deadline'])
        if authority is None:
            continue
        _source_recovery_put(state, state, 'operator_authority', authority, bounds)
        try:
            for item in confirmed_closures(context.journal, action_id, fence=context.fence,
                    bounds=_source_recovery_workspace_bounds(state, bounds), deadline=state['deadline'],
                    authority=authority):
                reference = ArtifactRef(**item['reference'])
                workspace = _source_recovery_workspace_bounds(state, bounds, item)
                material_closure_members(context, workspace, (reference,))
                _source_recovery_put(state, state['operator_closures'], item['operation_id'],
                    (item['owner'], reference.store_id, reference.digest, reference.key), bounds, item)
        finally:
            del state['operator_authority']


def _source_recovery_disposed(context, kind, row, state, bounds, page):
    if kind in ('captures', 'staging', 'gc'):
        return False  # Original cleanup must actually retire these records.
    if kind == 'closures':
        return (row['operation_id'] in state['adopted']
                or (row['status'], row['closure_state']) == ('released', 'retired'))
    if kind == 'closure_dependencies':
        return row['operation_id'] in state['adopted'] and row['dependency_id'] in state['adopted']
    if kind == 'closure_members':
        return row['operation_id'] in state['adopted']
    if kind == 'owners':
        key = row['digest'], row['store_id'], row['key'], row['owner']
        return row['direct'] == 0 and key in state['owners']
    if kind == 'scopes':
        _source_recovery_put(state, state['scopes'], row['scope_id'], row['status'], bounds, page)
        return row['status'] in ('closed', 'settled') and row['unused_bytes'] == 0
    if kind == 'producers':
        return row['status'] == 'retired' and state['scopes'].get(row['scope_id']) in ('closed', 'settled')
    if kind == 'scope_members':
        return (row['status'] == 'removed' or row['transferred'] == 1
                and row['takeover_operation_id'] in state['adopted']
                and row['takeover_commit_id'] in state['acks'])
    if kind == 'scope_roots':
        return state['scopes'].get(row['scope_id']) in ('closed', 'settled')
    if kind == 'private_artifacts':
        proof = state['states'].get((row['reference_commit_id'], row['path']))
        # Protection controls collection, not whether the original ACK named
        # these exact bytes. Retired old carriers may await actual collection;
        # neither that flag nor an arbitrary private path grants admission.
        if proof is None:
            published = state['private_refs'].get(row['path'])
            if published is None or published[0] != (row['commit_id'] or row['reference_commit_id']):
                return False
            proof = published[1:]
            if proof[0] != row['bytes']:
                raise DataflowError('CORRUPT_ARTIFACT', 'Original private publication changed its confirmed byte count')
            # Publication may name native binary bytes. Authenticate those
            # exact bytes without decoding a body or starting another budget.
            from pathlib import Path
            from demiflow.execution.storage.artifact_proof import verify_artifact
            relative = Path(row['path'])
            if relative.is_absolute() or '..' in relative.parts:
                raise DataflowError('CORRUPT_ARTIFACT', 'Original private publication escapes its run')
            workspace = _source_recovery_workspace_bounds(state, bounds, page)
            from demiflow.execution.contracts.recovery_contract import RecoveryContractError
            try:
                path = context.directory / relative
                if len(relative.parts) > 1 and relative.parts[1].startswith('@objects-'):
                    path = context.journal.confirmed_private_artifact_path(context.fence, row['path'],
                        commit_id=row['commit_id'] or row['reference_commit_id'], size_bytes=proof[0])
                result = verify_artifact(context, path, proof[0], proof[1],
                    bounds=workspace, retained=0, deadline=state['deadline'])
            except RecoveryContractError as error:
                raise DataflowError('CORRUPT_ARTIFACT', 'Original private publication digest differs') from error
            if result is not None:
                raise DataflowError('UNKNOWN_EFFECT', 'Original binary proof did not confirm successful verification')
            # This also checks the original absolute cutoff after a cache hit.
            _source_recovery_workspace_bounds(state, bounds, page)
            return True
        if proof[0] != row['bytes']:
            raise DataflowError('CORRUPT_ARTIFACT', 'Original private artifact changed its confirmed byte count')
        _source_recovery_carrier(context.directory, dict(path=row['path'], bytes=proof[0], sha256=proof[1]),
            max_bytes=bounds.max_state_bytes, bounds=_source_recovery_workspace_bounds(state, bounds, page),
            deadline=state['deadline'])
        return True
    if kind == 'effects':
        effect = _source_recovery_decode(row['document'], state, bounds, page)
        return type(effect) is dict and effect.get('state') in ('confirmed', 'unsent')
    if kind == 'workers':
        worker = _source_recovery_decode(row['document'], state, bounds, page)
        if type(worker) is not dict or not all(type(worker.get(key)) is str for key in ('fence', 'boot_id')):
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Original worker lost its physical birth identity')
        from demiflow.execution.hosts.run_state import RunResourceState
        resources = RunResourceState(context.journal)
        identity = dict(run_id=context.ref.run_id, fence=worker['fence'],
                        allocation_id=row['allocation_id'], boot_id=worker['boot_id'])
        if resources.confirmed_work_exit(**identity, registered_boot=worker['boot_id']):
            return True
        return (worker.get('business_enabled') is False and worker.get('program_loading') is False
                and all(k in worker and worker[k] is None for k in ('assignment_epoch', 'work_id', 'partition_id'))
                and resources.confirmed_unstarted_worker(**identity, recovery_fence=context.fence, bounds=bounds))
    raise DataflowError('INTERNAL_PROTOCOL', 'Unknown original source recovery inventory kind')



def checkpoint_material_roots(carrier: dict, *, bounds):
    """Project a journal-selected carrier's typed roots without granting an ACK.

    15 chooses the live prepared state; 14 authenticates its original bytes.
    This pure projection never follows files/peers or treats business Json as
    references. Unsupported old ID-only material prevents a complete GC trace.
    """
    from demiflow.execution.contracts.dataflow import _ident, _sha256
    from demiflow.execution.contracts.dataflow_codec import (
        _check_bounds, _measure_document, _walk_budget, decode_wire_document, recovery_image_roots)
    from demiflow.execution.contracts.checkpoint import (
        artifact_from_json, contribution_from_json, cut_from_json, cursor_from_json)
    _check_bounds(bounds)
    if type(carrier) is not dict:
        raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint material carrier is not an object')
    _walk_budget(carrier, bounds.max_depth)
    _measure_document(carrier, bounds)
    schema = carrier.get('schema')
    if schema in ('demiflow.dataflow_cut.v5', 'demiflow.dataflow_cut.v6'):
        fields = {'schema', 'run_id', 'action_id', 'attempt', 'fence', 'plan_id', 'image', 'residency'}
        if schema == 'demiflow.dataflow_cut.v5':
            fields.add('native_queue')
        if set(carrier) != fields:
            raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint material carrier has unexpected fields')
        if carrier.get('native_queue') is not None:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Retired queue has no complete typed material projection')
        for name in ('run_id', 'action_id', 'fence'):
            _ident(carrier[name], 'checkpoint ' + name)
        _sha256(carrier['plan_id'], 'checkpoint plan')
        if type(carrier['attempt']) is not int or carrier['attempt'] < 1:
            raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint material attempt is invalid')
        image = decode_wire_document(carrier['image'], type_name='RecoveryImage', bounds=bounds)
        material, evidence = recovery_image_roots(image, bounds=bounds)
        if not set(_carrier_residency_roots(carrier['residency'])) <= set(material):
            raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint residency omits its declared material role')
        return material, evidence
    if schema != 'demiflow.dataflow_cut.v3':
        # Native manifest channels/effects/receipts and code manifests carry
        # IDs, not complete byte references. Do not guess paths or drop them.
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Checkpoint carrier has no complete typed material projection')
    required = {'schema', 'cut', 'contributions', 'dataflow.sources.v3'}
    if not required <= set(carrier) or set(carrier) - required - {'residency', 'model_bindings', 'native_queue'}:
        raise DataflowError('CORRUPT_ARTIFACT', 'Legacy checkpoint material carrier has unexpected fields')
    if carrier.get('native_queue') is not None:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Retired queue has no complete typed material projection')
    cut = cut_from_json(carrier['cut'])
    if cut.work_specs is not None:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Legacy carrier lacks explicit logical work material roles')
    if type(carrier['contributions']) is not list or type(carrier['dataflow.sources.v3']) is not list:
        raise DataflowError('CORRUPT_ARTIFACT', 'Legacy checkpoint roots are not original lists')
    bindings = carrier.get('model_bindings')
    if bindings is not None:
        if type(bindings) is not dict:
            raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint model bindings are not value identities')
        for occurrence, digest in bindings.items():
            _ident(occurrence, 'model occurrence')
            _sha256(digest, 'model value digest')
    material = set(_carrier_residency_roots(carrier.get('residency')))
    cursors = [cursor_from_json(value) for value in carrier['dataflow.sources.v3']]
    for document in carrier['contributions']:
        value = contribution_from_json(document)
        if value.work_id is not None:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Legacy contribution lacks explicit logical work material roles')
        material.update(value.operator_states.values())
        material.update((*value.buffers, *value.effects, *value.sinks.values()))
        material.update(artifact_from_json(dict(ref)) for ref in value.channels.values())
        cursors.extend(value.sources)
    for cursor in cursors:
        material.update(cursor.pending_refs)
        if cursor.lease_ref is not None:
            material.add(cursor.lease_ref)
    return tuple(sorted(material, key=lambda ref: (ref.store_id, ref.key, ref.digest, ref.size_bytes, ref.media_type))), ()


def _carrier_residency_roots(value):
    """Read only the original residency format's explicit material slots."""
    from demiflow.execution.contracts.dataflow import _ident
    from .residency import FINITE_SCHEMA, FINITE_WAVE_SCHEMA, DURABLE_SCHEMA, PARTITION_SCHEMA, residency_material_roots
    if value is None:
        return ()
    if type(value) is not dict:
        raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint residency is not an object')
    schema = value.get('schema')
    fields = {'schema', 'active_stages', 'completed_stages', 'phase_complete', 'finite_seals'}
    if schema == FINITE_SCHEMA:
        if 'satisfied_source_splits' in value:
            fields.add('satisfied_source_splits')
    elif schema == FINITE_WAVE_SCHEMA:
        fields.update(('satisfied_source_splits', 'pending_partitions'))
        pending = value.get('pending_partitions')
        if (type(pending) is not list or any(type(part) is not str for part in pending)
                or pending != sorted(set(pending))):
            raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint pending partitions are not original identities')
        for part in pending:
            _ident(part, 'pending partition')
    elif schema in (DURABLE_SCHEMA, PARTITION_SCHEMA):
        fields.update(('epoch', 'visited_stages', 'satisfied_source_splits', 'deliveries', 'edge_eoi', 'satisfied_inputs'))
        if schema == PARTITION_SCHEMA:
            fields.update(('active_partitions', 'visited_partitions', 'completed_partitions'))
    else:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Checkpoint residency has no typed material projection')
    if set(value) != fields or type(value['finite_seals']) is not dict:
        raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint residency has unexpected material fields')
    if schema not in (FINITE_SCHEMA, FINITE_WAVE_SCHEMA):
        if type(value['deliveries']) is not dict:
            raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint deliveries are not original facts')
        for entry in value['deliveries'].values():
            if type(entry) is not dict or set(entry) != {'payload', 'consumed', 'producer_cut', 'consumer_cut'}:
                raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint delivery has unexpected fields')
            payload = entry['payload']
            if type(payload) is not dict:
                raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint delivery has no material payload')
            if 'block' not in payload and set(payload) != {
                    'delivery_id', 'producer_partition', 'target_partition', 'edge_id',
                    'record_id', 'sequence', 'route_epoch', 'route_sequence', 'ref'}:
                raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint legacy delivery has unexpected material fields')
    return tuple(residency_material_roots(value))


def latest_checkpoint_image(journal, directory, action_id, *, max_bytes):
    """Translate the latest acked native checkpoint manifest into a RecoveryImage.

    Only the journal-proven committed cut is an authority; files alone never are.
    Returns None when the action has no committed native checkpoint (the caller
    then reports an honest incompatible history rather than fabricating state).
    """
    from contextlib import closing
    if type(max_bytes) is not int or max_bytes <= 0:
        raise DataflowError('INVALID_CONTRACT', 'Checkpoint history requires a positive byte budget')
    fact = None
    with closing(journal.iter_execution_commits(action_id)) as commits:
        for current in commits:
            if current['status'] == 'acked':
                fact = current
    return _checkpoint_image_from_fact(journal, directory, action_id, fact, max_bytes=max_bytes)


def _checkpoint_image_from_fact(journal, directory, action_id, fact, *, max_bytes, bounds=None,
                                expected_plan_id=None, deadline=None, run_identity=None):
    """Interpret one already selected ACK without rescanning its journal."""
    if fact is None:
        return None
    if type(fact['prepared']) is not dict:
        raise DataflowError('CORRUPT_ARTIFACT', 'Latest ACK has no original prepared state')
    states = fact["prepared"].get("state")
    if type(states) is not dict:
        raise DataflowError('CORRUPT_ARTIFACT', 'ACKed state references are not an object')
    for state_id, ref in states.items():
        if type(ref) is not dict or set(ref) not in ({'path', 'sha256', 'bytes'},
                                                    {'state_id', 'path', 'sha256', 'bytes'}):
            raise DataflowError('CORRUPT_ARTIFACT', 'ACKed state has no complete original carrier reference')
        if 'state_id' in ref:
            from demiflow.execution.contracts.recovery_contract import identifier
            identifier(ref['state_id'])
            if ref['state_id'] != state_id or ref['path'] != 'state/' + ref['sha256'] + '.json':
                raise DataflowError('CORRUPT_ARTIFACT', 'Original checkpoint state reference escapes its owner')
            ref = {key: ref[key] for key in ('path', 'sha256', 'bytes')}
        # A journal-selected carrier is authoritative. Missing or corrupt bytes
        # cannot be reinterpreted as an action without a recognized checkpoint.
        manifest = (_read_carrier(directory, ref, max_bytes=max_bytes) if bounds is None else
            _source_recovery_carrier(directory, ref, bounds=bounds, deadline=deadline, max_bytes=max_bytes))
        if manifest.get('schema') in ('demiflow.dataflow_cut.v5', 'demiflow.dataflow_cut.v6'):
            if expected_plan_id is not None and manifest.get('plan_id') != expected_plan_id:
                raise DataflowError('FENCED', 'Original ACK carrier differs from the sealed physical plan')
            origin = journal.recovery_identity() if run_identity is None else run_identity
            return _sealed_image(manifest, fact, origin, action_id, max_bytes,
                                 bounds=bounds)
        if manifest.get("schema_version") == CHECKPOINT_MANIFEST_SCHEMA:
            if manifest.get('action_id') != action_id or manifest.get('run_id') != journal.recovery_identity()['run_id']:
                raise DataflowError('CORRUPT_ARTIFACT', 'Historical checkpoint belongs to another run or action')
            return _translate_manifest(manifest, fact)
    return None


def _sealed_image(carrier, fact, run_identity, action_id, max_bytes, *, bounds=None):
    """Decode only the ACKed image; material reclamation is not a history read."""
    from dataclasses import replace
    from demiflow.execution.contracts.dataflow_codec import decode_wire_document
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.seal.sealed_plans import sealed_read_bounds
    from .coordinator import _CUT_STATE_KEY, _whole_cut_id
    expected = {'schema', 'run_id', 'action_id', 'attempt', 'fence', 'plan_id', 'image', 'residency'}
    if carrier['schema'] == 'demiflow.dataflow_cut.v5':
        expected.add('native_queue')
        if carrier.get('native_queue') is not None:
            raise DataflowError('INCOMPATIBLE_HISTORY',
                'Retired queue state cannot resume; original confirmed results remain readable, start a new run')
    if (set(carrier) != expected or carrier['run_id'] != run_identity['run_id']
            or carrier['action_id'] != action_id or fact['action_id'] != action_id
            or type(carrier['attempt']) is not int or carrier['attempt'] < 1
            or type(carrier['fence']) is not str or not carrier['fence']
            or fact['status'] != 'acked' or set(fact['prepared']['state']) != {_CUT_STATE_KEY}
            or fact['intent']['states'] != [_CUT_STATE_KEY]
            or set(fact['prepared']['sinks']) != set(fact['intent']['sinks'])
            or set(fact['receipts']) != set(fact['intent']['sinks'])
            or fact['commit_id'] != identity([carrier['run_id'], action_id, fact['sequence']])):
        raise DataflowError('CORRUPT_ARTIFACT', 'Historical image differs from its original ACK carrier')
    if bounds is None:
        bounds = replace(sealed_read_bounds(), max_control_bytes=max_bytes)
    else:
        from demiflow.execution.contracts.control_memory import owned_control_memory
        held = owned_control_memory((carrier, fact, run_identity), maximum=bounds.max_resident_bytes, unique=True)
        remaining = bounds.max_resident_bytes - held
        if remaining < 1:
            raise DataflowError('BUDGET_EXCEEDED', 'Original ACK has no remaining image decode workspace')
        bounds = replace(bounds, max_control_bytes=min(bounds.max_control_bytes, max_bytes),
                         max_resident_bytes=remaining)
    try:
        image = decode_wire_document(carrier['image'], type_name='RecoveryImage', bounds=bounds)
    except DataflowError as exc:
        if exc.code == 'BUDGET_EXCEEDED':
            raise
        raise DataflowError('CORRUPT_ARTIFACT', 'ACKed carrier contains an invalid recovery image') from exc
    cut = image.cut
    if (image.commit_id != fact['commit_id'] or cut.sequence != fact['sequence']
            or cut.work_specs is None
            or cut.cut_id != _whole_cut_id(carrier['run_id'], action_id, carrier['attempt'],
                carrier['fence'], cut.plan_revision, cut.route_epoch, cut.sequence)
            or set(image.confirmed_sinks) != set(fact['prepared']['sinks'])):
        raise DataflowError('CORRUPT_ARTIFACT', 'Historical recovery image identity differs from its ACK')
    return image


def _translate_manifest(manifest, fact):
    """Pure translation of one native checkpoint manifest into a RecoveryImage.

    Preserves the original checkpoint/commit identity and effect/sink references.
    The single-source scalar progress is carried as ONE source cursor; it is never
    expanded into a guessed multi-source vector. Unknown top-level fields are
    rejected so a future format cannot be silently mis-read.
    """
    allowed = {"schema_version", "checkpoint_id", "run_id", "action_id", "epoch",
               "topology_revision", "route_epoch", "plan_revision", "artifact_manifest_ref",
               "participants", "source_progress", "channel_cuts", "operator_states",
               "inflight", "sink_receipts", "seal"}
    if type(manifest) is not dict or set(manifest) != allowed or manifest['schema_version'] != CHECKPOINT_MANIFEST_SCHEMA:
        raise _err("INCOMPATIBLE_HISTORY", "checkpoint manifest has unknown fields")
    if type(manifest.get('seal')) is not dict or manifest['seal'].get("sealed") is not True:
        raise _err("INCOMPATIBLE_HISTORY", "checkpoint manifest is not sealed")
    seal = manifest['seal']
    if (set(seal) - {'sealed', 'digest'} or 'digest' in seal and
            (type(seal['digest']) is not str or len(seal['digest']) != 64
             or set(seal['digest']) - set('0123456789abcdef'))):
        raise _err('INCOMPATIBLE_HISTORY', 'checkpoint seal description is unsupported')
    if (type(fact['sequence']) is not int or fact['sequence'] < 1
            or any(type(manifest[key]) is not int or manifest[key] < 0
                   for key in ('epoch', 'topology_revision', 'plan_revision', 'route_epoch'))):
        raise _err('INCOMPATIBLE_HISTORY', 'checkpoint revisions or native sequence are invalid')
    for key in ('channel_cuts', 'operator_states', 'inflight', 'sink_receipts'):
        if type(manifest[key]) is not list:
            raise _err('INCOMPATIBLE_HISTORY', 'checkpoint ' + key + ' must retain its original list')
    participants = manifest["participants"]
    if type(participants) is not dict or set(participants) - {'sources', 'channels', 'operators', 'sinks'}:
        raise _err('INCOMPATIBLE_HISTORY', 'checkpoint participants are not an object')
    sources = participants.get("sources", [])
    progress = manifest["source_progress"]
    if type(sources) is not list or type(progress) is not list:
        raise _err("INCOMPATIBLE_HISTORY", "checkpoint source progress does not match participants")
    if (manifest['inflight'] or manifest['sink_receipts'] or manifest['channel_cuts']
            or participants.get('channels') or participants.get('sinks')):
        raise _err('INCOMPATIBLE_HISTORY',
                   'native effect, sink or channel history lacks a complete content reference; original results remain readable')
    progress_by_key = {}
    for item in progress:
        if type(item) is not dict or set(item) != {'source_id', 'partition_id', 'position'}:
            raise _err("INCOMPATIBLE_HISTORY", "checkpoint source progress entry is unsupported")
        key = (item['source_id'], item['partition_id'])
        if any(type(part) is not str for part in key) or key in progress_by_key:
            raise _err('INCOMPATIBLE_HISTORY', 'checkpoint source progress has duplicate or invalid identity')
        progress_by_key[key] = item
    if len(sources) != len(progress_by_key):
        raise _err("INCOMPATIBLE_HISTORY", "checkpoint source progress does not cover every source")
    cursors = []
    source_keys = set()
    for source in sources:
        if type(source) is not dict or set(source) != {'source_id', 'partition_id'}:
            raise _err('INCOMPATIBLE_HISTORY', 'checkpoint source participant is unsupported')
        key = (source['source_id'], source['partition_id'])
        if any(type(part) is not str for part in key) or key in source_keys:
            raise _err('INCOMPATIBLE_HISTORY', 'checkpoint source participants have duplicate or invalid identity')
        source_keys.add(key)
        item = progress_by_key.get(key)
        if item is None:
            raise _err("INCOMPATIBLE_HISTORY", "checkpoint source has no matching progress entry")
        position = item['position']
        ordinal = position.get('next_ordinal') if type(position) is dict else None
        if type(position) is not dict or set(position) != {'next_ordinal'} or type(ordinal) is not int or ordinal < 0:
            raise _err("INCOMPATIBLE_HISTORY",
                       "checkpoint source position is not a translatable scalar ordinal")
        split_id = hashlib.sha256(json.dumps(
            ["dataflow-split-v1", source["source_id"], source["partition_id"]],
            sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        cursors.append(SourceCursor(split_id=split_id, offset={"next_ordinal": ordinal},
                                    next_sequence=ordinal, end_of_input=False,
                                    lease_ref=None, pending_refs=()))
    cut_id = hashlib.sha256(json.dumps(
        ["dataflow-cut-v3", manifest["action_id"], manifest["plan_revision"],
         manifest["route_epoch"], manifest["checkpoint_id"]],
        sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    operator_states = {}
    for entry in manifest["operator_states"]:
        if (type(entry) is not dict or not {'occurrence_id', 'state_ref'} <= set(entry)
                or set(entry) - {'occurrence_id', 'state_ref', 'logical_node_id', 'partition_id', 'state_schema_version'}
                or type(entry['occurrence_id']) is not str):
            raise _err('INCOMPATIBLE_HISTORY', 'checkpoint operator state entry is unsupported')
        ref = entry.get("state_ref")
        if (type(ref) is not dict or set(ref) not in ({'path', 'sha256', 'bytes'},
                {'state_id', 'path', 'sha256', 'bytes'}) or entry['occurrence_id'] in operator_states):
            raise _err('INCOMPATIBLE_HISTORY', 'checkpoint operator state has no unique content reference')
        try:
            operator_states[entry['occurrence_id']] = _carrier_ref(ref)
        except DataflowError as error:
            raise _err('INCOMPATIBLE_HISTORY', 'checkpoint state content reference is invalid') from error
    # These native fields carry journal IDs/offsets, not content references.
    # Neither a 64-digit ID nor a sealed flag proves bytes, EOF or known effects.
    if 'operators' in participants:
        operators = participants['operators']
        if (type(operators) is not list or any(type(item) is not dict
                or type(item.get('occurrence_id')) is not str for item in operators)
                or len(operators) != len({item['occurrence_id'] for item in operators})
                or {item['occurrence_id'] for item in operators} != set(operator_states)):
            raise _err('INCOMPATIBLE_HISTORY', 'checkpoint state does not cover unique operator participants')
    participant_ids = tuple(sorted({s['source_id'] for s in sources} | set(operator_states)))
    cut = CutRequest(cut_id=cut_id, sequence=fact['sequence'],
                     plan_revision=manifest['plan_revision'], route_epoch=manifest['route_epoch'],
                     participants=participant_ids, final=False)
    contribution = CutContribution(
        cut_id=cut_id, participant_id=manifest["action_id"], boot_id=manifest["checkpoint_id"],
        sources=tuple(cursors), operator_states=operator_states, channels={},
        buffers=(), effects=(), sinks={}, final=cut.final)
    return RecoveryImage(commit_id=fact["commit_id"], cut=cut,
                         contributions=(contribution,), confirmed_sinks={},
                         source_vector=tuple(cursors))

def translate_native_checkpoint(binding: HistoricalBinding, *, store, bounds) -> RecoveryImage:
    """Return the in-memory recovery image for a listed native v1/v2 checkpoint.

    Only the listed native format is translated; the original identity and
    effect/sink references are preserved and history is never overwritten. Unknown
    formats, an absent committed checkpoint, or unsealed/unavailable buffers are
    rejected. The old scalar source position is never guessed into a multi-source
    vector (the translated image keeps exactly the manifest's source cursors).
    """
    if not isinstance(binding, HistoricalBinding):
        raise _err("INVALID_CONTRACT", "translate_native_checkpoint requires a HistoricalBinding")
    if binding.schema_version != SEALED_PLAN_FACTS_SCHEMA:
        raise _err("INCOMPATIBLE_HISTORY",
                   "no listed native checkpoint adapter for schema: " + binding.schema_version)
    if binding.restore_image is None:
        raise _err("INCOMPATIBLE_HISTORY",
                   "action has no journal-proven committed checkpoint; cannot recover from files alone")
    image = binding.restore_image
    if not isinstance(image, RecoveryImage):
        raise _err("INVALID_CONTRACT", "historical restore image is not a RecoveryImage")
    for contribution in image.contributions:
        for ref in contribution.buffers:
            if not store.inspect(ref):
                raise _err("INCOMPATIBLE_HISTORY", "checkpoint buffer is not sealed/durable")
        for ref in contribution.operator_states.values():
            if not store.inspect(ref):
                raise _err("INCOMPATIBLE_HISTORY", "checkpoint operator state is not sealed/durable")
    if len(image.source_vector) != len({c.split_id for c in image.source_vector}):
        raise _err("INVALID_CONTRACT", "recovery source vector has duplicate splits")
    return image

def validate_resume_compatibility(binding: HistoricalBinding, *, current_runtime: str | None = None,
                                  store, bounds=None, retained=0) -> CapabilityReport:
    """Check original code/source/state/sink/cursor/recovery guarantees item by item.

    Returns a CapabilityReport listing concrete incompatibility reasons. Missing
    original code or an unfinished ``attempt_only`` run never fabricates a new
    graph; the report is unsupported and the original reference is preserved.
    ``bounds`` is the caller's original read window; ``retained`` charges live
    objects outside this binding. Both plan reads share that window while the
    binding, decoded plan, raw frame and projection remain resident. This
    read-only compatibility report does not authorize source leasing.
    """
    if not isinstance(binding, HistoricalBinding):
        raise _err("INVALID_CONTRACT", "validate_resume_compatibility requires a HistoricalBinding")
    # current_runtime is retained for callers of the old API; provenance is not admission.
    reasons = []
    recovery = "attempt_only"
    domains = []
    profiles = []
    from demiflow.execution.seal.sealed_plans import sealed_read_bounds
    from dataclasses import replace
    from demiflow.execution.contracts.control_memory import owned_control_memory
    from demiflow.execution.contracts.record_codec import admit_workspace
    read_bounds = sealed_read_bounds() if bounds is None else bounds
    def held(*values):
        size = owned_control_memory((binding, values), maximum=read_bounds.max_resident_bytes, unique=True)
        admit_workspace(size, read_bounds, retained=retained)
        return retained + size
    if not binding.compatible:
        reasons.append(binding.reason or "historical binding is marked incompatible")
        return CapabilityReport(supported=False, reasons=tuple(reasons), recovery="attempt_only",
                                required_domains=(), required_profiles=())
    if binding.schema_version not in (SEALED_PLAN_FACTS_SCHEMA, DATAFLOW_SEALED_SCHEMA, TRAINING_SEAL_SCHEMA):
        reasons.append("unsupported historical schema: " + binding.schema_version)
    # Original code must still be available; never substitute current code.
    try:
        code_ok = store.inspect(binding.original_code_pin_ref)
    except DataflowError as exc:
        code_ok = False
        reasons.append("original code pin unreadable: " + exc.code)
    if not code_ok:
        reasons.append("original code pin is missing or cannot be verified as a content-addressed "
                       "program; cannot resume without the executed program")
    # Read the original plan to recover its declared recovery guarantee and domains.
    plan = None
    try:
        plan = _store_read_json(store, binding.original_plan_ref, max_bytes=read_bounds.max_control_bytes,
                               bounds=read_bounds, retained=held(reasons, domains, profiles))
    except DataflowError as exc:
        reasons.append("original sealed plan unreadable: " + exc.code)
    if plan is not None:
        if binding.schema_version in {DATAFLOW_SEALED_SCHEMA, TRAINING_SEAL_SCHEMA}:
            from demiflow.execution.contracts.dataflow_codec import (
                decode_wire, compute_physical_digest, decode_physical_history_projection)
            raw, physical, projection = None, None, None
            try:
                # Account for both the JSON text and UTF-8 copy before creating
                # either; the original document bound is independent of heap.
                from demiflow.execution.contracts.control_memory import json_memory
                admit_workspace(2 * json_memory(plan, maximum=read_bounds.max_resident_bytes),
                                read_bounds, retained=held(plan, reasons, domains, profiles))
                raw = json.dumps(plan, separators=(',', ':')).encode()
                if plan.get('schema') in ('demiflow.runtime_wire.v3', 'demiflow.runtime_wire.v4'):
                    remaining = read_bounds.max_resident_bytes - held(plan, raw, reasons, domains, profiles)
                    if remaining < 1:
                        raise DataflowError('BUDGET_EXCEEDED', 'Historical plan has no projection workspace')
                    projection = decode_physical_history_projection(raw,
                        bounds=replace(read_bounds, max_resident_bytes=remaining))
                    # The decoder authenticates the original closed payload.
                    # Metadata projection never constructs an executable plan.
                    from demiflow.resources.contracts import ResourceProfile
                    payload = plan['payload']
                    recovery = payload['recovery']
                    domains = sorted({s['required_domain'] for s in payload['splits']})
                    profiles = [ResourceProfile(**stage['profile']) for stage in payload['stages']]
                    reasons.append('historical physical wire has no verified current-runtime adapter; '
                                   'confirmed results remain readable, but computation requires a new run')
                else:
                    physical = decode_wire(raw, type_name='PhysicalDataflow', bounds=read_bounds,
                                          retained=held(plan, raw, reasons, domains, profiles))
                    if physical.plan_id != compute_physical_digest(physical):
                        reasons.append('original sealed plan identity differs from history binding')
                    recovery = physical.recovery
                    domains = sorted({s.required_domain for s in physical.splits})
                    profiles = list(stage.profile for stage in physical.stages)
            except DataflowError as exc:
                reasons.append("original physical plan invalid: " + exc.code)
            try:
                _store_read_json(store, binding.original_code_pin_ref,
                    max_bytes=read_bounds.max_control_bytes, bounds=read_bounds,
                    retained=held(plan, raw, physical, projection, reasons, domains, profiles))
            except DataflowError as exc:
                reasons.append("original platform code pin unreadable: " + exc.code)
        else:
            recovery = _v1_recovery(plan)
            domain = plan.get("read_domain")
            if type(domain) is str:
                domains = [domain]
            # F1's definition_ref is a semantic business-code identity paired
            # with an archived source location, not a v3 platform/code pin.
            # Reading that archive (or translating a K6 description) does not
            # prove that this runtime can execute the original native plan.
            # Preserve the original references and require the original engine
            # until a listed runtime adapter supplies that evidence.
            reasons.append("native sealed-plan history has no verified current-runtime adapter; "
                           "resume requires the original engine environment")
        if recovery not in ("checkpoint", "final_commit", "delivery_only", "attempt_only"):
            reasons.append("unknown historical recovery guarantee: " + repr(recovery))
            recovery = "attempt_only"
    if binding.restore_image is None:
        reasons.append("historical binding has no journal-proven recovery image")
    elif (binding.schema_version in {DATAFLOW_SEALED_SCHEMA, TRAINING_SEAL_SCHEMA}
            and binding.restore_image.cut.work_specs is None):
        reasons.append('historical recovery image has no authenticated logical-work membership; '
                       'confirmed results remain readable, but computation requires a new run')
    elif binding.restore_image.cut.work_specs is not None:
        from demiflow.execution.contracts.dataflow_codec import recovery_image_roots
        try:
            material, _ = recovery_image_roots(binding.restore_image, bounds=read_bounds)
            for ref in material:
                if not store.inspect(ref):
                    reasons.append('necessary recovery material is missing: ' + ref.digest)
                    break
        except DataflowError as exc:
            reasons.append('necessary recovery material is unreadable: ' + exc.code)
    if recovery == "attempt_only":
        reasons.append("attempt_only recovery has no resumable guarantee; unfinished work cannot continue")
    if recovery == "delivery_only":
        reasons.append("delivery_only recovery cannot resume computation; only delivery is guaranteed")
    supported = not reasons
    return CapabilityReport(supported=supported, reasons=tuple(reasons),
                            recovery=recovery if recovery in ("checkpoint", "final_commit", "delivery_only", "attempt_only") else "attempt_only",
                            required_domains=tuple(domains), required_profiles=tuple(profiles))

def _v1_recovery(plan):
    recovery = plan.get("recovery")
    if type(recovery) is not dict:
        return "attempt_only"
    terminals = recovery.get("terminals")
    if type(terminals) is list and terminals:
        return "final_commit"
    if recovery.get("checkpoint_interval_ms"):
        return "checkpoint"
    return "delivery_only"
