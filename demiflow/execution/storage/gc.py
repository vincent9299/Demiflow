"""Published-object reclamation, decided by the original RunJournal.

This never retires a historical cut. Unknown carriers, live physical leases or
an incomplete bounded trace leave both bytes and quota alone. It is deliberately
not an unrestricted collector for active actions. A generation-bound pause can
reclaim only retired checkpoint allocations under the same physical protocol.
"""
from contextlib import contextmanager, closing, ExitStack
import errno
import hashlib
import json
import os
import stat
from sys import getsizeof
import time

from ..contracts.dataflow import ArtifactRef, WORK_COMPLETION_MEDIA, WORK_CHUNK_MEDIA
from ..contracts.dataflow_errors import DataflowError
from ..contracts.record_codec import STATE_MEDIA_TYPE
from demiflow.execution.contracts.errors import UnprovenGC
from .lease import exclusive_access, exclusive_here, journal_identity
from .objects import RunArtifactStore, readonly_run_store, _no_symlink, _sync_directory
from .segments import MATERIAL_RECORDS_MEDIA, RECORDS_MEDIA, FINITE_RECORDS_MEDIA, SEGMENTS_MEDIA





def _fault(point):
    """Narrow test seam; no fault is enabled by business/environment input."""


def gc_paths(journal, item):
    from demiflow.execution.contracts.recovery_contract import identifier
    for name in ('store_id', 'digest', 'gc_id'):
        identifier(item[name])
    root = journal.directory / '.dataflow-store' / item['store_id']
    target = root / 'objects' / item['digest']
    quarantine = root / 'gc' / item['gc_id']
    _no_symlink(target)
    _no_symlink(quarantine)
    return target, quarantine


def gc_sibling(target, gc_id):
    """The quarantine beside the object, used where the move into gc/ is refused (Landlock before ABI 2)."""
    sibling = target.with_name('.gc-' + gc_id)
    _no_symlink(sibling)
    return sibling


def _quarantined(quarantine, sibling):
    if quarantine.exists() and sibling.exists():
        raise UnprovenGC('GC object has two quarantine paths')
    return quarantine if quarantine.exists() else sibling if sibling.exists() else None


def _check_time(deadline):
    if deadline is not None and time.monotonic() >= deadline:
        raise UnprovenGC('Optional collection time budget exhausted')


def _verify_file(path, item, *, deadline=None, object_lease=None):
    """Verify bytes using the same actual descriptor an online collector owns."""
    _check_time(deadline)
    own = object_lease is None
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC) if own else object_lease.fd
    try:
        if object_lease is not None:
            from .lease import ObjectFileLease
            if (type(object_lease) is not ObjectFileLease or not object_lease.exclusive
                    or object_lease.content_digest != item['digest']
                    or object_lease.object_version is None
                    or item.get('physical_proof', {}).get('object_version') != object_lease.object_version):
                raise UnprovenGC('GC object physical version changed')
            object_lease.check(path=path)
        held, visible = os.fstat(fd), path.lstat()
        expected = (item['device'], item['inode'])
        if (not stat.S_ISREG(held.st_mode) or held.st_nlink != 1
                or (own and (held.st_dev, held.st_ino) != expected)
                or (visible.st_dev, visible.st_ino) != (held.st_dev, held.st_ino)
                or held.st_size != item['bytes']):
            raise UnprovenGC('GC candidate physical identity changed')
        digest = hashlib.sha256()
        os.lseek(fd, 0, os.SEEK_SET)
        consumed = 0
        while True:
            _check_time(deadline)
            chunk = os.read(fd, min(65536, item['bytes'] - consumed + 1))
            _check_time(deadline)
            if not chunk:
                break
            consumed += len(chunk)
            if consumed > item['bytes']:
                raise UnprovenGC('GC candidate size changed during verification')
            digest.update(chunk)
            del chunk
        if consumed != item['bytes'] or digest.hexdigest() != item['digest']:
            raise UnprovenGC('GC candidate content changed')
        from .artifact_proof import ArtifactProofs
        version = ArtifactProofs.signature
        if version(os.fstat(fd)) != version(held) or version(path.lstat()) != version(held):
            raise UnprovenGC('GC candidate physical identity changed during verification')
        if object_lease is not None:
            object_lease.check(path=path)
    finally:
        if own:
            os.close(fd)


def _reclamation_proof(binding, item):
    """Authenticate the original durable witness without inventing a lease."""
    from ..contracts.recovery_contract import identity
    proof = item.get('physical_proof')
    if (type(proof) is not dict or set(proof) != {
            'schema', 'capability_digest', 'lock_domain', 'object_version', 'creator_host'}
            or proof['schema'] != 'demiflow.object_lease_proof.v1'
            or proof['capability_digest'] != binding['capability_digest']
            or proof['lock_domain'] != identity(['artifact-lock-domain-v1',
                binding['reclamation_protocol'], binding['root_identity']['root_v2']])
            or proof['creator_host'] not in binding['root_identity']['host_ids']
            or type(proof['object_version']) is not str or len(proof['object_version']) != 64
            or any(c not in '0123456789abcdef' for c in proof['object_version'])):
        raise UnprovenGC('GC intent lacks its original provider object witness')
    return proof


@contextmanager
def _chunk_object(journal, item, *, path, binding, expected_version=None):
    """Keep root SH through refund and object EX until physical removal."""
    from .lease import shared_access, ObjectFileLease, held_object_exclusive
    root = journal.directory / '.dataflow-store'
    with shared_access(root, binding['root_identity']['root_v2'], require_protocol=True) as root_lease:
        with closing(ObjectFileLease(path=path, expected_size=item['bytes'], exclusive=True,
                content_digest=item['digest'], expected_object_version=expected_version,
                root_lease=root_lease)) as lease:
            with held_object_exclusive(lease):
                yield lease


def _scope_recovery_bounds(journal, item, *, deadline):
    """Read the original scope's authenticated sealed limits, never a policy."""
    from ..contracts.dataflow import Bounds
    from ..seal.sealed_plans import load_sealed_plan, sealed_read_bounds
    _check_time(deadline)
    action_id = (journal.operator_gc_action(item['charge_id']) if item.get('mode') == 'operator_object'
                 else journal.artifact_scope_action(item['allocation_scope_id']))
    bootstrap = sealed_read_bounds()
    original = load_sealed_plan(journal.directory, action_id,
        _max_carrier_bytes=bootstrap.max_control_bytes, _deadline=deadline)
    _check_time(deadline)
    if (original.get('version') not in ('v3', 'v4')
            or original['sealed'].physical_ref.store_id != item['store_id']
            or type(original['physical'].get('bounds')) is not Bounds):
        raise UnprovenGC('Online GC scope lacks original sealed storage bounds')
    return original['physical']['bounds']


def _reconcile(journal, fence, item, *, deadline=None, object_lease=None, bounds=None):
    _check_time(deadline)
    mode = item.get('mode', 'run_exclusive')
    if mode in ('chunk_object', 'operator_object'):
        from .lease import collector_domain
        if deadline is None:
            raise UnprovenGC('Online GC recovery requires its original maintenance deadline')
        if bounds is None:
            bounds = _scope_recovery_bounds(journal, item, deadline=deadline)
        purpose = (dict(action_id=journal.operator_gc_action(item['charge_id'])) if mode == 'operator_object'
                   else dict(allocation_scope_id=item['allocation_scope_id']))
        with collector_domain(journal, store_id=item['store_id'], bounds=bounds,
                deadline=deadline, **purpose) as (view, binding, host):
            with view.file_slots(3):
                return _reconcile_chunk(journal, fence, item, binding=binding, collector_host=host,
                                        deadline=deadline, object_lease=object_lease)
    if mode != 'run_exclusive' or object_lease is not None:
        raise UnprovenGC('Unknown physical GC protocol')
    if not exclusive_here(journal.directory / '.dataflow-store'):
        raise UnprovenGC('GC requires its original exclusive physical inode')
    if item['status'] == 'done':
        return 0
    return _reconcile_physical(journal, fence, item, deadline=deadline)


def _reconcile_chunk(journal, fence, item, *, binding, collector_host, deadline, object_lease=None,
                     settle_removed=None):
    """Resume with this actual collector's fact under its held original root."""
    from .lease import collector_fact_here
    collector_fact_here(journal.directory / '.dataflow-store',
                        store_id=item['store_id'], host_id=collector_host)
    proof = dict(_reclamation_proof(binding, item), creator_host=collector_host)
    item = dict(item, physical_proof=proof)
    target, quarantine = gc_paths(journal, item)
    if item['status'] == 'done':
        return 0
    if item['status'] not in ('prepared', 'quarantined'):
        raise UnprovenGC('Unknown original GC intent state')
    if object_lease is not None:
        from .lease import exclusive_object_here
        path = target if target.exists() else quarantine
        if not exclusive_object_here(journal.directory / '.dataflow-store', item['store_id'],
                item['digest'], proof['object_version'], path=path):
            raise UnprovenGC('GC has no original held object EX')
        return _reconcile_physical(journal, fence, item, deadline=deadline,
                                   object_lease=object_lease, physical_proof=proof,
                                   settle_removed=settle_removed)
    if not target.exists() and not quarantine.exists():
        if item['status'] != 'quarantined':
            raise UnprovenGC('Prepared GC object is missing without physical proof')
        # The durable quarantine fact and tombstone are checked again by
        # 15 in its original publication transaction. Absence creates no
        # fabricated content descriptor or caller-selected byte refund.
        from .lease import shared_access
        with shared_access(journal.directory / '.dataflow-store',
                binding['root_identity']['root_v2'], require_protocol=True):
            _check_time(deadline)
            return journal.finish_dataflow_gc(fence, item['gc_id'], physical_proof=proof)
    path = target if target.exists() else quarantine
    with _chunk_object(journal, item, path=path, binding=binding,
                       expected_version=proof['object_version']) as lease:
        return _reconcile_physical(journal, fence, item, deadline=deadline,
                                   object_lease=lease, physical_proof=proof,
                                   settle_removed=settle_removed)


def _reconcile_physical(journal, fence, item, *, deadline, object_lease=None, physical_proof=None,
                        settle_removed=None):
    """Lock the same object through unlink, then close it before settlement."""
    options = {} if physical_proof is None else {'physical_proof': physical_proof}
    if item['status'] == 'prepared':
        _quarantine_physical(journal, item, deadline=deadline, object_lease=object_lease)
        journal.confirm_dataflow_gc_quarantine(fence, item['gc_id'], **options)
        _fault('after_quarantine')
    return _remove_quarantined(journal, fence, item, deadline=deadline,
        object_lease=object_lease, physical_proof=physical_proof, settle_removed=settle_removed)


def _verify_physical(journal, path, item, *, deadline, object_lease):
    _check_time(deadline)
    if object_lease is None and not exclusive_here(journal.directory / '.dataflow-store'):
        raise UnprovenGC('GC lost its original exclusive physical inode')
    _verify_file(path, item, deadline=deadline, object_lease=object_lease)


def _quarantine_physical(journal, item, *, deadline, object_lease):
    """Move only an already prepared object, retaining its original EX."""
    target, quarantine = gc_paths(journal, item)
    sibling = gc_sibling(target, item['gc_id'])
    if target.exists():
        if quarantine.exists() or sibling.exists():
            raise UnprovenGC('GC target and quarantine both exist')
        _verify_physical(journal, target, item, deadline=deadline, object_lease=object_lease)
        quarantine.parent.mkdir(exist_ok=True)
        _no_symlink(quarantine.parent)
        try:
            os.rename(target, quarantine)
        except OSError as error:
            if error.errno != errno.EXDEV:
                raise
            # The move into gc/ is refused here. The same inode moves within objects/ instead,
            # so the physical proof below is unchanged.
            os.rename(target, sibling)
        else:
            _sync_directory(quarantine.parent)
        _sync_directory(target.parent)
        _fault('after_rename')
    held = _quarantined(quarantine, sibling)
    if held is None:
        # No verified quarantine fact: absence alone grants no refund.
        raise UnprovenGC('Prepared GC object is missing without physical proof')
    _verify_physical(journal, held, item, deadline=deadline, object_lease=object_lease)


def _remove_quarantined(journal, fence, item, *, deadline, object_lease, physical_proof,
                        settle_removed):
    """Unlink only after durable quarantine; close the actual FD before refund."""
    target, quarantine = gc_paths(journal, item)
    options = {} if physical_proof is None else {'physical_proof': physical_proof}
    if target.exists():
        raise UnprovenGC('Quarantined GC object was republished')
    held = _quarantined(quarantine, gc_sibling(target, item['gc_id']))
    if held is not None:
        _verify_physical(journal, held, item, deadline=deadline, object_lease=object_lease)
        held.unlink()
        _sync_directory(held.parent)
    if object_lease is not None:
        # An unlinked open FD still retains storage (and some shared filesystems
        # retain a physical link until close). End that actual lifetime before
        # refund, using the already durable quarantine fact and held root SH.
        # Verification above still requires the original unique inode/link.
        object_lease.close()
    # After a crash in unlink->finish, the original *verified quarantine* fact,
    # its unique owned path and this exclusive original inode prove removal.
    # This is not an arbitrary missing file being treated as free space.
    _fault('after_unlink')
    _check_time(deadline)
    if settle_removed is not None:
        # The durable quarantine and actual closed FD already exist. A
        # collector may now settle its bounded page while retaining root SH.
        # The callback emits after_refund only after its real SQL commit.
        return settle_removed(item['gc_id'], physical_proof)
    released = journal.finish_dataflow_gc(fence, item['gc_id'], **options)
    _fault('after_refund')
    return released


@contextmanager
def _exclusive(journal, fence, *, checkpoint=None, reader_deadline=None):
    protocol = journal.dataflow_gc_protocol()
    if protocol is None or not protocol[2]:
        raise UnprovenGC('Store predates physical object lease protocol')
    while True:
        _check_time(reader_deadline)
        # Preserve publication -> root ordering. During final collection only,
        # a bounded reader may finish before this original deadline. Release
        # both attempted leases before waiting; never retry an entered GC body.
        with ExitStack() as ownership:
            ownership.enter_context(journal._publication_lease(0))
            try:
                ownership.enter_context(exclusive_access(
                    journal.directory / '.dataflow-store', journal_identity(protocol)))
            except BlockingIOError:
                if reader_deadline is None:
                    raise
            else:
                _check_time(reader_deadline)
                journal.check_execution_owner(fence)
                if checkpoint is None:
                    from demiflow.execution.journal.run_reader import require_gc_resource_cleanup
                    require_gc_resource_cleanup(journal)
                else:
                    action_id, pause_id, bounds = checkpoint
                    journal.require_checkpoint_gc_ready(fence, action_id=action_id,
                        pause_id=pause_id, bounds=bounds, staging=False)
                yield
                return
        _check_time(reader_deadline)
        time.sleep(min(.01, max(0, reader_deadline - time.monotonic())))


def recover_published_gc(journal, fence, *, deadline=None, bounds=None):
    result = {'removed': 0, 'bytes': 0, 'blocked': None}
    try:
        _check_time(deadline)
        for item in journal.dataflow_gc_intents():
            _check_time(deadline)
            mode = item.get('mode', 'run_exclusive')
            if mode in ('chunk_object', 'operator_object'):
                # The persisted original intent retains its own object EX
                # protocol; another live writer does not justify run-wide EX.
                result['bytes'] += _reconcile(journal, fence, item, deadline=deadline, bounds=bounds)
            elif mode == 'run_exclusive':
                with _exclusive(journal, fence):
                    result['bytes'] += _reconcile(journal, fence, item, deadline=deadline)
            else:
                raise UnprovenGC('Unknown persisted artifact reclamation mode')
            result['removed'] += 1
        if journal.pending_dataflow_gc():
            raise UnprovenGC('GC recovery page exhausted')
        _check_time(deadline)
    except Exception as exc:
        result['blocked'] = str(exc)
    return result


_REF_FIELDS = {'digest', 'size_bytes', 'store_id', 'key', 'media_type'}
_SINGLE_RECORD_MEDIA = {'application/x-demiflow-record-v1', 'application/x-demiflow-record-v3'}
_LEAVES = {'application/octet-stream', 'application/vnd.demiflow.arrow-schema.v1',
    'application/vnd.demiflow.record-selection-bits.v1',
    'application/vnd.demiflow.arrow-batch.v1',
    'application/vnd.demiflow.mapped-arrow-batch.v1', 'application/vnd.demiflow.record.v3',
    'application/x-demiflow-program-payload-v3', 'text/x-python', 'text/plain'}
_STRUCTURED = {'application/json',
    'application/vnd.demiflow.write-selection-state.v1',
    'application/x-demiflow-worker-assignment-v3', 'application/x-demiflow-recovery-image-v3',
    'application/x-demiflow-graph-v3', 'application/x-demiflow-physical-v3',
    'application/x-demiflow-program-v3', 'application/x-demiflow-program-v4',
    'application/x-demiflow-code-pin-v3',
    'application/x-demiflow-bridge-v3', 'application/x-demiflow-constants-v3',
    'application/vnd.demiflow.source-manifest.v3',
    'application/x-demiflow-record-v3', 'application/x-demiflow-record-v1',
    'application/x-demiflow-kernel-image-v3', 'application/x-demiflow-aggregate-state-v3',
    'application/x-demiflow-aggregate-result-v3', 'application/x-demiflow-sink-manifest-v3',
    'application/x-demiflow-sink-publication-v3', 'application/x-demiflow-terminal-segments.v1',
    'application/vnd.demiflow.segment.v3', 'application/vnd.demiflow.seal.v3'}
# Media registration belongs to storage; closed fields and root semantics stay
# with16. Keep explicit historical pairs even when16's current constants move.
_RESTORE_INDEX_SCHEMAS = {
    f'application/x-demiflow-participant-restore-index-v{version}':
    f'demiflow.participant_restore_index.v{version}' for version in (1, 2, 3)
}
_MEMBER_ORIGIN_MEDIA = 'application/x-demiflow-recovery-member-origin-v1'
_RESTORE_ROOT_MEDIA = frozenset(_RESTORE_INDEX_SCHEMAS) | {
    _MEMBER_ORIGIN_MEDIA, 'application/x-demiflow-cut-contribution-v4',
    'application/x-demiflow-cut-contribution-v6',
}
_TUPLE_HEADER = getsizeof(())
_REFERENCE_SLOT_BYTES = getsizeof((None,)) - _TUPLE_HEADER


class _TraceBudget(UnprovenGC):
    def __init__(self, message, *, code='BUDGET_EXCEEDED'):
        super().__init__(message)
        self.code = code


def artifact_object_version(journal, bounds, ref):
    """Observe the original immutable physical version, never infer retention."""
    from .lease import shared_access
    with closing(readonly_run_store(journal.directory, store_id=ref.store_id, bounds=bounds,
                                   journal=journal)) as store:
        with store.file_slots(store.READ_FILES), shared_access(
                store.root, store._lease_identity, require_protocol=store._protocol_required) as root:
            with store._object_access(ref, root_lease=root) as lease:
                if lease is None or lease.object_version is None:
                    raise UnprovenGC('Closure reuse requires a stable original object version')
                lease.check()
                return lease.object_version


@contextmanager
def hold_artifact_versions(journal, bounds, expected, *, deadline):
    """Hold original object SH through the caller's final journal transaction.

    Expected versions must come from this trace's completed byte reads or an
    original complete closure proof. This context supplies no owner permission.
    """
    from contextlib import ExitStack
    from .lease import shared_access
    seen = {}
    with ExitStack() as held:
        store = None
        for ref, version in expected:
            if time.monotonic() >= deadline:
                raise _TraceBudget('Closure version recheck exceeded its original deadline', code='DEADLINE_EXCEEDED')
            key = (ref.store_id, ref.key)
            if key in seen:
                if seen[key] != (ref.size_bytes, version):
                    raise UnprovenGC('Closure physical version proofs disagree')
                continue
            if len(seen) >= journal.recovery_identity()['limits']['max_artifacts']:
                raise _TraceBudget('Closure version proofs exceed original artifact bound')
            # This operation already owns the same bounded read view. Each
            # object still acquires its actual root/object locks and FD slots;
            # reusing the view does not reuse a physical version observation.
            if store is None or store.store_id != ref.store_id:
                store = held.enter_context(closing(readonly_run_store(
                    journal.directory, store_id=ref.store_id, bounds=bounds, journal=journal)))
            held.enter_context(store.file_slots(store.READ_FILES))
            root = held.enter_context(shared_access(store.root, store._lease_identity,
                                                    require_protocol=store._protocol_required))
            lease = held.enter_context(store._object_access(ref, root_lease=root))
            if lease is None or lease.object_version != version or version is None:
                raise UnprovenGC('Closure physical version changed before registration')
            seen[key] = (ref.size_bytes, version)
        yield


class _Trace:
    def __init__(self, journal, bounds, *, deadline=None, typed_roots=False, workspace_bytes=None):
        self.journal, self.bounds = journal, bounds
        self._typed_roots = typed_roots
        # A caller may borrow a smaller original operation window. Keep all
        # original format/source/row bounds while sizing this trace's own
        # buffers and metadata from that actual admitted workspace.
        from ..contracts.record_codec import codec_workspace_limit
        maximum = bounds.max_resident_bytes if workspace_bytes is None else workspace_bytes
        if type(maximum) is not int or not 0 < maximum <= bounds.max_resident_bytes:
            raise _TraceBudget('Material trace requires its original finite workspace')
        self.workspace_bytes = codec_workspace_limit(maximum)
        if not self.workspace_bytes:
            raise _TraceBudget('Material trace has no remaining original workspace')
        self.maximum = journal.recovery_identity()['limits']['max_artifacts']
        self._metadata_limit = min(bounds.max_state_bytes, self.workspace_bytes // 16)
        if not typed_roots:
            self.maximum = min(self.maximum, max(1, self._metadata_limit // 2048))
        self.refs, self.pending = {}, []
        self._native_state_roles = {}
        self._external_contents = {}
        self.ref_roles = {}
        self.reused_closures = ()
        self._reused_members = 0
        self._proof_bytes = 0
        self._processed_roles = {}
        self.object_versions = {}
        self._edges, self._reuse_depth = {}, {}
        self._active_key = None
        self.max_depth = 0
        self.sizes = {}
        self.recovery_evidence = []
        self._strings = {}
        self._entry_bytes = 0
        self.steps, self.bytes = 0, 0
        self.deadline = deadline if deadline is not None else time.monotonic() + min(5, bounds.timeout_ms / 1000)

    def check(self, size=0):
        self.steps += 1
        self.bytes += size
        if time.monotonic() > self.deadline:
            raise _TraceBudget('Complete root trace exceeded its original deadline', code='DEADLINE_EXCEEDED')
        if self.steps > self.maximum * 256 or self.bytes > self.bounds.max_spill_bytes:
            raise _TraceBudget('Complete root trace exceeds scan budget')

    def _read(self, store, ref, *, max_bytes, chunk_bytes=None):
        from .lease import shared_access
        with store._io_gate.operation(), store.file_slots(store.READ_FILES), shared_access(
                store.root, store._lease_identity, require_protocol=store._protocol_required) as root:
            with store._object_access(ref, root_lease=root) as lease:
                chunks = store._read(ref, max_bytes=max_bytes, chunk_bytes=chunk_bytes,
                                     object_lease=lease, root_lease=root)
                try:
                    yield from chunks
                finally:
                    chunks.close()
                # Only EOF plus the original checksum establishes this fact.
                key = (ref.store_id, ref.key, ref.media_type)
                if self._typed_roots and key not in self.object_versions:
                    self._reserve_metadata(self.object_versions, 256)
                    self._entry_bytes += 256
                self.object_versions[key] = None if lease is None else lease.object_version

    def decode(self, raw, *, retained=0):
        self._admit_decode(raw, retained=retained)
        return json.loads(raw)

    def decode_kernel_image(self, raw):
        """Admit the original typed-state tree before traversing its references.

        Use 16's existing raw JSON shape proof: punctuation is not a separate
        256-byte object. Half the same trace workspace holds this tree and raw
        input; its per-leaf readers retain their original quarter-window and
        closure metadata its original sixteenth. No decoded business value or
        new reader/collector is created here.
        """
        from ..contracts.dataflow_codec import _scan_depth
        from ..contracts.state_codec import image_decode_workspace
        self.check()
        try:
            _scan_depth(raw, min(64, self.bounds.max_depth))
            peak = image_decode_workspace(raw, unpack=False)
        except DataflowError as error:
            raise _TraceBudget('Kernel image exceeds original decode depth/workspace') from error
        if peak > self.workspace_bytes // 2:
            raise _TraceBudget('Kernel image exceeds collector decode workspace')
        self.check()
        return json.loads(raw)

    def _admit_decode(self, raw, *, retained=0):
        # Bound Python container/string amplification *before* json.loads.
        # This is collector metadata, not the business row/batch admission.
        maximum = self.workspace_bytes // 4
        estimate = retained + 8 * len(raw)
        if estimate > maximum:
            raise _TraceBudget('JSON carrier exceeds collector decode workspace')
        depth_limit = min(64, self.bounds.max_depth)
        if type(raw) is bytes and len(raw) <= 65536:
            # Counting punctuation inside strings only overestimates the old
            # workspace/depth bounds. When that conservative bound fits, C
            # byte counts prove admission before the same json.loads call.
            # Ambiguous/large carriers retain the original streaming scan.
            openings = raw.count(b'[') + raw.count(b'{')
            punctuation = openings + raw.count(b',') + raw.count(b':')
            if openings <= depth_limit and estimate + 256 * punctuation <= maximum:
                if raw:
                    self.check()  # Same scan step/deadline as a short carrier.
                return
        quoted = escaped = False
        depth = 0
        for index, byte in enumerate(raw):
            if quoted:
                if escaped:
                    escaped = False
                elif byte == 92:
                    escaped = True
                elif byte == 34:
                    quoted = False
            elif byte == 34:
                quoted = True
            elif byte in (91,123,44,58):
                estimate += 256
                if byte in (91,123):
                    depth += 1
            elif byte in (93,125):
                depth -= 1
            if estimate > maximum or depth > depth_limit:
                raise _TraceBudget('JSON structure exceeds collector decode workspace')
            if index % 65536 == 0:
                self.check()

    def add(self, value, *, role='material'):
        if role not in ('material', 'evidence'):
            raise UnprovenGC('Unknown artifact dependency role')
        if type(value) is ArtifactRef:
            ref = value
        else:
            from collections.abc import Mapping
            if not isinstance(value, Mapping) or set(value) != _REF_FIELDS:
                raise UnprovenGC('Artifact dependency requires its original closed reference')
            ref = ArtifactRef(**value)
        key = (ref.store_id, ref.key, ref.media_type)
        if ref.key != ref.digest:
            raise UnprovenGC('Unrecognized artifact key domain')
        if self._active_key is not None:
            edges = self._edges.get(self._active_key)
            if edges is None or key not in edges:
                self._reserve_metadata(self._edges, 512)
                self._edges.setdefault(self._active_key, set()).add(key)
                self._entry_bytes += 512
        old_role = self.ref_roles.get(key)
        if old_role is None:
            if self._typed_roots:
                self._reserve_metadata(self.ref_roles, getsizeof(key))
            self.ref_roles[key] = role
        elif old_role == 'evidence' and role == 'material':
            self.ref_roles[key] = 'material'
            self.pending.append(ref)
        if self._typed_roots:
            self._add_typed_member(ref, key)
            return
        if self.sizes.setdefault((ref.store_id, ref.digest), ref.size_bytes) != ref.size_bytes:
            raise UnprovenGC('Artifact references disagree on content size')
        if key not in self.refs:
            if len(self.refs) + len(self._external_contents) >= self.maximum:
                raise UnprovenGC('Complete root trace exceeds reference budget')
            self.refs[key] = ref
            self.pending.append(ref)

    def _container_bytes(self):
        return tuple(map(getsizeof, (self.refs, self.sizes, self.pending, self._strings,
                                     self.ref_roles, self._processed_roles, self.object_versions,
                                     self._edges, self._reuse_depth, self._native_state_roles,
                                     self._external_contents)))

    def _metadata_bytes(self, containers, overhead, *, new_entries=0):
        output = _TUPLE_HEADER + (len(self.refs) + len(self._external_contents) + new_entries) * _REFERENCE_SLOT_BYTES
        return self._entry_bytes + self._proof_bytes + sum(containers) + max(overhead, output)

    def _reserve_metadata(self, container, entry_bytes=0, *, new_entries=0):
        """Admit the next retained object and both tables during a possible resize."""
        size = getsizeof(container)
        if type(container) is list:
            used = getsizeof([]) + len(container) * _REFERENCE_SLOT_BYTES
            resize = 2 * size + 128 if size == used else 0
        else:
            # Dict growth rounds the new table to a power of two. Sets can
            # grow fourfold; the fixed slack also covers the first allocation.
            resize = (4 if type(container) is set else 3) * size + 256
        if self._metadata_bytes(self._container_bytes(), resize, new_entries=new_entries) + entry_bytes > self._metadata_limit:
            raise _TraceBudget('Typed closure exceeds its retained metadata workspace')

    def _check_metadata(self, previous):
        current = self._container_bytes()
        # Insertion can allocate the new table before discarding the old one.
        resize_peak = max((old for old, new in zip(previous, current) if new > old), default=0)
        if self._metadata_bytes(current, resize_peak) > self._metadata_limit:
            raise _TraceBudget('Typed closure exceeds its retained metadata workspace')

    def _canonical_string(self, value):
        previous = self._strings.get(value)
        if previous is not None:
            return previous
        self._reserve_metadata(self._strings, getsizeof(value))
        self._strings[value] = value
        self._entry_bytes += getsizeof(value)
        return value

    def _add_typed_member(self, ref, key):
        content = (ref.store_id, ref.digest)
        known = self.sizes.get(content)
        if known is not None and known != ref.size_bytes:
            raise UnprovenGC('Artifact references disagree on content size')
        if key in self.refs:
            return
        if len(self.refs) + len(self._external_contents) + self._reused_members >= self.maximum:
            raise _TraceBudget('Typed closure exceeds the original artifact limit')
        previous = self._container_bytes()
        store = self._canonical_string(ref.store_id)
        digest = self._canonical_string(ref.digest)
        media = self._canonical_string(ref.media_type)
        ref_bytes = getsizeof(ref) + getsizeof(ref.__dict__) + getsizeof(key)
        self._reserve_metadata(self.refs, ref_bytes, new_entries=1)
        saved = ArtifactRef(digest, ref.size_bytes if known is None else known, store, digest, media)
        domain = (store, digest, media)
        self.refs[domain] = saved
        self._entry_bytes += getsizeof(domain) + getsizeof(saved) + getsizeof(saved.__dict__)
        self._reserve_metadata(self.pending)
        self.pending.append(saved)
        if known is None:
            content = (store, digest)
            self._reserve_metadata(self.sizes, getsizeof(content) + getsizeof(ref.size_bytes))
            self.sizes[content] = ref.size_bytes
            self._entry_bytes += getsizeof(content) + getsizeof(ref.size_bytes)
        self._check_metadata(previous)

    @property
    def external_dependencies(self):
        return tuple(self._external_contents.values())

    def _material(self, reference, store_id):
        from demiflow.execution.contracts.dataflow import ExternalContent
        if type(reference) is not ExternalContent:
            if reference.store_id != store_id:
                raise UnprovenGC('Record material is outside the original artifact store')
            self.add(reference)
            return
        from types import MappingProxyType
        from demiflow.execution.contracts.dataflow_codec import encode_record_material_reference
        from demiflow.execution.contracts.record_codec import metadata_bytes
        from demiflow.execution.contracts.recovery_contract import identity
        from .owned_content import inspect_external_content
        self.check()
        # Only an explicit material sidecar of an actual parent can introduce
        # this dependency. Its URI never becomes a run-artifact root.
        if self._active_key is None or store_id != self._active_key[0]:
            raise UnprovenGC('External material has no original artifact parent')
        size = 4 * metadata_bytes(reference) + 1024
        self._reserve_metadata(self._external_contents, size, new_entries=1)
        key = ('external_content', identity(encode_record_material_reference(reference)))
        if key not in self._edges.get(self._active_key, ()):
            self._reserve_metadata(self._edges, 512)
            self._edges.setdefault(self._active_key, set()).add(key)
            self._entry_bytes += 512
        if key in self._external_contents:
            return
        if len(self.refs) + len(self._external_contents) + self._reused_members >= self.maximum:
            raise _TraceBudget('External closure exceeds its original member bound')
        self.check(reference.size_bytes)
        with closing(readonly_run_store(self.journal.directory, store_id=store_id, bounds=self.bounds,
                                       journal=self.journal)) as store:
            version = inspect_external_content(self.journal, reference, store=store,
                bounds=self.bounds, deadline=self.deadline, check=self.check)
        fact = MappingProxyType(dict(reference=reference, physical_version=version, role='material'))
        self._external_contents[key] = fact
        self._entry_bytes += metadata_bytes(fact) + getsizeof(key)
        if self._metadata_bytes(self._container_bytes(), 0) > self._metadata_limit:
            raise _TraceBudget('External closure exceeds its retained metadata workspace')

    def record(self, value, store_id):
        from demiflow.execution.contracts.record_codec import record_dependency_refs
        original, materials = record_dependency_refs(value)
        for ref in original:
            self.add(ref)
        # Historical queue position is already a declared provenance carrier.
        # The closed business payload is never examined for references.
        position = value['sp']
        if type(position) is dict and 'queue_delivery_ref' in position:
            raw = position['queue_delivery_ref']
            if type(raw) is not str:
                raise UnprovenGC('Legacy queue delivery reference has an unknown shape')
            if len(raw) > self.bounds.max_control_bytes:
                raise _TraceBudget('Legacy queue delivery reference exceeds its bound')
            legacy = self.decode(raw.encode())
            if type(legacy) is not dict or set(legacy) != _REF_FIELDS:
                raise UnprovenGC('Legacy queue delivery reference has an unknown shape')
            self.add(legacy)
        for ref in materials:
            self._material(ref, store_id)
        return bool(materials)

    def value(self, value, depth=0, *, carrier=None, store_id=None):
        """Dispatch declared carriers; business values cannot declare roots."""
        self.check()
        if depth > min(64, self.bounds.max_depth):
            raise UnprovenGC('Root nesting exceeds trace budget')
        if carrier == _MEMBER_ORIGIN_MEDIA:
            from dataclasses import replace
            from ..contracts.recovery_member_origin import recovery_member_origin_roots
            #16 decodes the original bytes into its typed work/contribution
            # DTOs. Do not substitute a JSON dict for that public contract or
            # reserialize it, and never interpret provenance digests as refs.
            self._admit_decode(value)
            projection_bounds = replace(self.bounds, max_resident_bytes=self.workspace_bytes // 2)
            for ref in recovery_member_origin_roots(value, bounds=projection_bounds):
                self.check()
                self.add(ref)
            return
        if carrier in _RESTORE_ROOT_MEDIA:
            from ..contracts.record_codec import json_encoding_shape, admit_workspace
            from ..contracts.restore_index import restore_index_roots
            from ..contracts.chunk_restore import cut_contribution_roots, chunk_work_restore_roots
            # The original raw/decode and retained trace coexist with16's
            # mutable/frozen projections and canonical reference containers.
            tree, encoded, _ = json_encoding_shape(value, max_bytes=self.bounds.max_control_bytes)
            admit_workspace(6 * tree + 4 * encoded, self.bounds,
                            resident_bytes=self.workspace_bytes // 2)
            if carrier in _RESTORE_INDEX_SCHEMAS and (type(value) is not dict
                    or value.get('schema') != _RESTORE_INDEX_SCHEMAS[carrier]):
                from ..contracts.dataflow_errors import DataflowError
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Restore index media differs from its original schema version')
            projection = (cut_contribution_roots if carrier.endswith('cut-contribution-v4')
                          else chunk_work_restore_roots if carrier.endswith('cut-contribution-v6')
                          else restore_index_roots)
            for ref in projection(value, bounds=self.bounds):
                self.check()
                self.add(ref)
            return
        if carrier == 'application/vnd.demiflow.source-manifest.v3':
            from demiflow.execution.sources.snapshots import source_manifest_material_refs
            for ref in source_manifest_material_refs(value, bounds=self.bounds):
                self.add(ref)
            return
        if carrier in ('application/x-demiflow-program-v3', 'application/x-demiflow-program-v4',
                       'application/x-demiflow-code-pin-v3',
                       'application/x-demiflow-bridge-v3', 'application/x-demiflow-constants-v3'):
            from demiflow.execution.seal.plan import sealed_material_refs
            for ref in sealed_material_refs(value, media_type=carrier, bounds=self.bounds):
                self.add(ref)
            return
        if carrier == 'application/json' and type(value) is dict and set(value) == {'ref', 'count', 'bytes'}:
            # The original09 saver emits this wrapper around11's finite seal.
            # Only ref is material; counters cannot become recursive carriers.
            if (any(type(value[name]) is not int or not 0 <= value[name] < 2**63
                    for name in ('count', 'bytes'))
                    or type(value['ref']) is not dict or set(value['ref']) != _REF_FIELDS):
                raise UnprovenGC('Finite spool descriptor has invalid original fields')
            from ..contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE
            ref = ArtifactRef(**value['ref'])
            if (ref.store_id != store_id or ref.media_type not in
                    (SEGMENTS_MEDIA, RECORDS_MEDIA, FINITE_RECORDS_MEDIA,
                     MATERIAL_RECORDS_MEDIA, RECORD_FRAMES_MEDIA_TYPE)):
                raise UnprovenGC('Finite spool descriptor has no original record/index root')
            self.add(ref)
            return
        if type(value) is list and len(value) == 2 and value[0] == 'demiflow.kernel-state.v3':
            return self._state_value(value[1], depth + 1, store_id=store_id)
        if type(value) is not dict:
            raise UnprovenGC('Unknown typed root carrier')
        schema = value.get('schema')
        from demiflow.execution.contracts.dataflow import RECOVERY_IMAGE_SCHEMA, RECOVERY_IMAGE_SCHEMA_V7
        from demiflow.execution.contracts.chunk_checkpoint import IMAGE_SCHEMA
        if schema in (RECOVERY_IMAGE_SCHEMA, IMAGE_SCHEMA, RECOVERY_IMAGE_SCHEMA_V7):
            from demiflow.execution.contracts.dataflow_codec import recovery_image_roots
            material, evidence = recovery_image_roots(value, bounds=self.bounds)
            for ref in material:
                self.add(ref)
            for ref in evidence:
                self.add(ref, role='evidence')
            return
        from demiflow.execution.contracts.dataflow_codec import RUNTIME_WIRE_SCHEMAS
        if schema in RUNTIME_WIRE_SCHEMAS:
            from demiflow.execution.contracts.dataflow_codec import decode_wire_document
            name = value.get('type')
            if name in ('WorkerAssignment', 'DataflowGraph', 'PhysicalDataflow', 'WorkCompletion'):
                from demiflow.execution.contracts.dataflow_codec import wire_artifact_roots
                for ref in wire_artifact_roots(value, type_name=name, bounds=self.bounds):
                    self.add(ref)
                return
            # The wire decoder validates the full original frame and fields.
            decoded = decode_wire_document(value, type_name=name, bounds=self.bounds)
            if name == 'RecoveryImage':
                from demiflow.execution.contracts.dataflow_codec import recovery_image_roots
                material, evidence = recovery_image_roots(decoded, bounds=self.bounds)
                for ref in material:
                    self.add(ref)
                for ref in evidence:
                    self.add(ref, role='evidence')
                return
            if name == 'WorkChunk':
                self.work_chunk(decoded)
                return
            raise UnprovenGC('Wire carrier has no declared material roots')
        if schema in ('demiflow.worker-frontier.v3', 'demiflow.worker-frontier.v5', 'demiflow.worker-frontier.v6', 'demiflow.worker-frontier.v7'):
            from demiflow.execution.contracts.worker_frontier import worker_frontier_roots
            for ref in worker_frontier_roots(value, bounds=self.bounds):
                self.add(ref)
            return
        if carrier == 'prepared_state':
            from demiflow.execution.checkpoint.history import checkpoint_material_roots
            material, evidence = checkpoint_material_roots(value, bounds=self.bounds)
            for ref in material:
                self.add(ref)
            for ref in evidence:
                self.add(ref, role='evidence')
            return
        raise UnprovenGC('Unknown typed root carrier')

    def _state_value(self, value, depth=0, *, store_id):
        """Follow only the original state codec's explicit material tags."""
        self.check()
        if depth > min(64, self.bounds.max_depth):
            raise _TraceBudget('Typed state dependencies exceed original depth')
        if type(value) is not list or not value or type(value[0]) is not str:
            raise UnprovenGC('Typed state dependency has an unknown shape')
        kind = value[0]
        if kind == 'record':
            if (len(value) != 4 or type(value[1]) is not str or len(value[1]) != 64
                    or any(c not in '0123456789abcdef' for c in value[1])
                    or type(value[2]) is not int or not 0 <= value[2] < 2**63
                    or type(value[3]) is not str):
                raise UnprovenGC('Typed state Record identity is invalid')
            from demiflow.execution.contracts.record_codec import metadata_bytes
            if metadata_bytes(value) + 4 * len(value[3]) > self.workspace_bytes // 4:
                raise _TraceBudget('Typed state Record encoding exceeds decode workspace')
            self.record(self.decode(value[3].encode()), store_id)
            return
        if len(value) != 2:
            raise UnprovenGC('Typed state value has unknown fields')
        if kind == 'ref':
            if type(value[1]) is not dict or set(value[1]) != _REF_FIELDS:
                raise UnprovenGC('Typed state reference has unknown fields')
            self.add(value[1])
        elif kind in ('tuple', 'list'):
            if type(value[1]) is not list:
                raise UnprovenGC('Typed state sequence is invalid')
            for child in value[1]:
                self._state_value(child, depth + 1, store_id=store_id)
        elif kind == 'dict':
            if type(value[1]) is not list:
                raise UnprovenGC('Typed state mapping is invalid')
            for pair in value[1]:
                if type(pair) is not list or len(pair) != 2:
                    raise UnprovenGC('Typed state mapping entry is invalid')
                for child in pair:
                    self._state_value(child, depth + 1, store_id=store_id)
        elif kind == 'aggregate':
            # AggregateState has a small closed DTO, including its declared
            # state_ref. Its asdict representation uses the original dict tag.
            from demiflow.execution.contracts import state_codec
            from demiflow.execution.contracts.record_codec import json_encoding_shape
            held, size, _ = json_encoding_shape(value, max_bytes=self.bounds.max_control_bytes)
            if held + 10 * size > self.workspace_bytes // 4:
                raise _TraceBudget('Aggregate state descriptor exceeds decode workspace')
            # The original producer packs asdict(AggregateState), so state_ref
            # is its exact five-field projection, not a second state 'ref' tag.
            raw = json.dumps(['demiflow.kernel-state.v3', value[1]], separators=(',', ':')).encode()
            fields = state_codec.loads(raw, max_bytes=self.bounds.max_control_bytes)
            if (type(fields) is not dict or set(fields) != {'kind', 'schema_version', 'state_ref', 'count'}
                    or type(fields['state_ref']) is not dict or set(fields['state_ref']) != _REF_FIELDS):
                raise UnprovenGC('Aggregate state descriptor has unknown fields')
            from demiflow.execution.contracts.dataflow import AggregateState
            state = AggregateState(**{**fields, 'state_ref': ArtifactRef(**fields['state_ref'])})
            self.add(state.state_ref)
        elif kind == 'value':
            # The closed business codec owns this payload. Text, base64 and
            # dictionaries inside it never acquire material-reference meaning.
            if type(value[1]) is not dict or type(value[1].get('t')) is not str:
                raise UnprovenGC('Typed business value has an invalid envelope')
        else:
            raise UnprovenGC('Unknown typed state dependency tag')

    def roots(self):
        from demiflow.execution.journal.run_reader import gc_root_documents, gc_owner_publications, gc_recovery_roots
        # The original journal root reader admits at most 64 MiB per document.
        # A larger available workspace does not enlarge that grammar, and
        # must not make an otherwise small, valid root query fail admission.
        limit = min(64 << 20, self.bounds.max_control_bytes, self.workspace_bytes // 32)
        for root in gc_root_documents(self.journal, max_document_bytes=limit, bounds=self.bounds):
            self._journal_root(root)
        # Owners require the original typed publication, not an assumed leaf.
        for root in gc_owner_publications(self.journal, maximum=self.maximum):
            self._journal_root(root)
        for root in gc_recovery_roots(self.journal, max_document_bytes=limit):
            self._journal_root(root, recovery=True)

    def _journal_root(self, root, *, recovery=False):
        from collections.abc import Mapping
        self.check()
        if not isinstance(root, Mapping) or set(root) != {'role', 'reference'}:
            raise UnprovenGC('Journal root requires its original semantic projection')
        role, reference = root['role'], root['reference']
        if role in ('material', 'evidence'):
            self.add(reference, role=role)
        elif role == ('state' if recovery else 'prepared_state'):
            self._native_state(reference, follow=not recovery)
        else:
            raise UnprovenGC('Unknown journal root role')

    def _native_state(self, reference, *, follow):
        from collections.abc import Mapping
        from demiflow.execution.contracts.recovery_contract import identifier
        if (not isinstance(reference, Mapping) or set(reference) != {'state_id', 'path', 'bytes', 'sha256'}
                or type(reference['sha256']) is not str or len(reference['sha256']) != 64
                or any(c not in '0123456789abcdef' for c in reference['sha256'])
                or type(reference['bytes']) is not int or not 0 <= reference['bytes'] < 2**63
                or reference['path'] != 'state/' + reference['sha256'] + '.json'):
            raise UnprovenGC('Invalid native recovery state reference')
        identifier(reference['state_id'])
        path = reference['path']
        previous = self._native_state_roles.get(path)
        if previous is not None:
            if previous[0] != reference['bytes']:
                raise UnprovenGC('Native state references disagree on content size')
            if previous[1] or not follow:
                return
        else:
            if len(self._native_state_roles) >= self.maximum:
                raise _TraceBudget('Native state carriers exceed original artifact budget')
            entry_bytes = getsizeof(path) + getsizeof(reference['bytes']) + getsizeof((0, False))
            self._reserve_metadata(self._native_state_roles, entry_bytes)
        from demiflow.execution.storage.artifact_manifest import _read
        raw = _read(self.journal.directory / path,
            min(self.bounds.max_state_bytes, self.workspace_bytes // 32),
            size=reference['bytes'], digest=reference['sha256'])
        self.check(len(raw))
        if previous is None:
            before = self._container_bytes()
            self._native_state_roles[path] = (reference['bytes'], False)
            self._entry_bytes += entry_bytes
            self._check_metadata(before)
        if follow:
            # Only declared recovery/state schemas can supply children. A
            # confirmed generation's state bytes are audit evidence only.
            self.value(self.decode(raw), carrier='prepared_state')
        self._native_state_roles[path] = (reference['bytes'], follow)

    def read_control_material(self, store, ref):
        maximum = min(self.bounds.max_control_bytes, self.workspace_bytes // 32)
        if ref.size_bytes > maximum:
            raise _TraceBudget('Control material exceeds the typed closure decode bound')
        raw = b''.join(self._read(store, ref, max_bytes=max(1, maximum)))
        self.check(len(raw))
        return raw

    def work_chunk(self, chunk):
        # Runtime peers are not reliable closure members, even when their body
        # happens to be present on this process at the moment of traversal.
        if type(chunk.input_ref) is not ArtifactRef:
            raise UnprovenGC('Persisted WorkChunk cannot contain a live peer')
        self.add(chunk.input_ref)
        for cursor in (chunk.start_cursor, chunk.end_cursor):
            if cursor.lease_ref is not None:
                self.add(cursor.lease_ref)
            for ref in cursor.pending_refs:
                self.add(ref)

    def work_completion(self, raw):
        from ..contracts.dataflow_codec import wire_artifact_roots
        #16 owns every version's boundary/source/satisfaction grammar. In
        # particular R4 origin inputs and demand evidence are not opaque JSON.
        frame = self.decode(raw)
        for ref in wire_artifact_roots(frame, type_name='WorkCompletion', bounds=self.bounds):
            self.add(ref)

    def channel_evidence(self, raw, *, media_type):
        from ..contracts.recovery_contract import RecoveryContractError, document
        from ..exchange.dataflow_channels import channel_material_refs

        carrier = self.decode(raw)
        try:
            canonical = type(carrier) is dict and document(carrier, self.bounds.max_control_bytes) == raw
        except RecoveryContractError:
            canonical = False
        if not canonical:
            raise UnprovenGC('Channel evidence is not an original canonical document')
        if media_type == 'application/vnd.demiflow.completed_boundary.v1':
            from ..exchange.dataflow_channels import completed_boundary_material_refs
            refs = completed_boundary_material_refs(carrier, bounds=self.bounds)
        else:
            refs = channel_material_refs(carrier, media_type=media_type, bounds=self.bounds)
        for ref in refs:
            self.add(ref)

    def output_material(self, raw, *, store, ref):
        from ..outputs.manifests import output_material, output_material_refs, validate_combined_manifest
        value = output_material(self.decode(raw), media_type=ref.media_type, bounds=self.bounds)
        if value.get('delta_ref') is not None:
            delta_ref = ArtifactRef(**value['delta_ref'])
            delta = self.decode(self.read_control_material(store, delta_ref))
            validate_combined_manifest(delta, action_id=value['action_id'], sink_id=value['sink_id'],
                                       bounds=self.bounds, kind='delta')
            if delta['total_rows'] > value['total_rows']:
                raise UnprovenGC('Output delta is larger than its cumulative publication')
        for member in output_material_refs(value):
            self.add(member)

    def _reuse(self, ref, role, callback):
        from collections.abc import Mapping
        from types import MappingProxyType
        from demiflow.execution.contracts.record_codec import metadata_bytes
        proof = callback(ref, role)
        if proof is None:
            return False
        fields = {'closure_id', 'revision', 'root', 'role', 'closure_schema',
                  'member_count', 'members_digest', 'max_depth', 'object_version'}
        if (not isinstance(proof, Mapping) or set(proof) != fields
                or type(proof['root']) is not ArtifactRef or proof['root'] != ref
                or proof['role'] != role or proof['closure_schema'] != 'typed-artifact-closure-v1'):
            raise UnprovenGC('Reusable closure proof differs from its exact typed root')
        for field in ('revision', 'member_count', 'max_depth'):
            if type(proof[field]) is not int or not 0 <= proof[field] < 2**63:
                raise UnprovenGC('Reusable closure proof has invalid counters')
        if proof['member_count'] < 1:
            raise UnprovenGC('Reusable closure proof is incomplete')
        for field in ('closure_id', 'members_digest', 'object_version'):
            if (type(proof[field]) is not str or len(proof[field]) != 64
                    or any(c not in '0123456789abcdef' for c in proof[field])):
                raise UnprovenGC('Reusable closure proof has invalid immutable identity')
        key = (proof['closure_id'], proof['revision'], role)
        for previous in self.reused_closures:
            if (previous['closure_id'], previous['revision'], previous['role']) == key:
                if previous != proof:
                    raise UnprovenGC('Reusable closure identity has conflicting proofs')
                return True
        members = proof['member_count'] - 1
        if (proof['max_depth'] > self.bounds.max_depth
                or len(self.refs) + len(self._external_contents) + self._reused_members + members > self.maximum):
            raise _TraceBudget('Reusable closure exceeds original member/depth bounds')
        size = metadata_bytes(dict(proof)) + 128
        if self._metadata_bytes(self._container_bytes(), 0) + 2 * size > self._metadata_limit:
            raise _TraceBudget('Reusable closure proof exceeds original metadata bounds')
        self.check()
        if artifact_object_version(self.journal, self.bounds, ref) != proof['object_version']:
            raise UnprovenGC('Reusable closure object version has changed')
        self._proof_bytes += size
        self._reused_members += members
        self.reused_closures += (MappingProxyType(dict(proof)),)
        self._reuse_depth[(ref.store_id, ref.key, ref.media_type)] = proof['max_depth']
        return True

    def _closure_depth(self):
        depths = {}
        active = set()
        for root in self.refs:
            pending = [(root, False)]
            while pending:
                self.check()
                key, leaving = pending.pop()
                if key in depths:
                    continue
                if leaving:
                    active.remove(key)
                    depth = max(self._reuse_depth.get(key, 0),
                                max((depths[child] + 1 for child in self._edges.get(key, ())), default=0))
                    if depth > self.bounds.max_depth:
                        raise _TraceBudget('Typed closure dependency depth exceeds its original bound')
                    depths[key] = depth
                    continue
                if key in active:
                    raise UnprovenGC('Typed material closure contains a dependency cycle')
                active.add(key)
                if len(active) > self.bounds.max_depth + 1:
                    raise _TraceBudget('Typed closure dependency depth exceeds its original bound')
                if self._typed_roots:
                    self._reserve_metadata(depths, 512 * (len(pending) + len(active) + 1))
                pending.append((key, True))
                pending.extend((child, False) for child in self._edges.get(key, ()) if child not in depths)
        self.max_depth = max(depths.values(), default=0)

    def walk(self, *, roots=None, evidence_roots=(), reuse_verified=None):
        from ..exchange.dataflow_channels import CHANNEL_COMPLETION_MEDIA
        from ..contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE

        if reuse_verified is not None and (not self._typed_roots or not callable(reuse_verified)):
            raise UnprovenGC('Closure reuse is restricted to typed owner registration')
        if roots is None:
            self.roots()
        else:
            for ref in roots:
                self.check()
                self.add(ref)
        from itertools import chain
        for ref in chain(self.recovery_evidence, evidence_roots):
            self.check()
            self.add(ref, role='evidence')
        while self.pending:
            ref = self.pending.pop()
            key = (ref.store_id, ref.key, ref.media_type)
            role = self.ref_roles[key]
            if self._processed_roles.get(key) == role:
                continue
            if self._typed_roots:
                self._reserve_metadata(self._processed_roles)
            self._processed_roles[key] = role
            if reuse_verified is not None and self._reuse(ref, role, reuse_verified):
                continue
            self._active_key = key
            store = readonly_run_store(self.journal.directory, store_id=ref.store_id, bounds=self.bounds,
                                       journal=self.journal)
            try:
                media = ref.media_type
                from demiflow.execution.contracts.state_codec import PACK_MEDIA
                from demiflow.execution.contracts.local_boundary import (
                    LOCAL_BOUNDARY_MEDIA, LOCAL_BOUNDARY_MEDIA_V2, LOCAL_BOUNDARY_MEDIA_V3,
                    LOCAL_BOUNDARY_MEDIA_V4, local_boundary_roots)
                from demiflow.execution.storage.streams import iter_kernel_images
                from .owned_content import MEDIA as OWNED_CONTENT_MEDIA, inspect_owned_content
                if role == 'evidence':
                    chunks = self._read(store, ref, max_bytes=max(1, ref.size_bytes))
                    try:
                        for chunk in chunks:
                            self.check(len(chunk))
                    finally:
                        chunks.close()
                elif media == OWNED_CONTENT_MEDIA:
                    inspect_owned_content(self.journal, ref,
                        self.decode(self.read_control_material(store, ref)), check=self.check)
                elif media in _RESTORE_ROOT_MEDIA:
                    # Full original checksum/EOF precedes the16 closed grammar.
                    # Index access never grants permission to read work state.
                    raw = self.read_control_material(store, ref)
                    self.value(raw if media == _MEMBER_ORIGIN_MEDIA else self.decode(raw),
                               carrier=media, store_id=ref.store_id)
                    del raw
                elif media == WORK_CHUNK_MEDIA:
                    from ..contracts.dataflow_codec import decode_wire
                    raw = self.read_control_material(store, ref)
                    self._admit_decode(raw)
                    self.work_chunk(decode_wire(raw, type_name='WorkChunk', bounds=self.bounds))
                elif media == WORK_COMPLETION_MEDIA:
                    self.work_completion(self.read_control_material(store, ref))
                elif media in ('application/vnd.demiflow.completed_source_boundary.v1',
                               'application/vnd.demiflow.completed_source_boundary.v2'):
                    from ..contracts.local_boundary import completed_source_boundary_roots
                    raw = self.read_control_material(store, ref)
                    self._admit_decode(raw)
                    for dependency in completed_source_boundary_roots(raw, bounds=self.bounds):
                        self.add(dependency)
                elif media in ('application/x-demiflow-sink-manifest-v4', 'application/x-demiflow-sink-publication-v4'):
                    self.output_material(self.read_control_material(store, ref), store=store, ref=ref)
                elif media in ('application/x-demiflow-sink-manifest-v3', 'application/x-demiflow-sink-publication-v3'):
                    from ..outputs.manifests import legacy_output_material_refs
                    value = self.decode(self.read_control_material(store, ref))
                    for dependency in legacy_output_material_refs(value, media_type=media, bounds=self.bounds):
                        self.add(dependency)
                elif media == 'application/vnd.demiflow.record-selection.v1':
                    from demiflow.execution.contracts.record_selection import selection_roots
                    value = self.decode(self.read_control_material(store, ref))
                    for member in selection_roots(value, max_rows=self.bounds.max_output_rows):
                        self.add(member)
                elif media in (LOCAL_BOUNDARY_MEDIA, LOCAL_BOUNDARY_MEDIA_V2, LOCAL_BOUNDARY_MEDIA_V3,
                               LOCAL_BOUNDARY_MEDIA_V4):
                    raw = self.read_control_material(store, ref)
                    for dependency in local_boundary_roots(raw, bounds=self.bounds):
                        self.add(dependency)
                elif media in ('application/vnd.demiflow.operator_checkpoint_manifest.v1',
                               'application/vnd.demiflow.operator_checkpoint_manifest.v2',
                               'application/vnd.demiflow.operator_checkpoint_manifest.v3',
                               'application/vnd.demiflow.operator_output_segment.v1',
                               'application/vnd.demiflow.operator_output_segment.v2'):
                    from ..contracts.operator_checkpoint import (MANIFEST_MEDIA_TYPES,
                        operator_manifest_roots, operator_segment_roots)
                    project = operator_manifest_roots if media in MANIFEST_MEDIA_TYPES else operator_segment_roots
                    raw = self.read_control_material(store, ref)
                    options = dict(media_type=media)
                    for dependency in project(raw, bounds=self.bounds, **options):
                        self.add(dependency)
                elif media in ('application/vnd.demiflow.operator_work_restore.v1',
                               'application/vnd.demiflow.operator_work_restore.v2',
                               'application/vnd.demiflow.operator_work_restore.v3',
                               'application/vnd.demiflow.operator_work_restore.v4'):
                    from ..contracts.operator_restore import operator_restore_roots
                    for dependency in operator_restore_roots(self.read_control_material(store, ref), bounds=self.bounds,
                                                            media_type=media):
                        self.add(dependency)
                elif media == 'application/vnd.demiflow.operator_replay_index.v1':
                    from ..contracts.operator_replay_index import replay_page_roots
                    for dependency in replay_page_roots(self.read_control_material(store, ref), bounds=self.bounds):
                        self.add(dependency)
                elif media == 'application/vnd.demiflow.operator_runtime.v1':
                    from ..contracts.operator_runtime import decode_operator_runtime
                    # This closed runner grammar contains only scalar
                    # counters/edge identities, never hidden material roots.
                    decode_operator_runtime(self.read_control_material(store, ref), bounds=self.bounds)
                elif media == 'application/vnd.demiflow.operator_demand.v1':
                    from ..contracts.operator_demand import operator_demand_roots
                    for dependency in operator_demand_roots(self.read_control_material(store, ref), bounds=self.bounds):
                        self.add(dependency)
                elif media == SEGMENTS_MEDIA:
                    from .segments import _validate_index, _ref
                    node = _validate_index(self.decode(self.read_control_material(store, ref)), self.bounds)
                    for child in node['children']:
                        self.add(_ref(child))
                elif media in (CHANNEL_COMPLETION_MEDIA, 'application/vnd.demiflow.channel_completion.v1',
                               'application/vnd.demiflow.channel_completion.v2',
                               'application/vnd.demiflow.channel_completion.v3',
                               'application/vnd.demiflow.channel_completion.v4',
                               'application/vnd.demiflow.channel_completion.v5', STATE_MEDIA_TYPE,
                               'application/vnd.demiflow.channel_state.v4',
                               'application/vnd.demiflow.channel_state.v5',
                               'application/vnd.demiflow.channel_state.v6',
                               'application/vnd.demiflow.channel_state.v7',
                                'application/vnd.demiflow.channel_state.v8',
                               'application/vnd.demiflow.segment.v3', 'application/vnd.demiflow.seal.v3',
                               'application/vnd.demiflow.completed_boundary.v1'):
                    self.channel_evidence(self.read_control_material(store, ref), media_type=media)
                elif media == PACK_MEDIA:
                    self.check(ref.size_bytes)
                    images = iter_kernel_images(store, ref, self.bounds,
                        _read=lambda reference, **options: self._read(store, reference, **options))
                    try:
                        for _, raw in images:
                            self.value(self.decode_kernel_image(raw), carrier='application/x-demiflow-kernel-image-v3', store_id=ref.store_id)
                            del raw
                    finally:
                        images.close()
                elif media in _LEAVES:
                    # A protected opaque leaf may be large; authenticate incrementally.
                    for chunk in self._read(store, ref, max_bytes=max(1, ref.size_bytes)):
                        self.check(len(chunk))
                elif (media in _SINGLE_RECORD_MEDIA or media in
                        (RECORD_FRAMES_MEDIA_TYPE, RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA, FINITE_RECORDS_MEDIA)):
                    from ..contracts.record_codec import (iter_record_dependencies, read_chunk_bytes, line_limit,
                                                           metadata_bytes, admit_workspace)
                    single = media in _SINGLE_RECORD_MEDIA
                    single_raw = None
                    if single:
                        single_raw = self.read_control_material(store, ref)
                        value = self.decode(single_raw)
                        # The original09 publisher before d7f14078 persisted
                        # encode_document bytes directly. Its named media also
                        # has historical encode_record frames; both remain
                        # closed codec envelopes, never recursive business JSON.
                        if type(value) is dict and 'v' in value:
                            self.record(value, ref.store_id)
                            del value, single_raw
                            continue
                        del value
                    resident = self.workspace_bytes // 4 - (2 * len(single_raw) if single else 0)
                    chunk_bytes = read_chunk_bytes(self.bounds, resident)
                    # The original store iterator can hold its preceding chunk
                    # while reading the next one. Reserve both inside this slice.
                    decode_resident = resident - 2 * chunk_bytes
                    # The codec validates the whole original frame while retaining
                    # only dependency fields; legal business width is not metadata.
                    maximum_line = line_limit(self.bounds)
                    def chunks():
                        if single:
                            yield single_raw
                            # Original encode_record omits the final newline.
                            # Feed its one frame through the same closed codec;
                            # the artifact checksum covers only original bytes.
                            yield b'\n'
                        else:
                            for chunk in self._read(store, ref, max_bytes=max(1, ref.size_bytes),
                                                    chunk_bytes=chunk_bytes):
                                self.check(len(chunk))
                                yield chunk
                    sidecar = False
                    frames = iter_record_dependencies(chunks(), self.bounds,
                        max_bytes=ref.size_bytes + int(single), max_rows=1 if single else ref.size_bytes,
                        resident_bytes=decode_resident, max_line_bytes=maximum_line,
                        allow_target=media != RECORD_FRAMES_MEDIA_TYPE)
                    try:
                        for original, materials, legacy, has_sidecar in frames:
                            self.check()
                            sidecar |= has_sidecar
                            for dependency in original:
                                self.add(dependency)
                            if legacy is not None:
                                if len(legacy) > self.bounds.max_control_bytes:
                                    raise _TraceBudget('Legacy queue delivery reference exceeds its bound')
                                # The suspended frame reader still owns its chunk,
                                # empty pending buffer and returned reference facts.
                                # Admit the UTF-8 copy before constructing it, then
                                # retain those same owners during the old JSON read.
                                held = 3 * chunk_bytes + 4096 + metadata_bytes((original, materials, legacy))
                                admit_workspace(held + 4 * len(legacy) + 64, self.bounds,
                                                resident_bytes=resident)
                                value = self.decode(legacy.encode(), retained=held)
                                if type(value) is not dict or set(value) != _REF_FIELDS:
                                    raise UnprovenGC('Legacy queue delivery reference has an unknown shape')
                                self.add(value)
                                del value
                            for material in materials:
                                self._material(material, ref.store_id)
                            del original, materials, legacy
                    finally:
                        frames.close()
                    del single_raw
                    if media == MATERIAL_RECORDS_MEDIA and not sidecar:
                        raise UnprovenGC('Material record carrier has no typed material sidecar')
                elif media == 'application/vnd.apache.arrow.stream':
                    from .native_metadata import source_materials
                    def original_chunks():
                        for chunk in self._read(store, ref, max_bytes=max(1, ref.size_bytes), chunk_bytes=65536):
                            self.check(len(chunk))
                            yield chunk
                    members = source_materials(original_chunks(), bounds=self.bounds)
                    try:
                        for member in members:
                            self._material(member, ref.store_id)
                    finally:
                        members.close()
                elif media in _STRUCTURED:
                    maximum = max(self.bounds.max_control_bytes, self.bounds.max_state_bytes,
                                  self.bounds.max_batch_bytes)
                    maximum = min(maximum, self.workspace_bytes // 32)
                    if ref.size_bytes > maximum:
                        raise _TraceBudget('Structured carrier exceeds decode bound')
                    raw = b''.join(self._read(store, ref, max_bytes=max(1, maximum)))
                    self.check(len(raw))
                    decoded = (self.decode_kernel_image(raw)
                        if media in ('application/x-demiflow-kernel-image-v3',
                                     'application/vnd.demiflow.write-selection-state.v1') else self.decode(raw))
                    if media == 'application/json':
                        from demiflow.execution.contracts.dataflow_codec import RUNTIME_WIRE_SCHEMAS
                        schemas = {'demiflow.worker-frontier.v3', 'demiflow.worker-frontier.v5', 'demiflow.worker-frontier.v6',
                                   'demiflow.worker-frontier.v7'} | RUNTIME_WIRE_SCHEMAS
                        if not (type(decoded) is dict and (decoded.get('schema') in schemas
                                or set(decoded) == {'ref','count','bytes'})):
                            raise UnprovenGC('Unknown generic JSON artifact carrier')
                    if type(decoded) is dict and decoded.get('schema') in ('demiflow.worker-frontier.v3', 'demiflow.worker-frontier.v5', 'demiflow.worker-frontier.v6', 'demiflow.worker-frontier.v7'):
                        from ..contracts.worker_frontier import worker_frontier_roots
                        for member in worker_frontier_roots(decoded, bounds=self.bounds):
                            self.add(member)
                    else:
                        self.value(decoded, carrier=media, store_id=ref.store_id)
                else:
                    raise UnprovenGC('Unknown artifact carrier: ' + media)
            finally:
                self._active_key = None
                store.close()
        self._closure_depth()
        return {(ref.store_id, ref.digest) for ref in self.refs.values()}


def material_closure_members(run, bounds, roots):
    """Resolve and verify every typed member using the original artifact reader."""
    now = time.monotonic()
    remaining = min(run.deadline - time.time(), run.limits['timeout_s'] - (now - run.started),
                    bounds.timeout_ms / 1000)
    return journal_material_closure_members(run.journal, bounds, roots, deadline=now + remaining)


def journal_material_closure_members(journal, bounds, roots, *, deadline):
    """Use the same bounded typed traversal from original journal identity."""
    from itertools import chain
    roots = iter(roots)
    first = next(roots, None)
    if first is None:
        return ()
    try:
        trace = _Trace(journal, bounds, deadline=deadline, typed_roots=True)
        trace.walk(roots=chain((first,), roots))
        return tuple(trace.refs.values())
    except _TraceBudget as exc:
        raise DataflowError(exc.code, str(exc)) from exc
    except DataflowError as exc:
        if exc.code in {'BUDGET_EXCEEDED', 'DEADLINE_EXCEEDED'}:
            raise
        raise DataflowError('CORRUPT_ARTIFACT', 'Cannot verify the original record material closure') from exc
    except (UnprovenGC, OSError, ValueError) as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'Cannot verify the original record material closure') from exc


def validate_material_closure(run, bounds, roots):
    """Verify new record leaves before the original publication can be pinned."""
    material_closure_members(run, bounds, roots)


def collect_published_orphans(action, *, bounds, max_objects=64):
    """Called only after confirmed physical cleanup and journal thread exit.

    The original store writer leases independently enforce this condition.
    There is no public 'force' flag and no active-cut call site.
    """
    journal, fence = action.context.journal, action.context.fence
    deadline = _maintenance_deadline(action.context, bounds)
    if deadline is None:
        return _insufficient_time()
    return _collect(journal, fence, bounds=bounds, max_objects=max_objects, deadline=deadline)


def collect_retired_checkpoint_material(action, *, pause_id, bounds, max_objects=64):
    """Collect only original P objects retired by an ACKed successor generation.

    The original immutable pause purpose supplies the exact generation and
    participant revisions. A command or logical checkpoint receipt is never a
    quiescence proof. All original leases must actually yield before this runs.
    """
    journal, fence = action.context.journal, action.context.fence
    deadline = _maintenance_deadline(action.context, bounds)
    if deadline is None:
        return _insufficient_time()
    return _collect(journal, fence, bounds=bounds, max_objects=max_objects, deadline=deadline,
        checkpoint=(action.action_id, pause_id, bounds), action=action)


from dataclasses import dataclass


@dataclass(frozen=True)
class ChunkGCCursor:
    """Finite scan hints only; neither settlement nor authority to delete."""
    after: tuple[str, str] = ('', '')
    scope_after: str = ''

    def __post_init__(self):
        if (type(self.after) is not tuple or len(self.after) != 2
                or any(type(v) is not str for v in self.after)
                or type(self.scope_after) is not str
                or len(self.after[0]) > 128 or len(self.after[1]) > 64
                or len(self.scope_after) > 128):
            raise ValueError('Chunk GC cursor exceeds its bounded identity fields')


def collect_retired_chunks(action, *, bounds, max_objects=64, cursor=None):
    """Reclaim a bounded page authorized by the original chunk-scope ledger.

    Each object has its own actual EX descriptor. Other workers and model
    instances keep their root SH leases; no logical completion substitutes for
    either a physical reader exit or the journal's final scope settlement.
    """
    if type(max_objects) is not int or not 1 <= max_objects <= 64:
        raise ValueError('GC object page exceeds budget')
    journal, fence = action.context.journal, action.context.fence
    deadline = _maintenance_deadline(action.context, bounds)
    if cursor is None:
        cursor = ChunkGCCursor()
    if type(cursor) is not ChunkGCCursor:
        raise ValueError('Chunk GC needs its original bounded cursor')
    result = {'removed': 0, 'bytes': 0, 'settled_scopes': (), 'blocked': None, 'next_cursor': cursor}
    if deadline is None:
        result['blocked'] = _insufficient_time()['blocked']
        return result
    from .staging import recover_staging
    from .lease import object_lease_proof, collector_domain
    from demiflow.execution.journal.run_reader import gc_object_page

    @contextmanager
    def files(item):
        with collector_domain(journal, store_id=item['store_id'], bounds=bounds,
                deadline=deadline, allocation_scope_id=item['allocation_scope_id']) as (view, binding, host):
            # Actual root SH remains held by the original collector context;
            # the same account admits object EX and transient directory fsync.
            with view.file_slots(3):
                yield binding, host

    try:
        _check_time(deadline)
        recover_staging(action, bounds=bounds, max_items=max_objects, deadline=deadline)
        scanned = 0
        for item in journal.dataflow_gc_intents(limit=max_objects, mode='chunk_object',
                                               action_id=action.action_id):
            _check_time(deadline)
            scanned += 1
            with files(item) as (binding, host):
                result['bytes'] += _reconcile_chunk(journal, fence, item, binding=binding,
                    collector_host=host, deadline=deadline)
                result['removed'] += 1
        if scanned < max_objects:
            # Return bounded scan hints to the original driver. They never
            # count as refund or released-position proof.
            after = result['next_cursor'].after
            rows = gc_object_page(journal, after=after, mode='chunk_object', action_id=action.action_id)
            if not rows:
                result['next_cursor'] = ChunkGCCursor(scope_after=result['next_cursor'].scope_after)
            for item in rows[:max_objects - scanned]:
                _check_time(deadline)
                result['next_cursor'] = ChunkGCCursor((item['store_id'], item['digest']), result['next_cursor'].scope_after)
                try:
                    target = journal.directory / '.dataflow-store' / item['store_id'] / 'objects' / item['digest']
                    with files(item) as (binding, host):
                        with _chunk_object(journal, item, path=target, binding=binding) as lease:
                            proof = object_lease_proof(lease, binding=binding, creator_host=host)
                            physical = dict(item, device=lease.inode[0], inode=lease.inode[1],
                                            status='prepared', physical_proof=proof)
                            _verify_file(target, physical, deadline=deadline, object_lease=lease)
                            physical['gc_id'] = journal.prepare_dataflow_gc(fence,
                                store_id=item['store_id'], digest=item['digest'], size=item['bytes'],
                                charge_id=item['charge_id'], inode=lease.inode, mode='chunk_object',
                                allocation_scope_id=item['allocation_scope_id'],
                                root_revision=item['root_revision'], physical_proof=proof)
                            _fault('after_prepare')
                            result['bytes'] += _reconcile_chunk(journal, fence, physical, binding=binding,
                                collector_host=host, deadline=deadline, object_lease=lease)
                            result['removed'] += 1
                except Exception as exc:
                    # A live reader or newly acquired necessary owner blocks
                    # this candidate, not the other bounded page candidates.
                    result['blocked'] = result['blocked'] or str(exc)
        _check_time(deadline)
        from demiflow.execution.journal.chunk_settlement import reconcile as reconcile_scopes
        reconcile_scopes(journal, fence, action.action_id, limit=max_objects, deadline=deadline)
        settled, after = journal.settled_artifact_scopes(fence, action.action_id,
            after=result['next_cursor'].scope_after, limit=max_objects)
        result['next_cursor'] = ChunkGCCursor(result['next_cursor'].after, after or '')
        result['settled_scopes'] = settled
    except Exception as exc:
        result['blocked'] = result['blocked'] or str(exc)
    return result


def _collect(journal, fence, *, bounds, max_objects=64, deadline=None, checkpoint=None, action=None,
             wait_for_readers=False):
    if deadline is None:
        deadline = time.monotonic() + min(5, bounds.timeout_ms / 1000)
    result = {'removed': 0, 'bytes': 0, 'blocked': None}
    if type(max_objects) is not int or not 1 <= max_objects <= 64:
        raise ValueError('GC object page exceeds budget')
    try:
        _check_time(deadline)
        with _exclusive(journal, fence, checkpoint=checkpoint,
                        reader_deadline=deadline if wait_for_readers else None):
            if checkpoint is not None:
                from demiflow.execution.journal.checkpoint_gc import retired_object_page
                from .staging import recover_staging
                # Existing owner-inode reconciliation may settle actually
                # closed scratch. Every still-live/UNKNOWN unlisted owner
                # blocks the next proof; no absence/timeout earns a refund.
                recover_staging(action, bounds=bounds, max_items=min(4096, bounds.max_pending_events),
                                deadline=deadline)
                journal.require_checkpoint_gc_ready(fence, action_id=checkpoint[0],
                    pause_id=checkpoint[1], bounds=bounds, staging=True)
            for item in journal.dataflow_gc_intents():
                if checkpoint is not None:
                    journal.validate_checkpoint_retired_object(fence,
                        action_id=checkpoint[0], pause_id=checkpoint[1], bounds=bounds,
                        store_id=item['store_id'], digest=item['digest'], charge_id=item['charge_id'])
                options = {'bounds': bounds} if item.get('mode', 'run_exclusive') in ('chunk_object', 'operator_object') else {}
                result['bytes'] += _reconcile(journal, fence, item, deadline=deadline, **options)
                result['removed'] += 1
            if journal.pending_dataflow_gc():
                raise UnprovenGC('Pending reconciliation exceeds page budget')
            # Unknown publication/staging ownership can still refer to settled
            # objects. Reconcile via the existing owner protocol first.
            if checkpoint is None and journal.pending_dataflow_staging(fence, limit=1):
                raise UnprovenGC('Unresolved staging owner prevents complete root proof')
            from demiflow.execution.journal.run_reader import has_unowned_staging_reservation, gc_object_page
            legacy = has_unowned_staging_reservation(journal)
            if legacy:
                raise UnprovenGC('Legacy unowned reservation prevents complete root proof')
            trace = _Trace(journal, bounds, deadline=deadline)
            protected = trace.walk()
            after = ('', '')
            while result['removed'] < max_objects:
                _check_time(deadline)
                rows = (gc_object_page(journal, after=after) if checkpoint is None else
                    retired_object_page(journal, fence, checkpoint[0], checkpoint[1], bounds=bounds, after=after))
                if not rows:
                    break
                for candidate in rows:
                    store_id, digest, size, charge_id = (candidate[name] for name in (
                        "store_id", "digest", "bytes", "charge_id"))
                    _check_time(deadline)
                    after = (store_id,digest)
                    if after in protected or charge_id is None:
                        continue
                    from demiflow.execution.contracts.recovery_contract import identifier
                    identifier(store_id)
                    if len(digest) != 64 or any(c not in '0123456789abcdef' for c in digest):
                        raise UnprovenGC('GC object registry has an invalid digest')
                    path = journal.directory / '.dataflow-store' / store_id / 'objects' / digest
                    _no_symlink(path)
                    st = path.lstat()
                    item = dict(store_id=store_id,digest=digest,bytes=size,charge_id=charge_id,
                                device=st.st_dev,inode=st.st_ino,status='prepared')
                    _verify_file(path, item, deadline=deadline)
                    item['gc_id'] = journal.prepare_dataflow_gc(fence,store_id=store_id,
                        digest=digest,size=size,charge_id=charge_id,inode=(st.st_dev,st.st_ino), checkpoint=checkpoint)
                    _fault('after_prepare')
                    result['bytes'] += _reconcile(journal,fence,item,deadline=deadline)
                    result['removed'] += 1
                    if result['removed'] >= max_objects:
                        break
            if checkpoint is not None:
                from demiflow.execution.journal.checkpoint_gc import retired_state_page, finish_retired_state
                after = ''
                while result['removed'] < max_objects:
                    _check_time(deadline)
                    rows = retired_state_page(journal, fence, checkpoint[0], checkpoint[1], bounds=bounds, after=after)
                    if not rows:
                        break
                    for reference in rows:
                        after = reference['path']
                        if after in trace._native_state_roles:
                            continue
                        path = journal.directory / after
                        _no_symlink(path)
                        st = path.lstat()  # Missing/UNKNOWN native bytes are not a refund.
                        _verify_file(path, dict(device=st.st_dev, inode=st.st_ino,
                            bytes=reference['bytes'], digest=reference['sha256']), deadline=deadline)
                        if unlink_unprotected_artifact(path) != 1:
                            raise UnprovenGC('Retired native checkpoint disappeared without physical proof')
                        _sync_directory(path.parent)
                        result['bytes'] += finish_retired_state(journal, fence, checkpoint[0], checkpoint[1], reference, bounds=bounds)
                        result['removed'] += 1
                        if result['removed'] >= max_objects:
                            break
    except Exception as exc:
        result['blocked'] = str(exc)
    return result


def _insufficient_time():
    return {'removed':0,'bytes':0,'blocked':'Insufficient original run time for optional collection'}


def _maintenance_deadline(run, bounds):
    # Use exactly the two original check_stop clocks. Leave the caller at least
    # one second for its mandatory finalization/check_stop; do not extend either
    # deadline or force optional maintenance into a nearly exhausted run.
    now = time.monotonic()
    remaining = min(run.deadline - time.time(),
                    run.limits['timeout_s'] - (now - run.started))
    allowance = min(5, bounds.timeout_ms / 1000)
    return None if remaining < allowance + 1 else now + allowance


def defer_run_gc(run, bounds):
    """Register one bounded request with the original run lifecycle owner."""
    run.request_material_gc(bounds)


def finish_run_gc(journal, fence, *, bounds, deadline):
    """Return bounded physical collection; the run owner retains request/result.

    The supplied monotonic deadline is never renewed. Short original-root readers
    may finish within it before collection starts; publication ownership remains
    nonblocking. The original journal and real exclusion still authorize every
    deletion; this port accepts no exit flag and never retries a started mutation.
    """
    import math
    if type(deadline) not in (int, float) or not math.isfinite(deadline):
        raise ValueError('Final GC requires the original finite monotonic deadline')
    try:
        _check_time(deadline)
        return _collect(journal, fence, bounds=bounds, deadline=deadline, wait_for_readers=True)
    except Exception as exc:
        return {'removed': 0, 'bytes': 0, 'blocked': str(exc)}


def unlink_unprotected_artifact(path):
    """Unlink a path already selected by the journal, inside its publication guard."""
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    if any(p.is_symlink() for p in (path, *path.parents)):
        raise RecoveryContractError('Orphan path contains a symlink')
    if path.is_dir():
        from demiflow.execution.hosts.preparation_staging import reclaim_preparation_stage
        reclaimed = reclaim_preparation_stage(path)
        if reclaimed is not None:
            return reclaimed
    if path.exists():
        path.unlink()
        return 1
    return 0
