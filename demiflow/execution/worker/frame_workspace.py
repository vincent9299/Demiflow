"""Synchronize use of one already-granted physical Worker memory window.

No reservation is acquired from 07/08 here. The limit is the original immutable
assignment. Business publishes its own observed retained bytes; saving never
reads a mutable runner. A failed save claim unwinds its real I/O before retry.
"""
from contextlib import contextmanager
import threading

from demiflow.execution.contracts.dataflow_errors import DataflowError


class FrameWorkspace:
    def __init__(self, limit, wake):
        self.limit, self._wake = limit, wake
        self.business_limit = limit
        self._lock = threading.RLock()
        self._business = self._business_peak = self._save_peak = 0
        self._capture = {}
        self._business_depth = 0
        self._queued = 0
        self._child_control = 0
        self.fixed_control_limit = None
        self._fixed_child_control = 0
        self._generation = 0
        self._save_active = False
        self._save_retained_by = None
        from .native_holding import NativeHoldings
        self._native = NativeHoldings()
        self._native_providers = {}
        self._native_sequence = 0
        self._codec_basis = {'business': {}, 'save': {}}
        self._business_failed = False

    def _used(self, *, native_bytes=None):
        if native_bytes is None:
            native_bytes = self._native_total()
        return (max(self._business, self._business_peak) + sum(self._capture.values())
                + self._save_peak + self._queued + self._child_control + native_bytes)

    def register_native_owner(self, owner, *, bounds):
        """Register an original physical lifetime before its first exposed hold."""
        with self._lock:
            if self._used() + 512 > self.limit:
                raise self._native_capacity_pending(self._used() + 512)
            self._native.register(owner, bounds)

    def _native_capacity_pending(self, needed):
        """Describe only proven removable checkpoint overlap, under the lock."""
        checkpoint = sum(self._capture.values()) + self._save_peak
        return DataflowError('CAPACITY_PENDING', 'Native holding awaits original physical workspace',
            retryable=bool(checkpoint and needed - checkpoint <= self.limit),
            context={'native_workspace_bytes': needed, 'resident_limit_bytes': self.limit,
                     'checkpoint_workspace_bytes': checkpoint})

    def update_native_holdings(self, owner, snapshot, *, actual=False):
        """Admit proposed additions before exposure; report removals after exit.

        A rejected update changes no owner, revision or pin. Callers retain
        their old snapshot and may retry the same proposal after a real wake.
        """
        with self._lock:
            update = self._native.prepare(owner, snapshot)
            if update is None:
                return self._used() > self.limit
            basis = tuple({**self._codec_basis['business'], **self._codec_basis['save']}.values())
            # Compose the complete proposed native peak once with ordinary
            # owners; computing and subtracting the old union adds no credit.
            needed = self._used(native_bytes=self._native.admission_size(update, basis))
            exceeded = needed > self.limit
            if exceeded and not actual:
                raise self._native_capacity_pending(needed)
            # A validated revision may describe exactly the same complete
            # holdings and residual. Commit its fence without reporting false
            # capacity readiness; additions, removals and residual changes keep
            # their original notification and physical admission.
            capacity_changed = bool(update[3]) or update[-2] != self._native.owners[owner][3]
            self._native.commit(update)
            self._generation += 1
        if capacity_changed:
            self._wake('native')
        return exceeded

    def retire_native_owner(self, owner):
        with self._lock:
            self._native.unregister(owner)
            self._generation += 1
        self._wake('native')

    @property
    def native_bytes(self):
        with self._lock:
            return self._native.size

    def account_native(self, provider, snapshot, *, bounds, actual=False):
        """Original14/11/05 callback; never poll their private mutable holders.

        A provider keeps its own body roots. The weak local registration and
        metadata index must not become an extra pin preventing final release.
        Captures inherit this callback and register as their own original owner.
        """
        import weakref
        key = id(provider)
        created = False
        with self._lock:
            entry = self._native_providers.get(key)
            if entry is None:
                self._native_sequence += 1
                token = 'physical-native-' + str(self._native_sequence)
                owner_ref = weakref.ref(provider, lambda ref: self._native_provider_exited(key, ref))
                if actual:
                    # A callback may violate its output declaration. Account
                    # its already existing root until actual close; this is
                    # observation, never permission to expose that output.
                    self._native.register(token, bounds)
                else:
                    self.register_native_owner(token, bounds=bounds)
                self._native_providers[key] = (owner_ref, token)
                created = True
            else:
                owner_ref, token = entry
                if owner_ref() is not provider:
                    raise DataflowError('FENCED', 'Native registration changed its original provider')
        try:
            return self.update_native_holdings(token, snapshot, actual=actual)
        except BaseException:
            with self._lock:
                if created:
                    self._native.unregister(token)
                    self._native_providers.pop(key)
            raise

    def _native_provider_exited(self, key, ref):
        with self._lock:
            entry = self._native_providers.get(key)
            if entry is None or entry[0] is not ref:
                return
            token = entry[1]
            # Object disappearance is not proof of last borrow exit. Only a
            # body-free original snapshot may retire its ordinary metadata.
            if self._native.owners[token][1]:
                return
            self._native.owner_exited(token)
            self._native_providers.pop(key)
            self._generation += 1
        self._wake('native')

    def provider_extra_bytes(self, provider):
        """A complete registered snapshot already owns body AND residual.

        No arithmetic against another module's historical retained property
        is valid. Local domains keep their separately proved charges outside
        these provider snapshots.
        """
        with self._lock:
            entry = self._native_providers.get(id(provider))
            if entry is None or entry[0]() is not provider:
                raise DataflowError('FENCED', 'Provider has no original complete holding snapshot')
            return 0

    def provider_bytes(self, provider):
        """Public complete charge for wait diagnostics, never a release credit."""
        with self._lock:
            entry = self._native_providers.get(id(provider))
            if entry is None or entry[0]() is not provider:
                raise DataflowError('FENCED', 'Provider has no original complete holding snapshot')
            _, values, _, residual = self._native.owners[entry[1]]
            return residual + sum(value[3] + value[4] for value in values.values())

    def _native_total(self, candidate=None):
        values = dict(self._codec_basis['business'])
        values.update(self._codec_basis['save'])
        if candidate is not None:
            values.update(candidate)
        return self._native.composed_size(values.values())

    @contextmanager
    def hold_child_control(self, size_bytes, *, owner):
        """Hold original IPC memory until the process owner has really closed it.

        The returned single-use context owns the release, including exceptional
        cleanup. It survives work rebinds just like this physical workspace.
        """
        if type(size_bytes) is not int or not 0 <= size_bytes < 2**63 or not owner:
            raise DataflowError('INVALID_CONTRACT', 'Child control needs bounded bytes and its original owner')
        with self._lock:
            fixed = self.fixed_control_limit is not None
            if fixed:
                if self._fixed_child_control + size_bytes > self.fixed_control_limit:
                    raise DataflowError('CAPACITY_PENDING', 'Child control exceeds its original fixed composition inventory')
                self._fixed_child_control += size_bytes
            else:
                if self._used() + size_bytes > self.limit:
                    raise DataflowError('CAPACITY_PENDING', 'Child control awaits original physical workspace')
                self._child_control += size_bytes
        try:
            yield
        finally:
            with self._lock:
                if fixed:
                    self._fixed_child_control -= size_bytes
                else:
                    self._child_control -= size_bytes
                self._generation += 1
            self._wake('child_control')

    def queue_capacity(self):
        with self._lock:
            return self._generation, max(0, self.limit - self._used())

    def hold_queue(self, size):
        """Admit the original descriptor, without reserving logical payload."""
        if type(size) is not int or size <= 0:
            raise DataflowError('INVALID_CONTRACT', 'Queue holding requires actual positive descriptor bytes')
        with self._lock:
            if self._used() + size > self.limit:
                return False
            self._queued += size
            return True

    def release_queue(self, size, *, to_business=False):
        """A real dequeue either transfers its same object or drops its root."""
        with self._lock:
            if type(size) is not int or not 0 < size <= self._queued:
                raise DataflowError('INVALID_CONTRACT', 'Queue returned bytes it does not own')
            self._queued -= size
            if to_business:
                self._business += size
                self._business_peak += size
            else:
                self._generation += 1
        if not to_business:
            self._wake('queue')

    def query(self):
        with self._lock:
            return max(0, self.limit - self._used())

    def observe_business(self, retained):
        if type(retained) is not int or not 0 <= retained < 2**63:
            raise DataflowError('INVALID_CONTRACT', 'Business holding requires its complete nonnegative charge')
        with self._lock:
            released = retained < self._business
            self._business = retained
            if released:
                self._generation += 1
        if released:
            self._wake('business')

    def hold_capture(self, key, retained, *, from_business=False, from_save=False):
        """Transfer a frozen root from its actual capture codec into a hold."""
        with self._lock:
            if from_save and (from_business or not self._save_active):
                raise DataflowError('FENCED', 'Capture transfer requires its original active save workspace')
            old = self._capture.get(key, 0)
            transferred = (min(retained, self._save_peak) if from_save else
                min(retained, max(0, self._business_peak - self._business)) if from_business else 0)
            proposed = self._used() - old + retained - transferred
            if proposed > self.limit:
                raise DataflowError('CAPACITY_PENDING', 'Physical capture memory is still occupied')
            if from_save:
                self._save_peak -= transferred
            else:
                self._business_peak -= transferred
            self._capture[key] = retained

    def release_capture(self, key):
        with self._lock:
            self._capture.pop(key, None)
            self._generation += 1
        self._wake('capture')

    @property
    def save_occupied(self):
        with self._lock:
            return self._save_peak > 0 or bool(self._capture)

    def claim(self, owner, peak, retained=0, maximum=None, *, native_basis=()):
        """Actual codec peak, atomically composed with the other active owner.

        Business peak already includes its observed retained bytes. Save peak
        subtracts only this registered immutable capture, never live business.
        A rejected saving growth retains its earlier claim until real unwind.
        """
        from collections.abc import Mapping
        from demiflow.execution.contracts.buffer_layout import BufferHoldingFacts
        if (owner not in self._codec_basis or type(native_basis) is not tuple
                or any(type(value) is not int or not 0 <= value < 2**63 for value in (peak, retained))):
            raise DataflowError('INVALID_CONTRACT', 'Codec requires its closed original basis and peak')
        basis, included = {}, 0
        for item in native_basis:
            if (not isinstance(item, Mapping) or set(item) != {'facts', 'included_bytes'}
                    or type(item['facts']) is not BufferHoldingFacts
                    or type(item['included_bytes']) is not int or not 0 < item['included_bytes'] < 2**63):
                raise DataflowError('INVALID_CONTRACT', 'Invalid original codec native basis')
            facts = item['facts']
            if facts.identity in basis or item['included_bytes'] > facts.backing_bytes + facts.layout_bytes:
                raise DataflowError('INVALID_CONTRACT', 'Codec basis duplicates or exceeds its original native holding')
            basis[facts.identity] = facts
            included += item['included_bytes']
        if included > peak:
            raise DataflowError('INVALID_CONTRACT', 'Codec basis exceeds its actual measured peak')
        peak -= included
        with self._lock:
            captured = sum(self._capture.values())
            native = self._native_total(basis)
            if owner == 'business':
                proposed = max(self._business_peak, peak)
                used = (max(self._business, proposed) + captured + self._save_peak
                        + self._queued + self._child_control + native)
                if used > self.limit:
                    raise DataflowError('BUDGET_EXCEEDED', 'Physical codec waits for original checkpoint memory',
                        context={'codec_workspace_bytes': used, 'resident_limit_bytes': self.limit,
                                 'checkpoint_workspace_bytes': captured + self._save_peak,
                                 'queued_workspace_bytes': self._queued,
                                 'child_control_workspace_bytes': self._child_control})
                self._business_peak = proposed
            elif owner == 'save':
                # Only a codec explicitly supplied this immutable capture in
                # its retained input may subtract it. A direct codec with no
                # retained input still owns its entire measured temporary peak.
                credit = min(captured, retained)
                if credit > peak:
                    raise DataflowError('INVALID_CONTRACT', 'Capture credit overlaps the native codec basis')
                if peak > self.limit:
                    # This codec and its own immutable retained input alone
                    # cannot fit, even after every business owner exits.
                    # Waiting for a release would retry the same impossible
                    # allocation until the action deadline. Native overlap
                    # was removed above only from its explicit original basis.
                    raise DataflowError('BUDGET_EXCEEDED',
                        'Checkpoint codec exceeds the original physical workspace',
                        context={'codec_workspace_bytes': peak, 'resident_limit_bytes': self.limit})
                proposed = max(self._save_peak, peak - credit)
                used = (max(self._business, self._business_peak) + captured + proposed
                        + self._queued + self._child_control + native)
                if used > self.limit:
                    raise DataflowError('CAPACITY_PENDING', 'Checkpoint codec awaits original physical workspace',
                        context={'checkpoint_memory_pending': True})
                self._save_peak = proposed
            self._codec_basis[owner].update(basis)

    @contextmanager
    def business_scope(self):
        from demiflow.execution.contracts.record_codec import codec_workspace_scope
        with self._lock:
            self._business_depth += 1
        failed = False
        try:
            # Frame/manifest generators run after _frame_call returns. Keep
            # their actual admissions inside the original business lifetime.
            with codec_workspace_scope(lambda peak, retained, maximum, *, native_basis: self.claim('business', peak, retained, maximum, native_basis=native_basis)):
                yield
        except BaseException:
            failed = True
            raise
        finally:
            with self._lock:
                self._business_depth -= 1
                # Inner sizing/replay probes may fail and be handled by the
                # original outer business operation. Its successful exit owns
                # the temporary pins. Only an exception escaping that complete
                # lifetime can leave traceback roots for physical close.
                if not self._business_depth:
                    self._business_failed |= failed
                released = not self._business_failed and not self._business_depth and (self._business_peak > self._business or bool(self._codec_basis['business']))
                if not self._business_failed and not self._business_depth:
                    self._business_peak = 0
                    self._codec_basis['business'].clear()
                    if released:
                        self._generation += 1
            if released:
                self._wake('business')

    @contextmanager
    def save_scope(self, *, key=None, retained_roots=None):
        from demiflow.execution.contracts.record_codec import codec_workspace_scope
        if retained_roots is not None and key is None:
            raise DataflowError('INVALID_CONTRACT', 'Saving roots require their original capture identity')
        with self._lock:
            if self._save_active or self._save_retained_by is not None:
                raise DataflowError('CAPACITY_PENDING', 'Original save resources have not exited')
            self._save_active = True
        try:
            with codec_workspace_scope(lambda peak, retained, maximum, *, native_basis: self.claim('save', peak, retained, maximum, native_basis=native_basis)):
                yield
        finally:
            pending = retained_roots is not None and retained_roots()
            with self._lock:
                self._save_active = False
                if pending:
                    self._save_retained_by = key
                else:
                    self._save_peak = 0
                    self._codec_basis['save'].clear()
                    self._generation += 1
            if not pending:
                self._wake('save')

    def can_save_capture(self, key):
        """An admitted group member may write beside its already held peers."""
        with self._lock:
            return key in self._capture and not self._save_active and self._save_retained_by is None

    def owns_save_roots(self, key):
        """Identify the one codec owner while other frozen captures coexist."""
        with self._lock:
            return self._save_retained_by == key

    def release_save_roots(self, key):
        """Return the original save peak only after its retained owners close."""
        with self._lock:
            if self._save_retained_by is None:
                return
            if self._save_active or self._save_retained_by != key:
                raise DataflowError('FENCED', 'Save cleanup differs from its original capture')
            self._save_peak = 0
            self._codec_basis['save'].clear()
            self._save_retained_by = None
            self._generation += 1
        self._wake('save')

    def release_business_roots(self):
        """Physical close calls this only after all business/save owners exit."""
        with self._lock:
            if self._business_depth or self._save_active or self._save_retained_by is not None:
                raise DataflowError('FENCED', 'Codec scopes still own original physical roots')
            self._codec_basis['business'].clear()
            self._business_failed = False
            self._business = self._business_peak = 0
            self._generation += 1
        self._wake('business')


def original_growth_peak(function, args, retained):
    """14's explicit replacement credit names the old base IN this peak.

    Its complete snapshot owns that base now. Remove only this declared copy
    from the integer growth proposal, never from unrelated business holdings
    and never by subtracting native facts from an old retained total.
    """
    if retained >= 0:
        return args, retained
    from demiflow.execution.contracts.record_codec import admit_workspace
    if (function is not admit_workspace or not args or type(args[0]) is not int
            or type(retained) is not int or not 0 <= -retained <= args[0]):
        raise DataflowError('INVALID_CONTRACT', 'Replacement credit needs its explicit original growth peak')
    return (args[0] + retained, *args[1:]), 0
