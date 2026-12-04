"""Local lifetime bookkeeping for14's original resident projection.

The original account remains the only admission authority. Cached projections
are immutable, and an externally retained old projection remains a real pin.
No durable ownership, resource grant or second physical memory account is made.
"""
from functools import wraps
import weakref
import threading

from ..contracts.dataflow_errors import DataflowError
from ..contracts.record_codec import admit_workspace


def _resident_mutation(method):
    """Publish one complete revision after a possibly nested storage mutation."""
    @wraps(method)
    def wrapped(self, *args, **kwargs):
        projection = self._resident_projection
        if projection is None:  # A not-yet-exposed frozen value has no bound projection.
            return method(self, *args, **kwargs)
        with projection.lock:
            projection.depth += 1
            failure = None
            try:
                return method(self, *args, **kwargs)
            except BaseException as exc:
                failure = exc
                raise
            finally:
                projection.depth -= 1
                if not projection.depth:
                    try:
                        projection.changed()
                    except BaseException as cleanup:
                        if failure is None:
                            raise
                        failure.add_note('Resident projection also failed: ' + str(cleanup))
    return wrapped


def _locked(method):
    @wraps(method)
    def invoke(self, *args, **kwargs):
        with self.lock:
            return method(self, *args, **kwargs)
    return invoke


class _ResidentProjection:
    """Combine one owner's ordinary resident bytes and original native pins."""
    def __init__(self, owner, bounds, values):
        self.owner, self.bounds, self.values = owner, bounds, values
        self.lock = threading.RLock()
        self.account = self.wakeup = None
        self.revision = 0
        self.depth = 0
        self._cache = None
        self._signature = values()
        self._retired = {}
        self._busy = False
        self._reservation = False

    @staticmethod
    def _metadata(holdings):
        # Snapshot, reference tuples, weak lifetime registration and span
        # descriptors only. The Arrow body/layout is represented by facts.
        return 512 + sum(512 + 64 * len(f.parent_spans) for _, f in holdings)

    def _parts(self, *, extra=0, additions=(), include_cache=False):
        holdings, ordinary = self.values()
        values = dict(holdings)
        ordinary += extra
        for _, (_, pins, charge) in self._retired.items():
            ordinary += charge
            values.update(pins)
        if include_cache and self._cache is not None:
            values.update(self._cache.holdings)
            ordinary += self._metadata(self._cache.holdings)
        values.update(additions)
        holdings = tuple(sorted(values.items()))
        ordinary += self._metadata(holdings)
        if type(ordinary) is not int or not 0 <= ordinary < 2**63:
            raise DataflowError('BUDGET_EXCEEDED', 'Resident projection exceeds int63')
        # The fixed descriptor count is bounded before allocating a snapshot.
        if len(holdings) > min(self.bounds.max_nodes, self.bounds.max_pending_events):
            raise DataflowError('BUDGET_EXCEEDED', 'Resident pins exceed original structural bounds')
        # The original complete owner callback already charges its resident
        # bytes. A codec scope only gets the new temporary projection work;
        # passing ordinary again would double-charge that same residual.
        query = self._metadata(holdings) + 2 * max((facts.layout_bytes for _, facts in holdings), default=0)
        if ordinary + query > self.bounds.max_resident_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Resident projection exceeds original local window')
        admit_workspace(query + (ordinary if self.account is None else 0), self.bounds)
        return holdings, ordinary

    def _snapshot(self, holdings, ordinary, revision):
        from ..contracts.buffer_layout import NativeHoldingSnapshot
        return NativeHoldingSnapshot(revision, holdings, non_native_retained_bytes=ordinary)

    def _retire(self):
        old = self._cache
        if old is None:
            return
        key = id(old)
        self._retired[key] = (weakref.ref(old), old.holdings, self._metadata(old.holdings))
        #16's local immutable snapshot must support weak references: only the
        # actual last external pin can establish release of this older view.
        weakref.finalize(old, self._released, key)
        self._cache = None

    @_locked
    def _released(self, key):
        self._retired.pop(key, None)
        if self._busy:
            return
        try:
            self.changed(force=True)
        except BaseException:
            # Callback outcome is unknown. Keep the last delivered charge in
            # the original account; a later sample retries the observation.
            self._signature = None
        finally:
            if self.wakeup is not None:
                try:
                    self.wakeup()
                except BaseException:
                    self._signature = None

    @_locked
    def bind(self, account):
        if not callable(account):
            raise DataflowError('INVALID_CONTRACT', 'Resident account must be callable')
        sample = self.sample()
        account(self.owner, sample)
        self.account = account

    @_locked
    def admit(self, *, extra=0, additions=()):
        """Propose all concurrent old/new pins before any owner mutation."""
        if self.account is None:
            return
        holdings, ordinary = self._parts(extra=extra, additions=additions, include_cache=True)
        if self._reservation and self._cache is not None:
            # A nested mutation must not return an outer operation's admitted
            # future ordinary growth before that operation has installed it.
            ordinary = max(ordinary, self._cache.non_native_retained_bytes)
        proposal = self._snapshot(holdings, ordinary, self.revision + 1)
        self.account(self.owner, proposal)  # Rejection leaves revision/cache/state intact.
        self._busy = True
        try:
            self._retire()
            self.revision += 1
            self._cache = proposal
            self._reservation = True
        finally:
            self._busy = False

    @_locked
    def changed(self, *, force=False):
        if self._busy or self.depth:
            return
        # Unobserved objects need no snapshot allocation. Their first sample
        # still measures all current ordinary metadata, regardless of native IO.
        signature = self.values()
        if self._cache is None and self.account is None and not self._retired:
            if force or signature != self._signature:
                self.revision += 1
                self._signature = signature
            return
        if not force and not self._reservation and signature == self._signature:
            return
        self._busy = True
        try:
            self._retire()
            holdings, ordinary = self._parts()
            self.revision += 1
            self._cache = self._snapshot(holdings, ordinary, self.revision)
            self._signature = signature
            self._reservation = False
            if self.account is not None:
                self.account(self.owner, self._cache)
        finally:
            self._busy = False
        if self.wakeup is not None:
            self.wakeup()

    @_locked
    def sample(self):
        if self._cache is None:
            holdings, ordinary = self._parts()
            self._cache = self._snapshot(holdings, ordinary, self.revision)
            self._signature = self.values()
        else:
            self.changed()
        return self._cache
