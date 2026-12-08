"""Local subdivisions of the driver's existing control reservation.

These holds do not authorize execution, requests or publication. They account
for memory while the original owner still retains it. The capacities are fixed
before any optional diagnostic selection; diagnostics never borrow the control
or completion lanes. No object here is serialized or written to a journal.
"""
from threading import Condition, Lock
from types import MappingProxyType

from demiflow.execution.contracts.dataflow_errors import DataflowError


class ControlHold:
    """One original owner's retained bytes, released only by that owner."""

    def __init__(self, budget, key, lane, size):
        self._budget, self.key, self.lane, self.size = budget, key, lane, size
        self._released = False

    def release(self):
        """Return the same hold once, after its actual consumers are gone."""
        self._budget.release(self)

    @property
    def released(self):
        return self._released

    def grow(self, amount):
        """Keep additional actual decode/retained bytes on this same hold."""
        return self._budget.grow(self, amount)

    def shrink_to(self, size):
        """Keep measured resident bytes after this owner's temporaries die."""
        self._budget.shrink_to(self, size)


class ControlBudget:
    """A byte account inside one already reserved driver-control envelope.

    ``completion_bytes`` protects replies/returns from ordinary admission.
    ``optional_bytes`` is a fixed tail, including when diagnostics are off.
    The caller proves both subdivisions from the original control contract.
    Unknown demand is not represented by zero or by a current queue size.
    """

    def __init__(self, *, capacity_bytes, completion_bytes, optional_bytes=0, failure_bytes=0, ingress_bytes=0,
                 operation_bytes=0):
        values = (capacity_bytes, completion_bytes, optional_bytes, failure_bytes, ingress_bytes, operation_bytes)
        if (any(type(v) is not int or not 0 <= v < 2**63 for v in values)
                or not 0 < completion_bytes < capacity_bytes
                or completion_bytes + optional_bytes + failure_bytes + ingress_bytes + operation_bytes >= capacity_bytes):
            raise ValueError('Control lanes must fit the original reservation')
        self.capacity_bytes = capacity_bytes
        lanes = {'control': capacity_bytes - completion_bytes - optional_bytes - failure_bytes - ingress_bytes - operation_bytes,
                 'completion': completion_bytes, 'optional': optional_bytes}
        if failure_bytes:
            lanes['failure'] = failure_bytes
        if ingress_bytes:
            lanes['ingress'] = ingress_bytes
        if operation_bytes:
            lanes['operation'] = operation_bytes
        self.capacities = MappingProxyType(lanes)
        self._used = dict.fromkeys(self.capacities, 0)
        self._holds = {}
        self._lock = Lock()
        self._changed = Condition(self._lock)

    def acquire(self, key, size, *, lane='control'):
        """Admit a known peak or return None for ordinary byte backpressure.

        Repeating the same original identity returns its existing hold, except
        a serial operation whose body must first relinquish its workspace. A single
        indivisible object larger than its lane is a budget error, not an
        endlessly retried admission. This rule is independent of diagnostics.
        """
        if (type(key) is not tuple or not key or len(key) > 8
                or any(type(v) not in (str, int)
                       or type(v) is str and not 0 < len(v) <= 256
                       or type(v) is int and not 0 <= v < 2**63 for v in key)
                or type(size) is not int or not 0 < size < 2**63
                or lane not in self.capacities):
            raise ValueError('Control hold needs a finite original identity and byte demand')
        if size > self.capacities[lane]:
            raise DataflowError('BUDGET_EXCEEDED', 'Control object exceeds its original resident lane')
        with self._lock:
            previous = self._holds.get(key)
            if previous is not None:
                if (previous.lane, previous.size) != (lane, size):
                    raise DataflowError('FENCED', 'Original control hold changed its byte demand')
                return None if lane == 'operation' else previous
            if (lane in {'failure', 'operation'} and self._used[lane]
                    or self._used[lane] + size > self.capacities[lane]):
                return None
            hold = ControlHold(self, key, lane, size)
            self._holds[key] = hold
            self._used[lane] += size
            return hold

    def acquire_completions(self, demands):
        """Admit a ready cohort's original completion holds all or none.

        Partial admission can strand two actions holding each other's room
        while their memory consumers cannot start. These are the same work
        holds used by acquire, not another account or a scheduling authority.
        """
        if (type(demands) is not tuple or not demands
                or any(type(key) is not tuple or not key or len(key) > 8
                    or any(type(v) not in (str, int)
                        or type(v) is str and not 0 < len(v) <= 256
                        or type(v) is int and not 0 <= v < 2**63 for v in key)
                    or type(size) is not int or not 0 < size < 2**63
                    for key, size in demands)
                or len({key for key, _ in demands}) != len(demands)):
            raise ValueError('Completion cohort needs distinct finite original demands')
        if sum(size for _, size in demands) > self.capacities['completion']:
            raise DataflowError('BUDGET_EXCEEDED', 'Completion cohort exceeds its original resident lane')
        with self._lock:
            additional = 0
            for key, size in demands:
                previous = self._holds.get(key)
                if previous is not None:
                    if (previous.lane, previous.size) != ('completion', size):
                        raise DataflowError('FENCED', 'Original completion hold changed its byte demand')
                else:
                    additional += size
            if self._used['completion'] + additional > self.capacities['completion']:
                return None
            holds = []
            for key, size in demands:
                hold = self._holds.get(key)
                if hold is None:
                    hold = ControlHold(self, key, 'completion', size)
                    self._holds[key] = hold
                    self._used['completion'] += size
                holds.append(hold)
            return tuple(holds)

    def transfer(self, hold, *, lane, size, coexisting=()):
        """Move an existing receive hold to its actual retained consumer."""
        if (type(hold) is not ControlHold or hold._budget is not self
                or lane not in self.capacities or type(size) is not int or size <= 0):
            raise DataflowError('FENCED', 'Control transfer requires its original owner')
        with self._lock:
            if hold._released or self._holds.get(hold.key) is not hold:
                raise DataflowError('FENCED', 'Control transfer cannot revive a retired owner')
            size = max(size, hold.size)
            if size > self.capacities[lane]:
                raise DataflowError('BUDGET_EXCEEDED', 'Control transfer exceeds original resident room')
            if type(coexisting) is not tuple or any(
                    type(other) is not ControlHold or other._budget is not self
                    or other._released or self._holds.get(other.key) is not other
                    or other is hold for other in coexisting):
                raise DataflowError('FENCED', 'Control coexistence requires live original owners')
            # These original owners cannot exit before this consumer: current
            # FIFO state and the service's sealed declarations. All other holds
            # remain ordinary temporary pressure, including unacknowledged work.
            floor = sum(other.size for other in dict.fromkeys(coexisting) if other.lane == lane)
            if size + floor > self.capacities[lane]:
                raise DataflowError('BUDGET_EXCEEDED',
                    f'Control consumer and retained owners require {size + floor} bytes '
                    f'in original {lane} lane of {self.capacities[lane]} bytes')
            retained = self._used[lane] - (hold.size if lane == hold.lane else 0)
            if lane in {'failure', 'operation'} and retained or retained + size > self.capacities[lane]:
                return False
            self._used[hold.lane] -= hold.size
            hold.lane, hold.size = lane, size
            self._used[lane] += size
            self._changed.notify_all()
            return True

    def settle(self, retained, consumed, *, size):
        """Replace charged owner metadata using the already charged input copy.

        No new space is silently created: both old state and incoming copies
        were admitted before the handler. The pure owner measures which values
        it retained, then transfers that charge and drops consumed input bytes.
        """
        if (type(retained) is not ControlHold or type(consumed) is not ControlHold
                or retained._budget is not self or consumed._budget is not self
                or retained is consumed or type(size) is not int or size <= 0):
            raise DataflowError('FENCED', 'Control settlement requires the two original owners')
        with self._lock:
            if any(hold._released or self._holds.get(hold.key) is not hold for hold in (retained, consumed)):
                raise DataflowError('FENCED', 'Control settlement cannot revive retired metadata')
            if size > retained.size + consumed.size:
                raise DataflowError('BUDGET_EXCEEDED', 'Control handler exceeded its admitted input copies')
            total = self._used[retained.lane] - retained.size
            if consumed.lane == retained.lane:
                total -= consumed.size
            if total + size > self.capacities[retained.lane]:
                raise DataflowError('BUDGET_EXCEEDED', 'Retained control metadata exceeds its original lane')
            self._used[retained.lane] -= retained.size
            self._used[consumed.lane] -= consumed.size
            del self._holds[consumed.key]
            consumed._released = True
            retained.size = size
            self._used[retained.lane] += size
            self._changed.notify_all()

    def rebind(self, *, capacity_bytes, completion_bytes, optional_bytes, failure_bytes, ingress_bytes,
               operation_bytes=0):
        """Reuse this run's account between actions, preserving its optional owner."""
        replacement = ControlBudget(capacity_bytes=capacity_bytes, completion_bytes=completion_bytes,
            optional_bytes=optional_bytes, failure_bytes=failure_bytes, ingress_bytes=ingress_bytes,
            operation_bytes=operation_bytes)
        with self._lock:
            if (self.capacity_bytes == replacement.capacity_bytes
                    and self.capacities == replacement.capacities):
                # A second action may borrow the same exact run envelope.
                # This changes no lane, hold or available byte; its actual
                # admissions still compete in this one original account.
                return
            if any(value for lane, value in self._used.items() if lane != 'optional'):
                raise DataflowError('CAPACITY_PENDING', 'Previous control consumers have not actually retired')
            if self.capacities['optional'] != optional_bytes:
                raise DataflowError('FENCED', 'Original optional tail cannot change across actions')
            self.capacity_bytes, self.capacities = replacement.capacity_bytes, replacement.capacities
            self._used = {lane: self._used.get(lane, 0) for lane in self.capacities}

    def acquire_failure(self, key, size, *, stop):
        """One encoding/reply workspace, retained until its real delivery ACK.

        Only original service threads wait here. The completion lane never
        waits for this workspace, and no driver/control pump may call it.
        """
        while not stop.is_set():
            hold = self.acquire(key, size, lane='failure')
            if hold is not None:
                return hold
            self.wait_for_workspace('failure')
        return None

    def wait_for_workspace(self, lane, *, timeout=.05):
        """Wait for actual release of a serial lane; this grants no bytes.

        Check under the notification lock so a release between failed admission
        and waiting cannot be missed. The bounded timeout lets the original
        service caller recheck stop and lease expiry even if the owner stalls.
        """
        if lane not in {'operation', 'failure'} or lane not in self.capacities:
            raise ValueError('Only original serial workspaces may wait')
        with self._changed:
            return self._changed.wait_for(lambda: not self._used[lane], timeout)

    def release(self, hold):
        """Release an exact local hold; clearing a queue does not call this."""
        if type(hold) is not ControlHold or hold._budget is not self:
            raise DataflowError('FENCED', 'Control hold belongs to another reservation')
        with self._lock:
            if hold._released:
                return
            if self._holds.get(hold.key) is not hold:
                raise DataflowError('FENCED', 'Control hold is not the original owner')
            del self._holds[hold.key]
            self._used[hold.lane] -= hold.size
            hold._released = True
            self._changed.notify_all()

    def grow(self, hold, amount):
        """Admit additional coexistence before allocation, never a new grant."""
        if (type(hold) is not ControlHold or hold._budget is not self
                or type(amount) is not int or not 0 <= amount < 2**63):
            raise DataflowError('FENCED', 'Control growth requires its original owner')
        with self._lock:
            if hold._released or self._holds.get(hold.key) is not hold:
                raise DataflowError('FENCED', 'Retired control owner cannot grow')
            if hold.size + amount > self.capacities[hold.lane]:
                raise DataflowError('BUDGET_EXCEEDED', 'Control response exceeds its original resident lane')
            if self._used[hold.lane] + amount > self.capacities[hold.lane]:
                return False
            hold.size += amount
            self._used[hold.lane] += amount
            return True

    def usage(self):
        """Return current charged bytes, including completed but unread replies."""
        with self._lock:
            return dict(self._used)

    def shrink_to(self, hold, size):
        """Return only bytes the original owner has already stopped retaining.

        This cannot grow, transfer or revive a hold. The owner must measure
        actual retained allocations, including container capacity, and drop
        all temporary copies before shrinking its existing reservation.
        """
        if (type(hold) is not ControlHold or hold._budget is not self
                or type(size) is not int or size <= 0):
            raise DataflowError('FENCED', 'Control shrink requires its original owner')
        with self._lock:
            if hold._released or self._holds.get(hold.key) is not hold:
                raise DataflowError('FENCED', 'Retired control owner cannot shrink')
            if size > hold.size:
                raise DataflowError('FENCED', 'Control shrink cannot allocate new bytes')
            self._used[hold.lane] -= hold.size - size
            hold.size = size
            self._changed.notify_all()

    def available(self, lane='control'):
        with self._lock:
            return self.capacities[lane] - self._used[lane]
