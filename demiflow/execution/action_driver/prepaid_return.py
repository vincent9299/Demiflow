"""Suballocate one work's existing completion hold for its required returns."""
from ..contracts.dataflow_errors import DataflowError
from ..contracts.control_memory import owned_control_memory


class PrepaidReturn:
    """A local lifetime view, never another account or a release of its parent.

    15 can retain this same view through asynchronous handling and its real
    reply acknowledgement. All siblings and the pending completion coexist
    inside the original 07 hold. Full completion decoding is mutually exclusive
    with these loans, enforced by DriverControlResidency before dispatch.
    """
    def __init__(self, owner, event, item, size):
        self.owner, self.event, self.item = owner, event, item
        self._budget, self.lane = owner.budget, 'completion'
        self.key = ('prepaid-return', event.work_id, event.operation_id)
        self.size, self.claimed, self._released = size, False, False

    @property
    def released(self):
        return self._released

    def grow(self, amount):
        if type(amount) is not int or not 0 <= amount < 2**63:
            raise DataflowError('INVALID_CONTRACT', 'Return growth must be nonnegative int63')
        with self.owner._completion_lock:
            if self.released or self.item['hold'].released:
                raise DataflowError('FENCED', 'Return lost its original completion hold')
            if amount > return_room(self.owner, self.item):
                return False
            self.size += amount
            return True

    def shrink_to(self, size):
        with self.owner._completion_lock:
            if self.released or type(size) is not int or not 0 <= size <= self.size:
                raise DataflowError('FENCED', 'Invalid original return shrink')
            self.size = size

    def release(self):
        with self.owner._completion_lock:
            if self.released:
                return
            self._released = True
            self.owner._prepaid_returns.pop(id(self.event), None)
            # The original DTO must no longer be retained by this loan either.
            self.event = None


def return_room(owner, item):
    """Remaining bytes under the still-live parent; caller holds its lock."""
    key = item['work'].work_id
    if key in owner._completion_events:
        return 0
    pending = owner.execution._pending_completions.get(key)
    resident = (0 if pending is None else owned_control_memory(
        pending['completion'], maximum=item['peak']))
    loans = sum(loan.size for loan in owner._prepaid_returns.values() if loan.item is item)
    return max(0, item['hold'].size - resident - loans)
