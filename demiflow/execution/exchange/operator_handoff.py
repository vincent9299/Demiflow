"""Bounded same-process handoff; owners retain original zero-copy Records."""
from collections import deque

from ..contracts.dataflow_errors import DataflowError


class LocalOperatorHandoff:
    """Keep FIFO delivery slots for the original fused logical edges.

    ``owner`` is the Worker's existing retained Record holder, not serialized
    business data. Claiming a slot transfers that holder to the executing
    consumer; it is neither checkpoint confirmation nor durable consumption.
    The caller serializes queue mutation on the original business thread.
    """

    def __init__(self, edges, *, bounds, rows_per_edge=2):
        if (not isinstance(edges, (tuple, list)) or len(edges) > bounds.max_edges
                or type(rows_per_edge) is not int or not 1 <= rows_per_edge <= bounds.max_pending_events
                or len(edges) * rows_per_edge > bounds.max_pending_events
                or any(type(edge) is not str or not edge or len(edge) > 256 for edge in edges)
                or len(set(edges)) != len(edges)):
            raise DataflowError('BUDGET_EXCEEDED', 'Local operator handoff exceeds its sealed finite slots')
        self.rows_per_edge = rows_per_edge
        self.queues = {edge: deque() for edge in edges}
        self.closed = False

    def can_publish(self, edges):
        """Check all original fanout slots before advancing a producer."""
        if self.closed:
            return False
        for edge in edges:
            if edge not in self.queues:
                raise DataflowError('FENCED', 'Local handoff names an unbound logical edge')
            if len(self.queues[edge]) >= self.rows_per_edge:
                return False
        return True

    def offer(self, edge, owner):
        """Adopt one already retained holder in this edge's original FIFO."""
        if not self.can_publish((edge,)):
            raise DataflowError('CAPACITY_PENDING', 'Local operator handoff awaits consumer admission', retryable=True)
        if owner is None:
            raise DataflowError('INVALID_CONTRACT', 'Local delivery requires its original retained holder')
        self.queues[edge].append(owner)

    def claim(self, edge, owner):
        """Move the exact FIFO head to 09 before executing its consumer."""
        queue = self.queues.get(edge)
        if self.closed or not queue or queue[0] is not owner:
            raise DataflowError('FENCED', 'Local consumer overtook its original delivery')
        queue.popleft()
        return owner

    def close(self, release):
        """Retire each original holder only after its real close succeeds."""
        self.closed = True
        errors = []
        for queue in self.queues.values():
            while queue:
                try:
                    release(queue[0])
                except BaseException as error:
                    errors.append(error)
                    break
                queue.popleft()
        if len(errors) == 1:
            raise errors[0]
        if errors:
            raise BaseExceptionGroup('Local operator handoff cleanup remains pending', errors)
