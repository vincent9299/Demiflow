"""Bounded operator-purpose pages through the original physical object GC."""
from contextlib import contextmanager, ExitStack
import math

from ..contracts.dataflow_errors import DataflowError


class _RefundPage:
    """Bounded removed-object receipts borrowed from the existing operation room."""

    def __init__(self, journal, fence, deadline, result, metadata_holding):
        self.journal, self.fence, self.deadline = journal, fence, deadline
        self.result, self.metadata_holding = result, metadata_holding
        self.pending, self.held = [], ExitStack()
        # Account the page/stack shells and the old/new queues coexisting at
        # flush. This borrows original room; rejection keeps scalar settlement.
        self.base = metadata_holding((), extra_bytes=4096)
        self.base.__enter__()

    def _one(self, gc_id, proof):
        from .gc import _check_time, _fault
        _check_time(self.deadline)
        released = self.journal.finish_dataflow_gc(self.fence, gc_id, physical_proof=proof)
        _fault('after_refund')
        return released

    def offer(self, gc_id, proof):
        entry = (gc_id, proof)
        for retry in (False, True):
            try:
                # Charge each context/queue slot beside the actual proof.
                self.held.enter_context(self.metadata_holding(entry, extra_bytes=1024))
                break
            except DataflowError as error:
                if error.code != 'BUDGET_EXCEEDED':
                    raise
                if retry:
                    return self._one(gc_id, proof)
                self.flush()
        self.pending.append(entry)
        if len(self.pending) == 8:
            self.flush()
        return None  # Only flush accounts for an actual committed refund.

    def flush(self):
        from .gc import _check_time, _fault
        if not self.pending:
            return
        pending, held = self.pending, self.held
        self.pending, self.held = [], ExitStack()
        try:
            _check_time(self.deadline)
            try:
                amounts = self.journal.finish_dataflow_gc_page(self.fence, tuple(pending))
            except Exception as error:
                # An atomic page failure leaves the same durable quarantines.
                # Preserve the original per-object progress for other entries.
                self.result['blocked'] = self.result['blocked'] or str(error)
                for gc_id, proof in pending:
                    try:
                        amount = self._one(gc_id, proof)
                        self.result['bytes'] += amount
                        self.result['removed'] += 1
                    except Exception as failure:
                        self.result['blocked'] = self.result['blocked'] or str(failure)
            else:
                for amount in amounts:
                    try:
                        _fault('after_refund')
                        self.result['bytes'] += amount
                        self.result['removed'] += 1
                    except Exception as failure:
                        self.result['blocked'] = self.result['blocked'] or str(failure)
        finally:
            held.close()

    def close(self):
        try:
            self.flush()
        finally:
            try:
                self.held.close()
            finally:
                self.base.__exit__(None, None, None)


def collect_retired_operator_material(action, *, bounds, max_objects=8, cursor=('', ''), deadline=None,
                                     metadata_holding=None, store=None):
    """Delete only unowned material from positively retired original writers.

    Use the existing root SH/object EX descriptors, quarantine/finish receipts
    and original staging charge. A live reader, candidate, selected head or
    output hold blocks its object. No Worker pause or capture is requested.
    The returned cursor is only a bounded scan hint, never deletion authority.
    """
    if (type(max_objects) is not int or not 1 <= max_objects <= 64
            or type(cursor) is not tuple or len(cursor) != 2
            or any(type(value) is not str for value in cursor)
            or len(cursor[0]) > 128 or len(cursor[1]) > 64
            or metadata_holding is not None and not callable(metadata_holding)
            or deadline is not None and (type(deadline) not in (float, int) or not math.isfinite(deadline))):
        raise DataflowError('INVALID_CONTRACT', 'Operator collection requires its bounded original page')
    from .gc import (_maintenance_deadline, _insufficient_time, _check_time,
                     _chunk_object, _verify_file, _reconcile_chunk, _fault)
    from .lease import collector_domain, object_lease_proof
    from ..journal.run_reader import gc_object_page
    journal, fence = action.context.journal, action.context.fence
    maintenance = _maintenance_deadline(action.context, bounds)
    result = dict(removed=0, bytes=0, blocked=None, next_cursor=cursor)
    if maintenance is None:
        result['blocked'] = _insufficient_time()['blocked']
        return result
    deadline = maintenance if deadline is None else min(deadline, maintenance)

    page = ExitStack()
    refunds = settle_removed = None
    domain = domain_store = None

    @contextmanager
    def files(item):
        nonlocal domain, domain_store
        if domain_store != item['store_id']:
            # One bounded page can reuse its original live root observation.
            # Every object still holds its own EX and every SQL transaction
            # rechecks the original domain fact. At most one store is open.
            if refunds is not None:
                refunds.flush()
            page.close()
            domain = domain_store = None
            domain = page.enter_context(collector_domain(journal, store_id=item['store_id'], bounds=bounds,
                deadline=deadline, action_id=action.action_id))
            domain_store = item['store_id']
        view, binding, host = domain
        with view.file_slots(3):
            yield binding, host

    try:
        if metadata_holding is not None:
            try:
                refunds = _RefundPage(journal, fence, deadline, result, metadata_holding)
                settle_removed = refunds.offer
            except DataflowError as error:
                if error.code != 'BUDGET_EXCEEDED':
                    raise
        scanned = 0
        for item in journal.dataflow_gc_intents(limit=max_objects, mode='operator_object', action_id=action.action_id):
            _check_time(deadline)
            scanned += 1
            try:
                with files(item) as (binding, host):
                    released = _reconcile_chunk(journal, fence, item, binding=binding,
                        collector_host=host, deadline=deadline, settle_removed=settle_removed)
                    if released is not None:
                        result['bytes'] += released
                        result['removed'] += 1
            except Exception as error:
                result['blocked'] = result['blocked'] or str(error)
        if scanned < max_objects:
            # The action has already checked this store against its original
            # declaration. Absence only excludes new candidates. Pending
            # intents above and other stores always use the full live proof.
            excluded = store.store_id if store is not None and store.reclamation_binding is None else None
            if excluded is not None:
                result['blocked'] = result['blocked'] or 'Collector lacks an original reclamation binding'
            rows = gc_object_page(journal, after=cursor, mode='operator_object', action_id=action.action_id,
                                  limit=max_objects - scanned, exclude_store=excluded)
            if not rows:
                result['next_cursor'] = ('', '')
            offset = 0
            from .operator_gc_page import collect_new_page
            while offset < len(rows):
                _check_time(deadline)
                consumed = collect_new_page(journal, fence, rows[offset:offset + 8],
                    files=files, deadline=deadline, result=result,
                    metadata_holding=metadata_holding, settle_removed=settle_removed)
                if consumed:
                    offset += consumed
                    continue
                item = rows[offset]
                offset += 1
                result['next_cursor'] = (item['store_id'], item['digest'])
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
                                charge_id=item['charge_id'], inode=lease.inode, mode='operator_object',
                                physical_proof=proof)
                            _fault('after_prepare')
                            released = _reconcile_chunk(journal, fence, physical, binding=binding,
                                collector_host=host, deadline=deadline, object_lease=lease,
                                settle_removed=settle_removed)
                            if released is not None:
                                result['bytes'] += released
                                result['removed'] += 1
                except Exception as error:
                    result['blocked'] = result['blocked'] or str(error)
    except Exception as error:
        result['blocked'] = result['blocked'] or str(error)
    finally:
        try:
            if refunds is not None:
                refunds.close()
        except Exception as error:
            result['blocked'] = result['blocked'] or str(error)
        finally:
            try:
                page.close()
            except Exception as error:
                result['blocked'] = result['blocked'] or str(error)
    return result
