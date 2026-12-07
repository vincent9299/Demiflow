"""Bounded operator-purpose pages through the original physical object GC."""
from contextlib import contextmanager, ExitStack
import math

from ..contracts.dataflow_errors import DataflowError


def collect_retired_operator_material(action, *, bounds, max_objects=8, cursor=('', ''), deadline=None):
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
    domain = domain_store = None

    @contextmanager
    def files(item):
        nonlocal domain, domain_store
        if domain_store != item['store_id']:
            # One bounded page can reuse its original live root observation.
            # Every object still holds its own EX and every SQL transaction
            # rechecks the original domain fact. At most one store is open.
            page.close()
            domain = domain_store = None
            domain = page.enter_context(collector_domain(journal, store_id=item['store_id'], bounds=bounds,
                deadline=deadline, action_id=action.action_id))
            domain_store = item['store_id']
        view, binding, host = domain
        with view.file_slots(3):
            yield binding, host

    try:
        scanned = 0
        for item in journal.dataflow_gc_intents(limit=max_objects, mode='operator_object', action_id=action.action_id):
            _check_time(deadline)
            scanned += 1
            try:
                with files(item) as (binding, host):
                    result['bytes'] += _reconcile_chunk(journal, fence, item, binding=binding,
                        collector_host=host, deadline=deadline)
                    result['removed'] += 1
            except Exception as error:
                result['blocked'] = result['blocked'] or str(error)
        if scanned < max_objects:
            rows = gc_object_page(journal, after=cursor, mode='operator_object', action_id=action.action_id)
            if not rows:
                result['next_cursor'] = ('', '')
            for item in rows[:max_objects - scanned]:
                _check_time(deadline)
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
                            result['bytes'] += _reconcile_chunk(journal, fence, physical, binding=binding,
                                collector_host=host, deadline=deadline, object_lease=lease)
                            result['removed'] += 1
                except Exception as error:
                    result['blocked'] = result['blocked'] or str(error)
    except Exception as error:
        result['blocked'] = result['blocked'] or str(error)
    finally:
        try:
            page.close()
        except Exception as error:
            result['blocked'] = result['blocked'] or str(error)
    return result
