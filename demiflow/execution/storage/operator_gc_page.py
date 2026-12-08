"""Bounded original GC phases while the same actual object leases stay held."""
from contextlib import ExitStack

from ..contracts.dataflow_errors import DataflowError
from . import gc
from .lease import object_lease_proof


def _blocked(result, error):
    result['blocked'] = result['blocked'] or str(error)


def collect_new_page(journal, fence, items, *, files, deadline, result,
                     metadata_holding, settle_removed):
    """Return attempted rows; zero retains the original scalar collector.

    This page creates no authority. Every object owns its original file slots,
    actual EX and admitted metadata until all durable phases finish or fail.
    A full original allowance flushes the smaller page before trying more.
    """
    if metadata_holding is None or not items:
        return 0
    if len(items) > 8:
        raise DataflowError('INVALID_CONTRACT', 'Original GC object page exceeds eight entries')
    with ExitStack() as held:
        try:
            # Include transient phase tuples/lists and ExitStack bookkeeping.
            held.enter_context(metadata_holding((), extra_bytes=8192))
        except DataflowError as error:
            if error.code == 'BUDGET_EXCEEDED':
                return 0
            raise
        entries, consumed, extent = [], 0, 0
        for item in items:
            if item['store_id'] != items[0]['store_id']:
                break  # Never close a previous store's domain with held EXs.
            # Large bodies keep the scalar path: do not extend other objects'
            # EX lifetimes across a page of expensive checksum reads.
            if item['bytes'] > (1 << 20) - extent:
                break
            gc._check_time(deadline)
            owned = ExitStack()
            try:
                binding, host = owned.enter_context(files(item))
                target = journal.directory / '.dataflow-store' / item['store_id'] / 'objects' / item['digest']
                lease = owned.enter_context(gc._chunk_object(journal, item, path=target, binding=binding))
                proof = object_lease_proof(lease, binding=binding, creator_host=host)
                physical = dict(item, device=lease.inode[0], inode=lease.inode[1],
                                status='prepared', physical_proof=proof)
                # Charge the proof plus retained lease/path/context shells.
                owned.enter_context(metadata_holding(physical, extra_bytes=8192))
                gc._verify_file(target, physical, deadline=deadline, object_lease=lease)
            except DataflowError as error:
                owned.close()
                if error.code == 'BUDGET_EXCEEDED':
                    break  # Do not consume this row; flush, then retry it.
                _blocked(result, error)
            except Exception as error:
                owned.close()
                _blocked(result, error)
            except BaseException:
                owned.close()
                raise
            else:
                held.enter_context(owned)
                entries.append((physical, lease))
            consumed += 1
            extent += item['bytes']
            result['next_cursor'] = (item['store_id'], item['digest'])
        if not entries:
            return consumed

        prepared = []
        try:
            gc._check_time(deadline)
            ids = journal.prepare_operator_gc_page(fence, tuple(
                (item['store_id'], item['digest'], item['bytes'], item['charge_id'],
                 lease.inode, item['physical_proof']) for item, lease in entries))
        except Exception as error:
            # Atomic rollback or lost reply leaves each original operation
            # retryable. A bad object must not stop other provable entries.
            _blocked(result, error)
            for item, lease in entries:
                gc._check_time(deadline)
                try:
                    item['gc_id'] = journal.prepare_dataflow_gc(fence,
                        store_id=item['store_id'], digest=item['digest'], size=item['bytes'],
                        charge_id=item['charge_id'], inode=lease.inode,
                        mode='operator_object', physical_proof=item['physical_proof'])
                except Exception as failure:
                    _blocked(result, failure)
                else:
                    prepared.append((item, lease))
        else:
            for (item, lease), gc_id in zip(entries, ids):
                item['gc_id'] = gc_id
                prepared.append((item, lease))

        quarantines = []
        for item, lease in prepared:
            try:
                gc._fault('after_prepare')
                gc._quarantine_physical(journal, item, deadline=deadline, object_lease=lease)
            except Exception as error:
                _blocked(result, error)
            else:
                quarantines.append((item, lease))
        if not quarantines:
            return consumed
        ready = []
        try:
            gc._check_time(deadline)
            journal.confirm_operator_gc_quarantine_page(fence, tuple(
                (item['gc_id'], item['physical_proof']) for item, _ in quarantines))
        except Exception as error:
            _blocked(result, error)
            for item, lease in quarantines:
                gc._check_time(deadline)
                try:
                    journal.confirm_dataflow_gc_quarantine(fence, item['gc_id'],
                                                           physical_proof=item['physical_proof'])
                except Exception as failure:
                    _blocked(result, failure)
                else:
                    ready.append((item, lease))
        else:
            ready = quarantines
        for item, lease in ready:
            try:
                gc._fault('after_quarantine')
                released = gc._remove_quarantined(journal, fence, item, deadline=deadline,
                    object_lease=lease, physical_proof=item['physical_proof'], settle_removed=settle_removed)
                if released is not None:
                    result['bytes'] += released
                    result['removed'] += 1
            except Exception as error:
                _blocked(result, error)
        return consumed
