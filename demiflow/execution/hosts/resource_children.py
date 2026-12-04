"""Bounded original child pages and their canonical complete inventory digest."""
import hashlib
import time
from collections.abc import Mapping
from demiflow.resources.contracts import ResourceError
from demiflow.execution.contracts.record_codec import admit_workspace
from demiflow.execution.contracts.control_memory import json_memory


def validate_page(page, allocation, *, bounds, limit, run_id, after=None):
    from demiflow.resources.contracts import validate_child_process_page
    if (isinstance(page, Mapping) and isinstance(after, Mapping)
            and any(page.get(k) != after.get(k) for k in ('inventory_revision','total_count','coverage'))):
        raise ResourceError('OUTCOME_UNKNOWN', 'Original child inventory changed during pagination', retriable=True)
    page = validate_child_process_page(page, allocation_id=allocation['allocation_id'],
                                      after=after, bounds=bounds, limit=limit)
    for member in page['members']:
        owner = member['owner']
        if (owner['run_id'] != run_id or owner['scope_id'] != allocation['scope_id']
                or owner['allocation_id'] != allocation['allocation_id']
                or allocation['document']['boot_id'] is not None
                   and owner['boot_id'] != allocation['document']['boot_id']):
            raise ResourceError('ARTIFACT_MISMATCH', 'Original child differs from allocation ownership')
    return page


def inventory(state, scope_id, allocation_id, *, bounds, deadline=None):
    from demiflow.resources.recovery_workspace import admit_retained
    if hasattr(state.journal, 'request_child_process_page'):
        # Only the closed owner/cursor/digest survives any one page.
        admit_retained(16384)
    while True:
        try:
            return _inventory_once(state, scope_id, allocation_id, bounds=bounds, deadline=deadline)
        except ResourceError as error:
            if not error.retriable or deadline is None:
                raise
            if time.monotonic() >= deadline:
                raise ResourceError('CLEANUP_UNCONFIRMED', 'Original child census exceeded recovery deadline') from error


def _inventory_once(state, scope_id, allocation_id, *, bounds, deadline):
    """Hash canonical member bytes in original order, retaining only one page.

    16 validates exclusive cursors/order/count/revision. A complete last page
    ends at next_cursor=None; inventing an extra empty page changes that API.
    The digest equals 15's same-snapshot canonical JSON array digest.
    """
    if not hasattr(state.journal, 'request_child_process_page'):
        return dict(coverage='legacy_unknown', total_count=None,
                    inventory_revision=None, member_digest=None, owner=None)
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.recovery_contract import document
    from demiflow.resources.recovery_workspace import reader_phase, reader_bounds
    cursor = expected = original_owner = None
    count = 0
    digest = hashlib.sha256(b'[')
    while True:
        if deadline is not None and time.monotonic() >= deadline:
            raise ResourceError('CLEANUP_UNCONFIRMED', 'Original child census exceeded recovery deadline')
        with reader_phase(bounds) as page_bounds:
            page = state.child_process_page(scope_id, allocation_id, after=cursor, limit=1, bounds=page_bounds)
            pair = (page['coverage'], page['total_count'], page['inventory_revision'])
            if expected is None:
                expected = pair
            if pair != expected:
                raise ResourceError('FENCED', 'Original child inventory changed its complete count or revision')
            admit_workspace(8192+8*json_memory(page, maximum=bounds.max_resident_bytes), reader_bounds(page_bounds))
            for member in page['members']:
                if original_owner is None:
                    original_owner = member['owner']
                elif member['owner'] != original_owner:
                    raise ResourceError('FENCED', 'Child census mixes original physical owners')
                if count:
                    digest.update(b',')
                digest.update(document(thaw_json(member), maximum=bounds.max_control_bytes))
                count += 1
            next_cursor = page['next_cursor']
            if next_cursor is None:
                if count != pair[1]:
                    raise ResourceError('ARTIFACT_MISMATCH', 'Original child inventory omitted members')
                digest.update(b']')
                result = dict(coverage=pair[0], total_count=count, inventory_revision=pair[2],
                              member_digest=digest.hexdigest(), owner=original_owner)
                page = member = None
                return result
            if next_cursor == cursor:
                raise ResourceError('ARTIFACT_MISMATCH', 'Original child inventory cursor did not advance')
            cursor = next_cursor
            page = member = None
