"""Bounded consumption of 15's original lifetime child coverage, never inferred zero."""
from collections.abc import Mapping
from dataclasses import replace
from demiflow.resources.contracts import ResourceError
from demiflow.execution.contracts.record_codec import admit_workspace
from demiflow.execution.contracts.control_memory import json_memory


def validate_page(page, allocation, *, bounds, limit, run_id):
    if (not isinstance(page,Mapping) or page.keys()!={'members','next_cursor','total_count','coverage'}
            or page['coverage'] not in ('complete_v3','legacy_unknown')
            or type(page['total_count']) is not int or not 0<=page['total_count']<2**63
            or type(page['members']) is not tuple or len(page['members'])>limit):
        raise ResourceError('ARTIFACT_MISMATCH','Original child page has invalid coverage or count')
    for member in page['members']:
        if (not isinstance(member,Mapping) or member.get('run_id')!=run_id
                or member.get('scope_id')!=allocation['scope_id']
                or member.get('allocation_id')!=allocation['allocation_id']
                or allocation['document']['boot_id'] is not None and member.get('boot_id')!=allocation['document']['boot_id']
                or member.get('state') not in ('intent','born','retired')):
            raise ResourceError('ARTIFACT_MISMATCH','Original child member differs from allocation ownership')
    if bool(page['members'])!=(page['next_cursor'] is not None):
        raise ResourceError('ARTIFACT_MISMATCH','Child inventory requires an explicit empty terminal page')


def inventory(state, scope_id, allocation_id, *, bounds):
    if not hasattr(state.journal,'request_child_process_page'):
        # An older journal implementation cannot prove v3 coverage. It still
        # requires the whole original unit; this is never a zero-child grant.
        return dict(coverage='legacy_unknown',total_count=None)
    cursor=None
    expected=None
    seen=set()
    retained=0
    while True:
        available=bounds.max_resident_bytes-retained
        admit_workspace(retained+1,bounds)
        page=state.child_process_page(scope_id,allocation_id,after=cursor,limit=32,
            bounds=replace(bounds,max_resident_bytes=available))
        pair=(page['coverage'],page['total_count'])
        if expected is None:
            expected=pair
            # Duplicate detection is real retained metadata, not a free set.
            retained=8192+1536*pair[1]
        admit_workspace(retained+json_memory(page,maximum=bounds.max_resident_bytes),bounds)
        if pair!=expected:
            raise ResourceError('FENCED','Child inventory changed its original complete count')
        for member in page['members']:
            key=member['intent_id']
            if key in seen or len(seen)>=pair[1]:
                raise ResourceError('ARTIFACT_MISMATCH','Original child inventory repeats or exceeds its complete count')
            seen.add(key)
        next_cursor=page['next_cursor']
        if next_cursor is None:
            if len(seen)!=pair[1]:
                raise ResourceError('ARTIFACT_MISMATCH','Original child inventory is missing recorded members')
            return dict(coverage=pair[0],total_count=pair[1])
        if next_cursor==cursor:
            raise ResourceError('ARTIFACT_MISMATCH','Original child inventory cursor did not advance')
        cursor=next_cursor
        page=None
        member=None
