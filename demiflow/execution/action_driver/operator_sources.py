"""Rotate independent source grants through the original 03/07 run owners."""
from ..contracts.dataflow import thaw_json
from ..contracts.dataflow_errors import DataflowError
from ..contracts.execution_shares import ShareWait, encode_source_window_grant
from ..contracts.operator_source import SCHEMA, decode_operator_source_credits


def source_credits(driver, endpoint, *, source_count, resend):
    """Return current/new original grants, without a cut or another allocator.

    Only the original driver loop mutates its existing source-window table.
    13 freezes use in 07 independently; observations neither release capacity
    nor replace the exact lease reply if a prior send is uncertain.
    """
    authority = driver._source_window_authority()
    prefix = driver._source_window_binding(endpoint)
    work = driver._works[prefix[3]]
    splits = {split.split_id: split for split in driver._physical.splits}
    capacity = authority.source_window_capacity
    # Keep a next-generation share where capacity permits it. This is an
    # admission quantum, not a capture trigger or an output/state size guess.
    count = max(1, 2 * source_count)
    rows = min(driver._bounds.max_output_rows, max(1, capacity['rows'] // count))
    minimum = min(driver._bounds.max_row_bytes, capacity['bytes'])
    size = min(capacity['bytes'], max(minimum, min(rows * driver._bounds.max_row_bytes,
                                                capacity['bytes'] // count)))
    values = []
    for split_id in work.source_split_ids:
        split = splits[split_id]
        binding = (*prefix, split.source_id, split_id)
        state = authority.source_window_state(binding)
        if state['reading_finished']:
            continue
        current = driver._source_windows.get(binding)
        grant = state['grant']
        if grant is None or state['stopped']:
            operation = state['sequence'] + int(grant is not None or state['sequence'] == 0)
            # An earlier wait preserves its exact requested payload even when
            # another work starts or finishes before this retry.
            same = current is not None and current['operation'] == operation
            proposed = dict(operation=operation, rows=current['rows'] if same else rows,
                bytes=current['bytes'] if same else size, grant=None, sealed=False,
                acknowledged=state['acknowledged'], grants={}, sent=False)
            driver._control_residency.reserve_retained((binding, proposed))
            driver._source_windows[binding] = current = proposed
            grant = authority.lease_source_window(binding, operation_id=operation,
                desired_rows=proposed['rows'], desired_bytes=proposed['bytes'])
            if type(grant) is ShareWait:
                continue
        elif not resend and current is not None and current['grant'] == grant and current['sent']:
            continue
        if current is None:
            raise DataflowError('FENCED', 'Source grant has no original driver send owner')
        driver._control_residency.reserve_retained((binding, grant))
        current['grant'] = grant
        # A source may finish before another driver observation. Old grant
        # facts live only in 07 and immutable source state, never a new history.
        current['grants'] = {grant.grant_id: grant}
        values.append(dict(occurrence_id=split.source_id, split_id=split_id,
                           grant=encode_source_window_grant(grant, bounds=driver._bounds)))
    return thaw_json(decode_operator_source_credits(dict(schema=SCHEMA, units=values), bounds=driver._bounds))


def acknowledge_credit_send(driver, endpoint, value):
    """Remember successful original command enqueue; return no source credit."""
    if value is None:
        return
    prefix = driver._source_window_binding(endpoint)
    for item in decode_operator_source_credits(value, bounds=driver._bounds)['units']:
        binding = (*prefix, item['occurrence_id'], item['split_id'])
        current = driver._source_windows[binding]
        if current['grant'].grant_id != item['grant']['grant_id']:
            raise DataflowError('FENCED', 'Source command enqueue changed its original grant')
        current['sent'] = True


def resume_quiet_source(driver, endpoint, *, payload, work):
    """Reuse a live source body only while its original output window permits.

    The current-generation idle has already passed 13's quiet-head check.
    Its hint grants nothing: 07 may still return ShareWait, in which case the
    existing physical phase handoff proceeds. No extra request is introduced.
    """
    if not payload.get('source_can_advance', False):
        return
    if not work.source_split_ids:
        raise DataflowError('FENCED', 'Source-free work cannot request continued source credit')
    if (driver._durable_residency is None or driver._stopping or driver._cancelled
            or driver._publication_stopping or driver._storage_pause_round is not None
            or driver._state != 'running'):
        return
    workers = driver._current_work_endpoints()
    finished = driver._completed_allocations(workers)
    sources = {key: value for key, value in workers.items() if driver._has_source_work(value)
               and key not in finished and key not in driver._source_done}
    allocation = endpoint.worker_identity[0]
    if allocation not in sources:
        return
    count = sum(len(driver._works[value.logical_worker_identity[1][0]].source_split_ids)
                for value in sources.values())
    credit = source_credits(driver, endpoint, source_count=count, resend=True)
    if credit['units']:
        driver._resume_endpoint(endpoint, publishing=driver._publication_future is not None,
                                source_credit=credit)
        driver._idle.discard(allocation)
        driver._operator_parks.pop(allocation, None)
        driver._operator_finishing.pop(allocation, None)
