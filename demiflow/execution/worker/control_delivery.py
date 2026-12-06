"""Pure fit query for an original data descriptor before physical publication.

The binding carries the driver's actual current control capacities. It grants
neither memory nor execution. Temporary lane occupancy remains driver-owned.
"""
from demiflow.execution.contracts.control_memory import (
    SMALL_REPLY_BYTES, control_frame_memory, owned_control_memory, json_memory,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError


def transfer_event_fits(event, *, bounds, limits):
    """Check the same closed receive and handler shapes used by module 03."""
    if event.kind not in {'data', 'terminal'}:
        raise DataflowError('INVALID_CONTRACT', 'Transfer fit only describes ordinary data events')
    return control_event_fits(event, bounds=bounds, limits=limits)


def control_event_fits(event, *, bounds, limits):
    """Bound an original event's real receive/handler coexistence before send."""
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.contracts.recovery_contract import document
    if (event.kind not in {'data', 'terminal'} and not
            (event.kind == 'idle' and 'operator_heads' in (event.payload or {}))):
        raise DataflowError('INVALID_CONTRACT', 'Control fit requires an original bounded event grammar')
    maximum = max(limits['control_bytes'], limits['ingress_bytes'])
    try:
        owned = owned_control_memory(event, maximum=maximum)
        handler = owned + 4 * json_memory(event.payload, maximum=maximum) + 8192
        if handler > limits['control_bytes']:
            return False
        if limits['carrier'] == 'thread':
            incoming = owned_control_memory(event, maximum=maximum, unique=True) + 4 * owned
        else:
            raw = encode_wire(event, type_name='WorkerEvent', bounds=bounds)
            if limits['carrier'] == 'socket':
                import json
                raw = document({'type': 'worker_event', 'event': json.loads(raw)['payload']},
                               bounds.max_control_bytes)
            raw_owner = 4096 + 3 * max(limits['raw_window_bytes'], len(raw) + 4)
            incoming = raw_owner + 3 * control_frame_memory(raw) + SMALL_REPLY_BYTES
        return incoming <= limits['ingress_bytes']
    except DataflowError as error:
        if error.code != 'BUDGET_EXCEEDED':
            raise
        return False
