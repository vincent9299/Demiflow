"""One authenticated terminal stop, retained by its original work owner."""
from ..contracts.dataflow_errors import DataflowError
from ..contracts.terminal_prefix import (
    validate_terminal_stop_owner, validate_terminal_completion_stop,
)


def receive_terminal_stop(runner, command):
    """Install authority only; ordinary ordered port closure still drains work.

    This control callback never invokes kernels, source readers or storage.
    The same physical workspace holds the one immutable proof until all
    business/capture cleanup has succeeded. A retry cannot enqueue more work.
    """
    with runner._condition:
        if runner.e._work_binding != runner._work_binding:
            raise DataflowError('FENCED', 'Terminal stop lost its original active work')
        work, epoch = runner._work_binding
        value = validate_terminal_stop_owner(command, assignment=runner.e.assignment,
            work=work, assignment_epoch=epoch, bounds=runner.bounds)
        facts = value['satisfaction']
        scoped = facts['schema'] == 'demiflow.work_satisfaction.v1'
        occurrence = facts['occurrence_id'] if scoped else facts['terminal_id']
        terminal = next((node for node in runner.e._graph.nodes if node.occurrence_id == occurrence), None)
        local = scoped and facts['kind'] == 'local_limit'
        expected = (None if terminal is None else terminal.kernel.configuration.get('limit') if local
                    else terminal.kernel.configuration.get('arguments', {}).get('limit'))
        if (terminal is None or terminal.kernel.kind != ('LimitOp' if local else 'take')
                or not local and terminal.kind != 'terminal' or expected != facts['limit']
                or not scoped and work.chunk is not None and work.chunk.domain_id != facts['domain_id']):
            raise DataflowError('FENCED', 'Terminal stop differs from the original sealed terminal or domain')
        if local and runner._metrics.get(occurrence, {}).get('rows_output') != facts['accepted_rows']:
            raise DataflowError('FENCED', 'Limit authorization differs from actual original accepted rows')
        previous = getattr(runner, '_terminal_stop', None)
        if previous is not None:
            if previous != value:
                raise DataflowError('FENCED', 'Terminal stop changed its original authorization')
            return
        if (getattr(runner, '_inputs_sealed', False)
                or getattr(runner, '_closed_locally', False)):
            raise DataflowError('FENCED', 'Terminal authorization arrived after the original completion boundary')
        from ..contracts.control_memory import owned_control_memory
        size = owned_control_memory(value, maximum=runner.bounds.max_control_bytes,
                                    unique=True, retained_only=True)
        if not runner.e._frame_workspace.hold_queue(size):
            raise DataflowError('CAPACITY_PENDING', 'Terminal authorization awaits original control workspace',
                                retryable=True)
        runner._terminal_stop, runner._terminal_stop_bytes = value, size
        runner._idle_sent = False
        runner._wake_generation += 1
        runner._condition.notify_all()


def terminal_stop_for_completion(runner, reason):
    """Recheck the actual original binding before capture or completion IO."""
    if reason != 'terminal_satisfied':
        return None
    value = getattr(runner, '_terminal_stop', None)
    if value is None:
        raise DataflowError('FENCED', 'Terminal completion requires its original explicit authorization')
    work, epoch = runner._work_binding
    return validate_terminal_stop_owner(value, assignment=runner.e.assignment,
        work=work, assignment_epoch=epoch, bounds=runner.bounds)


def completion_satisfaction(stop):
    if stop is not None and stop['satisfaction']['schema'] == 'demiflow.work_satisfaction.v1':
        return stop['satisfaction']
    return None


def validate_satisfaction_boundary(runner, inputs):
    """A completion may discard only the exact authenticated consumed range."""
    stop = terminal_stop_for_completion(runner, 'terminal_satisfied')
    facts = completion_satisfaction(stop)
    if facts is None:
        return
    from ..contracts.dataflow import thaw_json
    from ..contracts.local_boundary import checkpoint_input_id
    actual = {item['input_id']: item for item in inputs}
    permitted = {(item['occurrence_id'], item['input_port']) for item in facts['affected_inputs']}
    edges = {edge.edge_id: edge for edge in runner.e._graph.edges}
    for spec in runner.e._input_specs:
        if spec.edge_id in runner._closed_inputs:
            edge = edges[spec.edge_id]
            if (edge.consumer, edge.input_port) not in permitted:
                raise DataflowError('FENCED', 'Satisfied work closed an input outside its authorization')
    for split in runner._source_splits:
        reader = runner._source_readers.get(split.split_id)
        if reader is not None and not reader.end_of_input and (split.source_id, None) not in permitted:
            raise DataflowError('FENCED', 'Satisfied work stopped an unauthorized source')
    for expected in facts['consumption_frontier']:
        key = checkpoint_input_id(runner._work_binding[0].work_id, expected['port'], expected['stream'])
        original = actual.get(key)
        if original is None or any(thaw_json(original[name]) != thaw_json(expected[name])
                for name in ('port', 'stream', 'coverage', 'cursor')):
            raise DataflowError('FENCED', 'Satisfied work changed its authorized consumption frontier')


def validate_terminal_completion(runner, completion):
    value = terminal_stop_for_completion(runner, completion.completion_reason)
    if value is not None:
        validate_terminal_completion_stop(completion, value['satisfaction'], bounds=runner.bounds)


def release_terminal_stop(runner):
    """Called only after the original business and capture roots really exit."""
    with runner._condition:
        size = getattr(runner, '_terminal_stop_bytes', 0)
        if size:
            runner.e._frame_workspace.release_queue(size)
            runner._terminal_stop_bytes = 0
            runner._terminal_stop = None
