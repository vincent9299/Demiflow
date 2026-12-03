"""Bound one datasource's complete passive task layout before any read_fn call."""
from demiflow.data.datasource import ReadTask
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity, document
from demiflow.execution.seal.program_identity import describe
from .chunk_metadata import source_control_integer


def planned_tasks(source, parallelism, *, bounds):
    """Return original task declarations and bounded semantic binding hashes.

    Planning may execute the datasource's planning method, never its read_fn.
    The same original 06 declaration projection binds every task field and code.
    """
    source_control_integer(parallelism, 'Task planning parallelism')
    if not parallelism or parallelism > bounds.max_partitions:
        raise DataflowError('BUDGET_EXCEEDED', 'Task planning parallelism exceeds source partitions')
    tasks = source.datasource.get_read_tasks(parallelism)
    if type(tasks) not in (list, tuple):
        raise DataflowError('INVALID_CONTRACT', 'Datasource planning must return a finite task sequence')
    if len(tasks) > bounds.max_partitions:
        raise DataflowError('BUDGET_EXCEEDED', 'Datasource task count exceeds partition budget')
    bindings = []
    for task in tasks:
        if type(task) is not ReadTask or not callable(task.read_fn):
            raise DataflowError('INVALID_CONTRACT', 'Datasource planning requires original ReadTask declarations')
        source_control_integer(task.start_position, 'Task start_position')
        if task.per_task_row_limit is not None:
            source_control_integer(task.per_task_row_limit, 'Task row limit')
            source_control_integer(task.start_position, 'Task bounded final position', advance=task.per_task_row_limit)
        for field in ('num_rows', 'size_bytes'):
            value = getattr(task.metadata, field)
            if value is not None:
                source_control_integer(value, 'Task metadata ' + field)
        declaration = describe(task)
        document(declaration, bounds.max_control_bytes)
        bindings.append(identity(declaration))
    document(bindings, bounds.max_control_bytes)
    return tasks, tuple(bindings), identity(bindings)


def checked_task(source, snapshot, split, index, *, bounds, history=False):
    """Rebuild exactly the sealed layout and select its original task, or reject."""
    from demiflow.execution.contracts.dataflow import thaw_json
    locator = split.locator
    required = {'task_index', 'planning_parallelism', 'task_count', 'task_plan_digest',
                'task_binding', 'start_position', 'empty'}
    if set(locator) != required:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Source split lacks its complete original task layout')
    for name in ('task_index', 'planning_parallelism', 'task_count', 'start_position'):
        source_control_integer(locator[name], 'Task locator ' + name)
    source_control_integer(index, 'Task resume index', history=history)
    if type(locator['empty']) is not bool or index < locator['start_position']:
        raise DataflowError('INCOMPATIBLE_HISTORY' if history else 'INVALID_CONTRACT',
                            'Task source cursor is outside its original range')
    # Frozen JSON arrays use tuples; compare the original JSON value once.
    if thaw_json(snapshot.immutable_identity).get('declaration') != source.datasource.snapshot_identity():
        raise DataflowError('SOURCE_CHANGED', 'Datasource snapshot identity changed')
    tasks, bindings, digest = planned_tasks(source, locator['planning_parallelism'], bounds=bounds)
    if len(tasks) != locator['task_count'] or digest != locator['task_plan_digest']:
        raise DataflowError('SOURCE_CHANGED', 'Datasource task layout changed')
    if locator['empty']:
        if tasks or locator['task_index'] or locator['start_position'] or index or locator['task_binding'] is not None:
            raise DataflowError('SOURCE_CHANGED', 'Empty task split differs from its original plan')
        return None
    task_index = locator['task_index']
    if task_index >= len(tasks) or locator['task_binding'] != bindings[task_index]:
        raise DataflowError('SOURCE_CHANGED', 'Datasource selected task binding changed')
    task = tasks[task_index]
    if task.start_position != locator['start_position']:
        raise DataflowError('SOURCE_CHANGED', 'Datasource task start position changed')
    if task.per_task_row_limit is not None and index - task.start_position > task.per_task_row_limit:
        raise DataflowError('SOURCE_CHANGED', 'Task cursor exceeds its original row limit')
    return task
