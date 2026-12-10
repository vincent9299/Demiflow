"""Public Dataset.run selection over the existing run/action lifetime."""
from contextlib import contextmanager
import logging

from demiflow.execution.pipeline.local_kernel import dataset_executor_scope
from demiflow.execution.contracts.dataflow import RunResult
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, RunRef, identifier
from demiflow.execution.pipeline.execution_config import ExecutionConfig, _path

_ENTRY = 'demiflow.dataset.run.v1'
_LOG = logging.getLogger(__name__)


def _selection(spec):
    """Validate passive arguments before any history, directory or host access."""
    if spec.execution is not None and type(spec.execution) is not ExecutionConfig:
        raise TypeError('execution must be an ExecutionConfig')
    directory = _path('directory', spec.directory)
    resume = spec.resume
    if directory is not None and resume is not None:
        raise ValueError('directory and resume are mutually exclusive')
    if type(resume) is RunResult:
        if resume.action_id != 'action-1':
            raise RecoveryContractError('Resume the owning managed entry for a multi-action run')
        resume = resume.run_ref
    if type(resume) is RunRef:
        identifier(resume.run_id)
        original_directory = _path('resume directory', resume.directory)
        if original_directory is None:
            raise ValueError('resume requires its original directory')
        resume = RunRef(str(original_directory), resume.run_id)
    elif resume is not None:
        resume = _path('resume', resume)
    return directory, resume


def _resume_context(selection, execution, expected_state=None):
    from demiflow.execution.journal.run_journal import RunJournal
    from demiflow.execution.pipeline.run_context import RunContext

    directory = selection.directory if type(selection) is RunRef else selection
    journal = RunJournal(directory)
    binding = journal.recovery_identity()
    if binding is None:
        raise RecoveryContractError('Selected directory has no original run to resume')
    reference = RunRef(str(directory), binding['run_id'])
    if type(selection) is RunRef and selection != reference:
        raise RecoveryContractError('RunRef identity does not match its directory')
    # The owner marker avoids treating one managed action as an entire program.
    # Original anonymous single-action Dataset runs may also be continued.
    entry = binding.get('entry_identity')
    if entry != _ENTRY:
        with journal._connection() as db:
            rows = db.execute('SELECT action_id FROM runtime_actions LIMIT 2').fetchall()
        if (entry is not None or rows != [('action-1',)]
                or journal.execution_action('action-1')['declaration'].get('kind') != 'run'):
            raise RecoveryContractError('Resume the owning managed entry for this run')
    return RunContext.resume(reference, entry_identity=entry, execution=execution,
                             _expected_state=expected_state)


@contextmanager
def dataset_run_scope(executor, spec, *, expected_state=None):
    """Choose one existing lifecycle; pure capture grants no run authority."""
    from .plan_capture import CompileContext, current_capture
    from demiflow.execution.pipeline.run_context import RunContext, current_run

    directory, selection = _selection(spec)
    capture = current_capture()
    if capture is not None:
        original = capture.context
        if spec.execution is not None:
            if original.execution is not None and original.execution != spec.execution:
                raise RecoveryContractError('Dataset execution conflicts with the capture configuration')
            capture.context = CompileContext(original._limits, original.explicit_limits,
                execution=spec.execution, inherited_native_resources=(
                    spec.execution.native_resources if original.native_resources_inherited else None))
        try:
            yield executor
        finally:
            capture.context = original
        return
    current = current_run()
    if current is not None:
        if directory is not None or selection is not None:
            raise RecoveryContractError('Run selection belongs to the active managed entry')
        if spec.execution is not None and spec.execution != current.execution:
            raise RecoveryContractError('Dataset execution conflicts with the active run configuration')
        yield executor
        return

    # Preserve original implicit SDK configuration; an explicit declaration or
    # saved configuration selects the original run-owned default port instead.
    borrow = selection is None and (spec.execution is None or spec.execution == executor.execution_config)
    execution = executor.execution_config if borrow else spec.execution
    context = (_resume_context(selection, execution, expected_state) if selection is not None else
               RunContext.start(directory, entry_identity=_ENTRY, execution=execution))
    entered = False
    try:
        with dataset_executor_scope(executor if borrow else None), context as run:
            entered = True
            _LOG.info('Dataset run %s, attempt %s, directory %r', run.ref.run_id, run.attempt, run.ref.directory)
            yield executor if borrow else run.default_executor
    except BaseException as failure:
        if entered:
            failure.run_ref = context.ref
            failure._dataset_run_attempt = context.attempt
            failure.add_note('Dataset run reference: ' + repr(context.ref))
        raise


def execute_dataset_run(executor, spec, execute):
    """At most one continuation after original driver-observed worker loss.

    The existing recovery gate still proves cleanup, code, inputs, state and
    paid outcomes. It may refuse continuation; no command or business failure
    is retried here. Managed entries retain their existing outer supervisor.
    """
    from dataclasses import replace
    from pathlib import Path
    from .plan_capture import current_capture
    from demiflow.execution.contracts.dataflow_errors import _WorkerConnectionLost
    from demiflow.execution.journal.run_journal import RunJournal
    from demiflow.execution.pipeline.run_context import current_run

    owned = current_run() is None and current_capture() is None
    expected, reference = None, None
    for continuation in (False, True):
        try:
            with dataset_run_scope(executor, spec, expected_state=expected) as selected:
                return execute(selected, spec, observation_executor=executor)
        except BaseException as failure:
            if reference is not None and not hasattr(failure, 'run_ref'):
                failure.run_ref = reference
                failure.add_note('Dataset run reference: ' + repr(reference))
            if (continuation or not owned or type(failure) is not _WorkerConnectionLost
                    or type(getattr(failure, 'run_ref', None)) is not RunRef
                    or spec.cancellation is not None and spec.cancellation.requested
                    or spec.stop_file is not None and Path(spec.stop_file).exists()):
                raise
            reference = failure.run_ref
            try:
                state = RunJournal(reference.directory).execution_status()
            except Exception as inspection:
                failure.add_note('Original recovery status could not be inspected')
                raise failure from inspection
            if (state['status'] != 'failed'
                    or state['attempt'] >= 32
                    or state['attempt'] != getattr(failure, '_dataset_run_attempt', None)):
                raise
            expected = (state['attempt'], state['revision'], state['status'])
            spec = replace(spec, directory=None, resume=reference)
            _LOG.warning('Worker lost in run %s; checking original recovery for one continuation', reference.run_id)
