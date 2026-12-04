"""Test compositions of the current RunContext, WriteOp and actual receipts.

These helpers do not install legacy Dataset methods or create a second writer.
Callers with a run keep its original action IDs, limits and recovery scope.
"""
from contextlib import contextmanager
import tempfile

from demiflow.execution.pipeline.run_context import RunContext, current_run
from _native_execution_fixtures import write_receipt


@contextmanager
def execution_scope():
    if current_run() is not None:
        yield current_run()
        return
    with tempfile.TemporaryDirectory(prefix='demiflow-publication-test-') as directory:
        with RunContext.start(directory) as run:
            yield run


def consume_lance(dataset, spec):
    with execution_scope():
        return write_receipt(dataset.write(spec, mode=spec.mode).run())


def consume_target(dataset, target, *, mode):
    with execution_scope():
        return dataset.write(target, mode=mode).run()


def consume_rows(dataset, *, limit=None, max_rows=None, max_bytes=None, format='rows'):
    with execution_scope():
        if limit is not None:
            return dataset.take(limit, format=format)
        return dataset.take_all(max_rows=max_rows, max_bytes=max_bytes)


def write_scopes(journal, action_id='action-1'):
    """Read only original child-scope identities created by GraphWriteService."""
    with journal._connection() as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone():
            return ()  # No writer scope was ever admitted before this failure.
        return tuple(row[0] for row in db.execute(
            'SELECT scope_id FROM runtime_commit_scopes WHERE parent_action_id=? ORDER BY rowid',
            (action_id,)))


def write_facts(journal, action_id='action-1'):
    return tuple(fact for scope in write_scopes(journal, action_id)
                 for fact in journal.execution_commits(scope))


@contextmanager
def protocol_action(run):
    """The real current action declaration for isolated CommitCoordinator tests.

    These component tests supply original SourcePosition/state and real sinks;
    they do not claim to exercise Dataset worker execution.
    """
    from demiflow import data
    from demiflow.execution.executors.dataflow_api import declare_action_v3
    dataset = data.from_items([])
    declaration = declare_action_v3(dataset._source, dataset._plan,
                                   kind='run', arguments={}, sink_declaration=None)
    with run.action(declaration) as action:
        yield action
