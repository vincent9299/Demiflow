"""Real native recovery harness and explicitly separate actor component calls."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import asyncio

import pytest

from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext


def _collect_at_cut(dataset, directory, monkeypatch, *, confirmed):
    """Observe actual worker rows and interrupt at the selected original cut boundary."""
    from demiflow.execution.outputs.terminals import TerminalSubscription
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.contracts.dataflow import thaw_record_value

    class BeforeCommit(Exception):
        pass

    rows = []
    # ResultHandle uses read_admitted so its simultaneous output/workspace
    # admission is preserved. Observe the actual read path; patching only the
    # compatibility read() entry misses every row in the bounded collector.
    read = TerminalSubscription.read_admitted

    def observed(subscription, **kwargs):
        records = read(subscription, **kwargs)
        for record in records:
            assert record.inline is not None
            rows.append(thaw_record_value(record.inline))
        return records

    commit = DataflowCheckpointCoordinator.commit
    def interrupted(coordinator, image, *args, **kwargs):
        if confirmed:
            result = commit(coordinator, image, *args, **kwargs)
            if not result.cut.final:
                return result
        raise BeforeCommit('test interruption at the selected original cut boundary')

    with pytest.raises(BeforeCommit):
        with RunContext.start(directory) as run, _local_execution():
            reference = run.ref
            with monkeypatch.context() as fault:
                fault.setattr(TerminalSubscription, 'read_admitted', observed)
                fault.setattr(DataflowCheckpointCoordinator, 'commit', interrupted)
                dataset.take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert rows, 'the real worker must have produced a row before the injected interruption'
    commits = run.journal.execution_commits('action-1')
    if confirmed:
        assert commits and commits[-1]['status'] == 'acked'
    else:
        assert commits == []
    return rows, reference


def collect_before_commit(dataset, directory, monkeypatch):
    """Observe live rows but leave no confirmed output, for refusal cases."""
    return _collect_at_cut(dataset, directory, monkeypatch, confirmed=False)


def collect_after_ack(dataset, directory, monkeypatch):
    """Interrupt only after the real final ACK preserves output and call fields."""
    return _collect_at_cut(dataset, directory, monkeypatch, confirmed=True)


def resume_collect(dataset, reference):
    with RunContext.resume(reference), _local_execution():
        return dataset.take_all(max_rows=1_000_000, max_bytes=1024**3)


def call_attempts(row):
    """Read explicitly requested business traces without default telemetry objects."""
    call = row.get('call') or row['error']['call']
    turns = call.get('environment', {}).get('turns')
    return [attempt for turn in (turns if turns is not None else [call])
            for attempt in turn.get('attempts') or [turn]]


def collect_actor_component(declaration):
    """Invoke the real actor in this process so injected operator faults are real.

    This intentionally does not execute a Dataset or prove worker serialization;
    separate native Dataset tests cover those boundaries.
    """
    from demiflow.data.sources import ItemsSource, MaterializedSource
    from demiflow.execution.sources.materialized_input import InputMaterializedHandle
    from demiflow.operator_llm.runtime import PromptActor
    source = declaration._source
    if isinstance(source, ItemsSource):
        rows = source.items
    else:
        assert isinstance(source, MaterializedSource)
        assert isinstance(source.handle, InputMaterializedHandle)
        rows = tuple(source.handle.rows())
    assert len(declaration._stages) == 1
    actor = declaration._stages[0]
    assert isinstance(actor, PromptActor)

    async def invoke():
        start = getattr(actor, 'astart', None)
        if start is not None:
            await start()
        try:
            return [await actor(row) for row in rows]
        finally:
            await actor.aclose()

    return asyncio.run(invoke())
