"""Real completed stream replays without live workers or observer authority."""
from copy import deepcopy
import pytest
from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.action_driver.dataflow import DataflowExecution


def test_final_stream_replay_exposes_only_confirmed_output_without_worker_start(tmp_path,monkeypatch):
    class Interrupted(Exception): pass
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path/'run') as run:
            ref = run.ref
            data.range(2).run()
            commits = run.journal.execution_commits('action-1')
            raise Interrupted()
    def forbidden(*a,**kw): raise AssertionError('final replay admitted execution or live observation')
    monkeypatch.setattr(DataflowExecution,'_launch_phase',forbidden)
    monkeypatch.setattr(DataflowExecution,'_load_observation_labels',forbidden)
    observed = []
    with RunContext.resume(ref) as run:
        data.range(2).run(on_progress=lambda stats: observed.append(deepcopy(stats.metrics)))
    assert observed and 'committed_output' in observed[0]
    assert observed[0]['diagnostics']['availability'] == 'unavailable'
    assert run.journal.execution_commits('action-1') == commits
