"""A resident model reauthenticates every work and resumes only proven calls."""
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.operator_llm.parser import parse_prompt_pack
from test_model_request_shares import PACK, configuration, model_server


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_named_resident_work_cold_resume_keeps_original_paid_prefix(tmp_path, model_server, monkeypatch, mode):
    count, saved = 16, []
    config = replace(configuration(model_server, mode), workers=2, partitions=4,
        memory_bytes=512 * 1024**2)
    limits = {'memory_bytes': config.memory_bytes, 'max_row_bytes': 65536,
        'max_control_bytes': 8 * 1024**2, 'max_scratch_bytes': 16 * 1024**3,
        'max_requests': count, 'checkpoint_rows': 1, 'checkpoint_interval_ms': 1}
    commit = DataflowCheckpointCoordinator.commit
    def interrupted(coordinator, *args, **kwargs):
        image = commit(coordinator, *args, **kwargs)
        posts = [call for call in model_server['calls'] if call[0] == 'POST']
        if saved or image.cut.final or not 0 < len(posts) < count or model_server['active']:
            return image
        # This recovery positive requires actual responses already recorded.
        # A provider-accepted request with no durable response remains UNKNOWN;
        # this test never changes that failure into permission to resend.
        with run.journal._connection() as db:
            if db.execute('SELECT count(*) FROM calls WHERE response_json IS NULL').fetchone()[0]:
                return image
        saved.append(len(posts))
        raise RuntimeError('confirmed-named-work-crash')
    def dataset():
        return data.range(count).map_prompt('enrich', config=parse_prompt_pack(PACK),
            inputs={'payload': 'id'}, output='answer', concurrency=1,
            request_policy='p', max_requests=count,
            options={'trust_env': False, 'max_response_bytes': 65536, 'max_event_bytes': 65536})
    with pytest.raises(RuntimeError, match='confirmed-named-work-crash'):
        with RunContext.start(tmp_path / 'run', execution=config, limits=limits) as run:
            with monkeypatch.context() as patch:
                patch.setattr(DataflowCheckpointCoordinator, 'commit', interrupted)
                dataset().materialize()
    assert len(saved) == 1
    with RunContext.resume(run.ref) as resumed:
        rows = dataset().materialize().take_all(max_rows=count, max_bytes=65536)
        assert sorted(rows, key=lambda row: row['id']) == [
            {'id': n, 'answer': 'ok'} for n in range(count)]
        with resumed.journal._connection() as db:
            assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='requests'").fetchone() == (count,)
            assert db.execute('SELECT count(*) FROM calls WHERE response_json IS NOT NULL').fetchone() == (count,)
        assert not resumed.request_shares._senders
    posts = [call for call in model_server['calls'] if call[0] == 'POST']
    assert len(posts) == count
    assert all(call[2] == 'Bearer original-key' for call in posts)
    assert model_server['peak'] == 1  # All works still share the original target cap.


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_retired_senders_do_not_make_a_lost_paid_response_replayable(tmp_path, model_server, monkeypatch, mode):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.journal.prompt import RunPromptJournal
    from demiflow.operator_llm.journal import UncertainPromptCall

    def lost_response(*args, **kwargs):
        raise RuntimeError('lost-paid-response')
    def dataset():
        return data.range(1).map_prompt('enrich',config=parse_prompt_pack(PACK),
            inputs={'payload':'id'},output='answer',concurrency=1,request_policy='p',max_requests=1,
            options={'trust_env':False,'max_response_bytes':65536,'max_event_bytes':65536})
    with pytest.raises(RuntimeError,match='lost-paid-response'):
        with RunContext.start(tmp_path/'unknown',execution=configuration(model_server,mode),
                              limits={'max_requests':1}) as run:
            with monkeypatch.context() as patch:
                patch.setattr(RunPromptJournal,'response',lost_response)
                dataset().run()
    with pytest.raises((DataflowError,UncertainPromptCall),match='reserved without complete response'), \
            RunContext.resume(run.ref) as resumed:
        assert not resumed.request_shares._recovering  # Physical exit is proved.
        dataset().run()
    posts=[call for call in model_server['calls'] if call[0]=='POST']
    assert len(posts)==1
    with run.journal._connection() as db:
        assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='requests'").fetchone()==(1,)
        assert db.execute('SELECT count(*) FROM calls WHERE response_json IS NULL').fetchone()==(1,)
