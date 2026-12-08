"""Codex Prompt uses the original native journal, including replay and ceilings."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import json

import pytest

from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.operator_llm.client import create_async_operator_llm_client
from demiflow.operator_llm.parser import parse_prompt_pack
from test_codex_exec import PACK, fake_cli


def test_native_codex_response_and_replay_have_one_budget_authority(tmp_path, fake_cli):
    cli, capture = fake_cli
    pack = parse_prompt_pack(PACK)

    def pipeline():
        return data.from_items([{'task': 'one', 'images': []}]).map_prompt(
            'author', config=pack, inputs=['task', 'images'], output='answer',
            call_output='call', error_output='error', max_requests=1,
            options={'codex_exec': {'bin': str(cli)}, 'timeout_s': 10})

    class Interrupted(Exception):
        pass

    limits = {'memory_bytes': 2 * 1024**3, 'max_state_bytes': 16 * 1024**2}
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path/'run', limits=limits) as run, _local_execution(workers=8):
            ref = run.ref
            rows = pipeline().take_all(max_rows=1_000_000, max_bytes=1024**3)
            assert rows[0]['answer'] == 7 and rows[0].get('error') is None
            assert rows[0]['call']['transport'] == 'codex_exec'
            with run.journal._connection() as db:
                assert db.execute("SELECT 1 FROM sqlite_master WHERE name='calls'").fetchone() is None
                assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='requests'").fetchone()[0] == 1
            raise Interrupted()
    with RunContext.resume(ref) as run, _local_execution(workers=8):
        assert pipeline().take_all(max_rows=1_000_000, max_bytes=1024**3) == rows
        with run.journal._connection() as db:
            assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='requests'").fetchone()[0] == 1
    assert len(capture.read_text().splitlines()) == 1
    assert not list((tmp_path/'run').rglob('calls.sqlite'))


def test_codex_rejects_unverified_native_journal_before_starting_transport(fake_cli):
    cli, _ = fake_cli
    from demiflow.operator_llm.runtime import resolve_prompt
    model = resolve_prompt(parse_prompt_pack(PACK), 'author').model
    with pytest.raises(ValueError, match='bounded RemotePromptJournal'):
        create_async_operator_llm_client(model, {'codex_exec': {'bin': str(cli)}}, native_journal=object())


@pytest.mark.parametrize('records', [False, True])
def test_native_cli_minimal_output_keeps_budget_and_actual_process_cleanup(tmp_path, fake_cli, monkeypatch, records):
    import os
    from pathlib import Path
    from demiflow.operator_llm.model import OperatorLLMRequestUsage
    cli, capture = fake_cli
    monkeypatch.setattr(OperatorLLMRequestUsage, 'from_value',
                        lambda *args: pytest.fail('unused native CLI usage was reconstructed'))
    options = {'codex_exec': {'bin': str(cli)}, 'timeout_s': 10}
    if records:
        options['response_records'] = {}
    limits = {'memory_bytes': 2 * 1024**3, 'max_state_bytes': 16 * 1024**2}
    with RunContext.start(tmp_path/'run', limits=limits) as run, _local_execution(workers=8, worker_mode='thread'):
        rows = data.from_items([{'task': 'one', 'images': []}]).map_prompt(
            'author', config=parse_prompt_pack(PACK), inputs=['task', 'images'], output='answer',
            max_requests=1, options=options).take_all(max_rows=1, max_bytes=1 << 20)
        assert rows == [{'task': 'one', 'images': [], 'answer': 7}]
        assert run.journal.budget_consumed('requests') == 1
        assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'
        with run.journal._connection() as db:
            assert db.execute("SELECT COUNT(*) FROM resource_allocations WHERE cleanup!='CONFIRMED'").fetchone()[0] == 0
    entry, = [json.loads(line) for line in capture.read_text().splitlines()]
    assert not Path(entry['cwd']).exists()
    with pytest.raises(ProcessLookupError):
        os.kill(entry['pid'], 0)
