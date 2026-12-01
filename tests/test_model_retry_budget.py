"""Every real retry reserves the original run budget and response space atomically."""
import json

import pytest

from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.operator_llm.parser import parse_prompt_pack
from test_model_request_shares import model_server, configuration, PACK


@pytest.mark.parametrize('mode',['thread','process'])
@pytest.mark.parametrize('ceiling,expected',[(1,1),(3,3)])
def test_original_retry_transaction_counts_attempts_and_preserves_last_confirmed_error(model_server,tmp_path,mode,ceiling,expected):
    state=model_server;state['failures_remaining']=2
    with RunContext.start(tmp_path/'run',execution=configuration(state,mode),limits={'max_requests':ceiling}) as run:
        rows=data.from_items([{'item':'x'}]).map_prompt('enrich',config=parse_prompt_pack(PACK),
            inputs={'payload':'item'},output='answer',error_output='error',max_requests=3,request_policy='p',
            options={'http_error_retry':{'statuses':[429],'max_retries':2,'backoff_s':[0,0]}}).take_all(max_rows=1,max_bytes=65536)
        assert len(rows)==1
        assert run.journal.budget_consumed('requests')==expected
        with run.journal._connection() as db:
            budgets=dict(db.execute('SELECT name,consumed FROM runtime_budgets WHERE name LIKE "requests%"'))
            assert set(budgets.values())=={expected}
            [raw],=db.execute('SELECT response_json FROM calls').fetchall()
            assert json.loads(raw)['status_code']==(429 if ceiling==1 else 200)
            assert db.execute("SELECT value FROM journal_state WHERE name='native_response_reserved'").fetchone()[0]=='0'
            assert db.execute("SELECT count(*) FROM recovery_events WHERE actor='native-http-retry'").fetchone()[0]==expected-1
        if ceiling==1:
            assert rows[0]['error'] is not None
        else:
            assert rows[0]['answer']=='ok' and rows[0].get('error') is None
    assert len([call for call in state['calls'] if call[0]=='POST'])==expected
