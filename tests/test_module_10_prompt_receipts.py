"""Deliver declared receipts without embedding credentials or model bodies."""
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.operator_llm.runtime import _delivery_receipt


def test_receipt_projects_all_attempts_and_retains_original_record_references():
    reference = dict(journal_path='/original/records', request_id='original', kind='response', attempt=2)
    attempt = dict(http_status=200, reused=False, usage={'prompt_tokens': 3,
        'prompt_tokens_details': {'cached_tokens': 2}, 'Authorization': 'secret'},
        response_ref=reference | {'body': 'raw reply'}, body='raw reply', request={'api_key': 'secret'},
        headers={'Authorization': 'secret'}, transport='internal-http', reasoning='private text',
        stream={'events_received': 5, 'last_event': 'raw SSE'})
    trace = attempt | {'attempts': [attempt]}
    actual = _delivery_receipt(trace, max_bytes=65536)
    assert actual['response_ref'] == reference
    assert actual['usage'] == {'prompt_tokens': 3, 'prompt_tokens_details': {'cached_tokens': 2}}
    assert actual['stream'] == {'events_received': 5}
    assert actual['attempts'] == [{key: value for key, value in actual.items() if key != 'attempts'}]
    assert 'secret' not in repr(actual) and 'raw reply' not in repr(actual) and 'raw SSE' not in repr(actual)
    assert trace['body'] == 'raw reply'  # The original history/replay record is untouched.


def test_environment_business_observations_and_offline_metadata_remain_explicit_data():
    observation = {'tool': 'lookup', 'result': {'body': 'user-selected content'}}
    trace = {'offline_metadata': {'author': 'fixture'}, 'environment': {'protocol': 'p',
        'turns': [{'request_id': 'one', 'request': {'body': 'hidden'}, 'transport': 'internal'}],
        'observations': [observation], 'credentials': 'hidden'}}
    actual = _delivery_receipt(trace, max_bytes=65536)
    assert actual == {'offline_metadata': {'author': 'fixture'}, 'environment': {'protocol': 'p',
        'turns': [{'request_id': 'one'}], 'observations': [observation]}}
    actual['environment']['observations'][0]['result']['body'] = 'changed'
    assert observation['result']['body'] == 'user-selected content'


def test_unknown_internal_payload_is_not_traversed_and_known_receipt_is_bounded():
    class NotData:
        def __iter__(self): pytest.fail('unknown payload traversed')
    assert _delivery_receipt({'body': NotData()}, max_bytes=128) == {}
    with pytest.raises(DataflowError, match='response window'):
        _delivery_receipt({'offline_metadata': {'declared': 'x' * 1000}}, max_bytes=128)


@pytest.mark.parametrize('elapsed', [None, 0.25])
def test_original_explicit_journals_keep_unmeasured_failure_duration_absent(tmp_path, elapsed):
    import json
    from demiflow.operator_llm.journal import PromptJournal, request_key
    from demiflow.operator_llm.sqlite_journal import SQLitePromptJournal
    request = {'item': 'original'}
    plain = PromptJournal(tmp_path / 'plain')
    sqlite = SQLitePromptJournal(tmp_path / 'history.sqlite')
    try:
        for journal in (plain, sqlite):
            journal.reserve(request)
            if elapsed is None:
                journal.failed(request, RuntimeError('original failure'))
            else:
                journal.failed(request, RuntimeError('original failure'), elapsed)
        values = (json.loads(plain.paths(request)['transport_error'].read_text()),
                  sqlite.read(request_key(request), kind='error'))
        for value in values:
            assert value['detail'] == 'original failure'
            if elapsed is None:
                assert 'elapsed_s' not in value
            else:
                assert value['elapsed_s'] == elapsed
    finally:
        sqlite.close()
