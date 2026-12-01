"""No diagnostic duration is required to preserve original request uncertainty."""
import json
import sqlite3
from types import SimpleNamespace

import pytest

from demiflow.operator_llm.journal import PromptJournal, UncertainPromptCall, request_key
from demiflow.operator_llm.sqlite_journal import SQLitePromptJournal


@pytest.mark.parametrize('elapsed', [None, 0., .5])
@pytest.mark.parametrize('kind', ['files', 'sqlite'])
def test_original_failure_store_omits_unmeasured_elapsed_and_keeps_unknown(tmp_path, elapsed, kind):
    path = tmp_path / ('calls.sqlite' if kind == 'sqlite' else 'calls')
    journal = SQLitePromptJournal(path) if kind == 'sqlite' else PromptJournal(path)
    request = {'model': 'fixture', 'input': 'bounded'}
    error = TimeoutError('actual read failed')
    error.call = {'timeout_phase': 'read_idle', 'request_sent': True}
    try:
        assert journal.reserve(request)
        journal.failed(request, error, elapsed)
        if kind == 'sqlite':
            with sqlite3.connect(path) as db:
                raw, response = db.execute('SELECT error_json,response_json FROM calls WHERE request_key=?',
                                           (request_key(request),)).fetchone()
            assert response is None
            value = json.loads(raw)
        else:
            value = json.loads(journal.paths(request)['transport_error'].read_text())
        assert value['call'] == error.call and value['type'] == 'TimeoutError'
        assert ('elapsed_s' in value) == (elapsed is not None)
        assert value.get('elapsed_s') == elapsed
        with pytest.raises(UncertainPromptCall):
            journal.lookup(request)
    finally:
        if kind == 'sqlite':
            journal.close()


@pytest.mark.parametrize('elapsed', [None, .5, True, -1., float('inf')])
def test_original_driver_failure_handler_preserves_absence_and_rejects_invalid_time(elapsed):
    from demiflow.execution.journal.dataflow_authority import _native_failed
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    value = dict(type='TimeoutError', detail='actual failure', call={'request_sent': False})
    if elapsed is not None:
        value['elapsed_s'] = elapsed
    service = SimpleNamespace(_store=SimpleNamespace(read=lambda *a, **kw: [json.dumps(value).encode()]),
                              _bounds=SimpleNamespace(max_control_bytes=65536))
    recorded = []
    journal = SimpleNamespace(failed=lambda request, error, duration: recorded.append((error, duration)))
    command = SimpleNamespace(value_ref=object(), operation_id='a' * 64)
    if elapsed is True or elapsed is not None and (elapsed < 0 or elapsed == float('inf')):
        with pytest.raises(DataflowError, match='elapsed'):
            _native_failed(service, journal, command, {'request': 'original'})
        assert not recorded
    else:
        _native_failed(service, journal, command, {'request': 'original'})
        assert len(recorded) == 1 and recorded[0][1] == elapsed
        assert recorded[0][0].call == {'request_sent': False}
