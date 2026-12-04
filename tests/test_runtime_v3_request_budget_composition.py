"""E2.1: one run budget survives actions, process Workers and recovery."""
import json
import os
import threading

import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.journal.dataflow_authority import DriverJournalService
from demiflow.execution.pipeline.local_kernel import local_execution
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.operator_llm.parser import parse_prompt_pack
from test_runtime_v3_native_execution import PACK, native_server


def test_run_limit_three_across_actions_process_workers_and_resume(
        tmp_path, monkeypatch, native_server):
    """Only three actual sends; a received request with no reply stays spent.

    Each action has its own three-request node ceiling, so only the original
    run ledger can reject action 2's second row. Observers run after the real
    driver handlers and never grant admission or replace the HTTP sender.
    """
    births = {}
    reservations = []
    observations = {'checkpoints': []}
    lock = threading.Lock()
    handle = DataflowExecution._handle_event
    reserve = DriverJournalService.native_request

    def observe_event(execution, event):
        result = handle(execution, event)
        if event.kind == 'work_started':
            key = (event.allocation_id, event.boot_id, event.work_id)
            with lock:
                # Four input rows and two terminal actions need only a finite
                # set; fail instead of retaining an unbounded restart history.
                assert len(births) < 32 or key in births
                births[key] = dict(event.payload)
        return result

    def observe_reservation(service, command, *, lease, event=None):
        result = reserve(service, command, lease=lease, event=event)
        if command.reservation is not None and result.value is True:
            assert event is not None and lease is not None
            with lock:
                assert len(reservations) < 8
                reservations.append({
                    'action_id': command.action_id, 'attempt': event.attempt,
                    'allocation_id': event.allocation_id, 'boot_id': event.boot_id,
                    'work_id': event.work_id, 'assignment_epoch': event.assignment_epoch,
                    'reservation_id': command.reservation[0],
                    'request_key': command.request_key,
                })
        return result

    monkeypatch.setattr(DataflowExecution, '_handle_event', observe_event)
    monkeypatch.setattr(DriverJournalService, 'native_request', observe_reservation)

    def pipeline(items):
        return data.from_items([{'item': item} for item in items]).map_prompt(
            'enrich', config=parse_prompt_pack(PACK), inputs={'payload': 'item'},
            output='answer', error_output='error', call_output='call',
            concurrency=1, max_requests=3,
            options={'max_response_bytes': 65536, 'max_event_bytes': 65536})

    def snapshot(run, phase):
        with run.journal._connection() as db:
            rows = db.execute(
                "SELECT reservation_id,amount,request_binding FROM runtime_reservations "
                "WHERE name='requests' ORDER BY reservation_id LIMIT 5").fetchall()
            consumed = db.execute(
                "SELECT consumed FROM runtime_budgets WHERE name='requests'").fetchone()[0]
            assert db.execute("SELECT 1 FROM sqlite_master WHERE name='calls'").fetchone() is None
        assert len(rows) <= 3
        observations['checkpoints'].append({
            'phase': phase, 'run_id': run.ref.run_id, 'consumed': consumed,
            'actual_http_count': len(native_server), 'ledger_rows': rows,
        })
        with lock:
            observations['reservations'] = list(reservations)
            observations['workers'] = [dict(allocation_id=key[0], boot_id=key[1],
                work_id=key[2], **payload) for key, payload in births.items()]
        (tmp_path / 'e2-observations.json').write_text(json.dumps(observations, indent=2))
        return consumed, rows

    class Interrupted(Exception):
        pass

    first_items = ['known', '__drop_response__']
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path / 'run', limits={
                'max_requests': 3, 'timeout_s': 45, 'cancel_grace_s': 3}) as run, \
                local_execution(workers=2, partitions=1, worker_mode='process'):
            reference = run.ref
            first = pipeline(first_items).take_all(max_rows=2, max_bytes=65536)
            assert first[0]['answer'] == 'ok'
            assert first[1]['error']['type'] == 'RemoteProtocolError'
            assert first[1]['error']['call'].get('request_sent') is not False
            assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'
            consumed, original_rows = snapshot(run, 'action-1-confirmed-before-interrupt')
            assert consumed == len(native_server) == len(original_rows) == 2
            assert len(reservations) == 2
            raise Interrupted()

    with RunContext.resume(reference) as run, \
            local_execution(workers=2, partitions=1, worker_mode='process'):
        assert pipeline(first_items).take_all(max_rows=2, max_bytes=65536) == first
        consumed, replay_rows = snapshot(run, 'action-1-replayed')
        assert consumed == len(native_server) == 2
        assert replay_rows == original_rows and len(reservations) == 2

        second = pipeline(['third-send', 'fourth-must-not-send']).take_all(
            max_rows=2, max_bytes=65536)
        assert second[0]['answer'] == 'ok'
        assert second[1]['error']['type'] == 'PromptBudgetExceededError'
        assert 'answer' not in second[1]
        assert run.journal.execution_commits('action-2')[-1]['status'] == 'acked'
        consumed, final_rows = snapshot(run, 'action-2-confirmed')
        assert consumed == len(native_server) == len(final_rows) == 3
        assert all(row in final_rows for row in original_rows)

    # Successful real reservations, not merely configured worker capacity,
    # establish two distinct process Workers across the two public actions.
    assert len(reservations) == 3
    assert [item['action_id'] for item in reservations] == ['action-1', 'action-1', 'action-2']
    assert reservations[0]['attempt'] == reservations[1]['attempt'] < reservations[2]['attempt']
    paid_pids = [births[(item['allocation_id'], item['boot_id'], item['work_id'])]
                 ['worker_process_id'] for item in reservations]
    assert paid_pids[0] == paid_pids[1] != paid_pids[2]
    assert os.getpid() not in paid_pids
    sent = [json.dumps(item) for item in native_server]
    assert 'known' in sent[0] and '__drop_response__' in sent[1]
    assert 'third-send' in sent[2]
    assert all('fourth-must-not-send' not in item for item in sent)
