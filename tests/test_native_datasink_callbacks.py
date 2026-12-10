"""Public Datasink hooks on actual generic native sinks, not KV-specific hooks."""
from _publication_consumer_fixtures import consume_target, write_facts
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import json

import pytest

from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.journal.run_journal import RunJournal
from native_datasink_support import CallbackSink


def _source(events):
    def observe(row):
        with events.open('a') as stream: stream.write(json.dumps(['source'])+'\n')
        return row
    return data.from_items([{'id':1}, {'id':2}]).map(observe)


def _events(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def test_callbacks_surround_real_input_and_confirmed_aggregate(tmp_path):
    events = tmp_path/'events'
    sink = CallbackSink(events)
    with RunContext.start(tmp_path/'run'), _local_execution(workers=1):
        result = consume_target(_source(events), sink, mode='write')
    receipt, = result.write_receipts.values()
    assert receipt['data']['written_rows'] == 2
    calls = _events(events)
    assert calls[0] == ['start'] and calls[-1] == ['complete', 2]
    assert calls.count(['start']) == calls.count(['prepare']) == calls.count(['commit']) == 1
    assert calls.count(['source']) == 2
    assert not any(c[0]=='failed' for c in calls)


def test_failure_hook_runs_once_and_cannot_replace_original_error(tmp_path):
    events = tmp_path/'events'
    with pytest.raises(ValueError, match='original native preparation failure') as caught:
        with RunContext.start(tmp_path/'run'), _local_execution(workers=1):
            consume_target(_source(events), CallbackSink(events, 'prepare_failure'), mode='write')
    calls = _events(events)
    assert calls[0] == ['start']
    assert len([c for c in calls if c[0]=='failed']) == 1
    assert not any(c[0] in {'complete', 'commit'} for c in calls)
    assert any('secondary failure callback failure' in note for note in caught.value.__notes__)


def test_completion_callback_failure_keeps_ack_and_resume_does_not_rewrite(tmp_path):
    events = tmp_path/'events'
    with pytest.raises(RuntimeError, match='completion callback failure') as caught:
        with RunContext.start(tmp_path/'run') as run, _local_execution(workers=1):
            reference = run.ref
            consume_target(_source(events), CallbackSink(events, 'complete_failure'), mode='write')
    assert any('after confirmed publication' in note for note in caught.value.__notes__)
    journal = RunJournal(tmp_path/'run')
    before = write_facts(journal)
    assert before and all(c['status']=='acked' for c in before)
    sink = CallbackSink(events, 'complete_failure')
    with RunContext.resume(reference), _local_execution(workers=1):
        result = consume_target(_source(events), sink, mode='write')
    assert write_facts(journal) == before
    calls = _events(events)
    # Recovery inspects the original ACK; a notification failure cannot replay
    # arbitrary business hooks or create a second completion transaction.
    assert calls.count(['start']) == calls.count(['complete', 2]) == 1
    assert calls.count(['prepare']) == calls.count(['commit']) == 1
    assert calls.count(['source']) == 2
    assert not any(c[0]=='failed' for c in calls)
    receipt, = result.write_receipts.values()
    assert receipt['data']['written_rows'] == 2
