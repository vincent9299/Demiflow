"""A development turn's streamed events: batching before the store, and the store's reserve for kept events."""
from __future__ import annotations

import json

import pytest

from demiflow.forge.schema import ForgeError
from demiflow.workbench.conversations.common import root_identity
from demiflow.workbench.conversations.policy import Limits
from demiflow.workbench.conversations.store import Store
from demiflow.workbench.conversations.turn_events import WINDOW, TurnEvents

PROGRESS = '正在执行回合后静态检查与独立评审…'


class Clock:
    now = 0.0

    def __call__(self):
        return self.now


class Recorder:
    def __init__(self):
        self.log = []

    def events_batch(self, tid, items):
        self.log.append(('batch', [(kind, dict(data)) for kind, data, control in items]))

    def event(self, tid, kind, data):
        self.log.append(('event', kind, dict(data)))


def writer():
    clock, store = Clock(), Recorder()
    return TurnEvents(store, 't1', lambda: None, clock=clock), clock, store


def thinking(text, item='block-1'):
    return dict(item_id=item, text=text, channel='process')


def test_usage_samples_do_not_split_a_thinking_block():
    events, clock, store = writer()
    for index in range(10):
        events.emit('message.delta', thinking(f'step {index}. '))
        events.emit('usage.observed', dict(sample=index))
    assert store.log == []
    clock.now += 2 * WINDOW
    events.due()
    [(label, batch)] = store.log
    assert batch[0] == ('message.delta', thinking(''.join(f'step {index}. ' for index in range(10))))
    assert batch[1:] == [('usage.observed', dict(sample=index)) for index in range(10)]


def test_text_of_a_silent_provider_is_flushed_once_the_window_passed():
    events, clock, store = writer()
    events.emit('message.delta', thinking('partial'))
    clock.now += WINDOW / 2
    events.due()
    assert store.log == []
    clock.now += 2 * WINDOW
    events.due()
    events.due()
    assert store.log == [('batch', [('message.delta', thinking('partial'))])]


def test_tool_items_and_completed_messages_still_end_a_merge():
    events, clock, store = writer()
    events.emit('message.delta', thinking('before the tool'))
    events.emit('item.updated', dict(id='tool', status='running'))
    events.emit('message.delta', thinking('after the tool'))
    events.emit('message.completed', thinking('before the toolafter the tool'))
    assert store.log == [
        ('batch', [('message.delta', thinking('before the tool')), ('item.updated', dict(id='tool', status='running'))]),
        ('batch', [('message.delta', thinking('after the tool')),
                   ('message.completed', thinking('before the toolafter the tool'))]),
    ]


def test_a_message_completed_again_with_the_same_text_is_stored_once():
    events, clock, store = writer()
    events.emit('message.delta', thinking('Plan the change'))
    events.emit('message.completed', dict(thinking('Plan the change.'), status='streaming', interrupted=False))
    events.emit('message.completed', dict(thinking('Plan the change.'), status='complete', interrupted=False))
    events.emit('message.completed', dict(thinking('Plan the change.', item='block-2'), status='complete'))
    events.emit('message.completed', dict(thinking('Plan the change, then test.'), status='complete'))
    events.emit('message.completed', dict(thinking('Plan the change, then test.'), status='incomplete', interrupted=True))
    events.flush()
    completed = [(data['item_id'], data['text'], data.get('status')) for entry in store.log if entry[0] == 'batch'
                 for kind, data in entry[1] if kind == 'message.completed']
    assert completed == [('block-1', 'Plan the change.', 'streaming'), ('block-2', 'Plan the change.', 'complete'),
                         ('block-1', 'Plan the change, then test.', 'complete'),
                         ('block-1', 'Plan the change, then test.', 'incomplete')]


def test_identical_review_progress_is_stored_once_after_the_streamed_text():
    events, clock, store = writer()
    events.emit('message.delta', thinking('last words'))
    running = dict(stage='independent_review', status='running', detail=PROGRESS)
    for _ in range(50):
        events.progress(dict(running))
    events.progress(dict(running, detail=PROGRESS + '（Read flows/main.py）'))
    events.progress(dict(running))
    assert store.log == [
        ('batch', [('message.delta', thinking('last words'))]),
        ('event', 'review.progress', running),
        ('event', 'review.progress', dict(running, detail=PROGRESS + '（Read flows/main.py）')),
        ('event', 'review.progress', running),
    ]


def turn(tmp_path, **limits):
    store = Store(tmp_path / 'state', Limits(**limits), initialize=True)
    project = tmp_path / 'project'
    project.mkdir()
    identity = root_identity(project)
    sid = store.create('w', identity, 'codex', 'r1', 'pol')['id']
    return store, store.submit('w', sid, 's1', 0, 'task', identity, 'pol')[0]['id']


def stored(store, tid):
    with store.connect() as db:
        return [json.loads(body) for (body,) in db.execute('SELECT body FROM events WHERE turn=? ORDER BY sequence', (tid,))]


def test_live_only_events_stop_at_the_reserve_and_kept_events_still_fit(tmp_path):
    store, tid = turn(tmp_path, events_per_turn=30)
    for index in range(40):
        store.event(tid, 'message.delta', thinking(f'thought {index}'))
        store.event(tid, 'review.progress', dict(stage='independent_review', round=index))
    events = stored(store, tid)
    assert [event['type'] for event in events].count('stream.truncated') == 1
    assert len(events) == 28 and events[0]['type'] == 'message.user'
    assert events[-1]['type'] == 'stream.truncated' and events[-1]['data']['reason'] == 'turn_event_reserve'
    assert events[-1]['data']['events'] == 27
    store.event(tid, 'message.completed', thinking('the whole block'))
    store.event(tid, 'message.delta', dict(item_id='answer', text='kept', channel='answer'))
    assert store.event(tid, 'message.delta', dict(item_id='summary', text='late', channel='summary')) is None
    with pytest.raises(ForgeError, match='Turn event budget exceeded'):
        store.event(tid, 'item.updated', dict(id='tool', status='completed'))
    assert [event['type'] for event in stored(store, tid)[28:]] == ['message.completed', 'message.delta']
    assert store.turn(tid)['events'] == 30


def test_large_thinking_text_stops_before_the_byte_reserve(tmp_path):
    store, tid = turn(tmp_path, output_bytes=64 * 1024)
    block = 'x' * 30000
    store.event(tid, 'message.delta', thinking(block))
    assert store.event(tid, 'message.delta', thinking(block)) is None
    store.event(tid, 'message.completed', thinking(block + block[:100]))
    assert [event['type'] for event in stored(store, tid)] == [
        'message.user', 'message.delta', 'stream.truncated', 'message.completed']
