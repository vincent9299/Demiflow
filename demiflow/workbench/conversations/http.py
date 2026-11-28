"""Small authenticated project routes. Events use bounded cursor long polling."""
import json
import re
import time

from demiflow.workbench.conversations.common import identifier
from demiflow.forge.schema import integer, reject
from demiflow.forge.wire import wire

GET_FIELDS = {
    'dev-capabilities': (set(), set()),
    'dev-conversation': (set(), set()),
    'dev-project-turns': (set(), {'offset', 'limit', 'kind', 'session_id'}),
    'dev-sessions': (set(), {'offset', 'limit'}),
    'dev-session': ({'session_id'}, set()),
    'dev-stats': ({'session_id'}, set()),
    'dev-context': ({'session_id', 'turn_id'}, set()),
    'dev-events': ({'session_id'}, {'after_sequence', 'limit', 'wait_ms', 'include_session'}),
    'dev-replay': ({'session_id'}, {'limit', 'max_turns', 'before_sequence'}),
    'dev-output': ({'session_id', 'item_id'}, {'after_sequence', 'turn_id', 'provider_epoch', 'from_sequence', 'through_sequence'}),
}
POST_FIELDS = {
    'dev-steer': ({'session_id', 'turn_id', 'submission_id', 'text'}, {'from_queue'}),
    'dev-enqueue': ({'session_id', 'turn_id', 'submission_id', 'text'}, {'auto_review', 'purpose'}),
    'dev-queue-change': ({'session_id', 'submission_id', 'action'}, set()),
    'dev-compact': ({'session_id', 'submission_id', 'expected_revision'}, set()),
    'dev-prewarm': (set(), {'session_id', 'provider_id', 'session_kind'}),
    'dev-session-create': ({'request_id', 'provider_id'}, {'new_conversation', 'session_kind'}),
    'dev-turn-start': ({'session_id', 'submission_id', 'expected_revision', 'text'}, {'operation', 'auto_review', 'purpose'}),
    'dev-input': ({'session_id', 'turn_id', 'pending_request_id', 'expected_digest', 'answer'}, set()),
    'dev-cancel': ({'session_id', 'turn_id', 'request_id'}, set()),
    'dev-recover': ({'session_id', 'expected_revision'}, set()),
}


def disabled():
    return dict(
        format='demiflow_development_chat_v1',
        enabled=False,
        start=False,
        mode=None,
        service_configured=False,
        project_authorized=False,
        reason='当前服务尚未启用项目开发。已有运行许可不会自动授予开发权限。',
        providers=[],
    )


def get(server, workspace, root, name, query, *, consumer_closed=None):
    for key in ('offset', 'limit', 'after_sequence', 'before_sequence', 'wait_ms', 'from_sequence', 'through_sequence', 'max_turns'):
        if key in query and (type(query[key]) is not str or not re.fullmatch(r'[0-9]{1,16}', query[key])):
            reject('Invalid integer query field: ' + key, 'invalid_request')
    if 'include_session' in query and query['include_session'] not in {'0', '1'}:
        reject('include_session must be 0 or 1', 'invalid_request')
    service = server.development
    if name == 'dev-capabilities':
        if service is not None and service.remote:
            return service.capabilities(workspace, root, consumer_closed=consumer_closed)
        return service.capabilities(workspace, root) if service else disabled()
    if service is None:
        reject('Project development is not enabled')
    service.project(workspace, root)
    if service.remote:
        return service.forward(workspace, root, name, query, consumer_closed=consumer_closed)
    if name == 'dev-conversation':
        return service.conversation(workspace, root)
    if name == 'dev-project-turns':
        return service.store.project_turns(
            workspace, int(query.get('offset', 0)), int(query.get('limit', 20)),
            query.get('kind', 'all'), query.get('session_id'),
        )
    sid = query.get('session_id')
    if name == 'dev-sessions':
        return service.sessions(workspace, root, int(query.get('offset', 0)), int(query.get('limit', 20)))
    if name == 'dev-session':
        return service.show(workspace, sid)
    if name == 'dev-stats':
        from .stats import read
        return read(service.store, workspace, sid)
    if name == 'dev-context':
        service.store.show(workspace, sid)
        turn = service.store.turn(query['turn_id'])
        if turn['session'] != sid:
            reject('Turn does not belong to session', 'not_found')
        value = json.loads(turn['context']) if turn['context'] else None
        if value is not None:
            value.pop('binding', None)
            value['delivery'] = turn['delivery']
        return dict(context=value)
    if name == 'dev-replay':
        before = int(query['before_sequence']) if 'before_sequence' in query else None
        return service.store.replay(
            workspace, sid, limit=int(query.get('limit', 100)),
            max_turns=int(query.get('max_turns', 12)), before_sequence=before,
        )
    after = int(query.get('after_sequence', 0))
    if name == 'dev-output':
        selected_turn = query.get('turn_id')
        selected_epoch = query.get('provider_epoch')
        if selected_turn is not None:
            service.store.show(workspace, sid)
            turn = service.store.turn(identifier(selected_turn))
            if turn['session'] != sid:
                reject('Turn does not belong to session', 'not_found')
        if selected_epoch is not None:
            identifier(selected_epoch)
            if selected_turn is None:
                reject('An output epoch requires a turn identity', 'invalid_request')
        first = last = None
        if 'from_sequence' in query or 'through_sequence' in query:
            if not {'from_sequence', 'through_sequence'} <= query.keys():
                reject('An output segment requires both sequence bounds', 'invalid_request')
            first = integer(int(query['from_sequence']), 1, 2**53)
            last = integer(int(query['through_sequence']), first, 2**53)
            if selected_turn is None:
                reject('An output segment requires a turn identity', 'invalid_request')
            after = max(after, first - 1)
        page = service.store.events(workspace, sid, after, 50)
        if last is not None and (last > page['last_sequence'] or after > last):
            reject('Output segment exceeds saved history', 'conflict')
        chunks = []
        item_id = query['item_id']
        for e in page['events']:
            if (selected_turn is not None and e['turn_id'] != selected_turn
                    or selected_epoch is not None and e['provider_epoch'] != selected_epoch
                    or first is not None and not first <= e['sequence'] <= last):
                continue
            data, kind = e['data'], e['type']
            matches = (
                data.get('item_id') == item_id or data.get('id') == item_id or
                (kind == 'message.user' and item_id == e['turn_id'] + ':user') or
                (kind == 'change.observed' and item_id == 'change:' + str(e['sequence'])) or
                (kind == 'check.reference' and item_id == 'check:' + str(e['sequence']))
            )
            if matches:
                chunks.append(dict(
                    sequence=e['sequence'],
                    type=kind,
                    text=data.get('text', wire(data, 65536).decode()),
                ))
        return dict(
            chunks=chunks,
            next_sequence=min(page['next_sequence'], last) if last is not None else page['next_sequence'],
            last_sequence=last if last is not None else page['last_sequence'],
        )
    wait_ms = integer(int(query.get('wait_ms', 0)), 0, 1500)
    include_session = query.get('include_session') == '1'
    if not server.development_readers.acquire(blocking=False):
        reject('Development subscriptions are full', 'busy')
    try:
        until = time.monotonic() + wait_ms / 1000
        while True:
            result = service.store.events(workspace, sid, after, int(query.get('limit', 50)))
            now = time.monotonic()
            if result['events'] or now >= until or (consumer_closed and consumer_closed()):
                if include_session:
                    result['session'] = service.show(workspace, sid)
                return result
            service.wait_update(min(.025, until - now))
    finally:
        server.development_readers.release()


def post(server, workspace, root, name, request, *, consumer_closed=None):
    if name in {'dev-turn-start', 'dev-enqueue'} and 'auto_review' in request and type(request['auto_review']) is not bool:
        reject('auto_review must be a boolean', 'invalid_request')
    if name == 'dev-session-create' and 'new_conversation' in request and type(request['new_conversation']) is not bool:
        reject('new_conversation must be a boolean', 'invalid_request')
    service = server.development
    if service is None:
        reject('Project development is not enabled')
    if service.remote:
        if name == 'dev-prewarm':
            return dict(status='unsupported')
        return service.forward(workspace, root, name, request, mutation=True, consumer_closed=consumer_closed)
    if name == 'dev-turn-start' and request.get('operation', 'message') != 'message':
        reject('Unsupported conversation operation', 'invalid_request')
    if 'purpose' in request and request['purpose'] not in {'message', 'review', 'repair'}:
        reject('Invalid development request purpose', 'invalid_request')
    actions = {
        'dev-prewarm': service.prewarm,
        'dev-steer': service.steer,
        'dev-enqueue': service.enqueue,
        'dev-queue-change': service.change_queue,
        'dev-session-create': service.create_project,
        'dev-turn-start': service.start_project,
        'dev-compact': service.compact,
        'dev-input': service.input,
        'dev-cancel': service.cancel,
        'dev-recover': service.recover,
    }
    with service.lock:
        result = actions[name](workspace, root, **request)
    service.notify()
    return result
