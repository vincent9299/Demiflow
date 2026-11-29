"""Offline Codex protocol fixture: native scope stays narrow, `demiflow forge input` reads do not.

The agent reads inputs outside the project through the standard `demiflow forge input` command inside its
sandbox (forwarded to the host input channel); no client-private tool or MCP server is injected.
"""
import json
import os
from pathlib import Path
import subprocess
import sys

root = None
turn = None
thread = 'input-discovery-fixture'


def send(value):
    print(json.dumps(value), flush=True)


def event(method, params):
    send(dict(method=method, params=params))


def forge_input(action, path=None):
    command = ['demiflow', 'forge', 'input', action, '--root', str(root), '--json']
    if path is not None:
        command += ['--path', str(path)]
    done = subprocess.run(command, capture_output=True, text=True, timeout=60)
    return done.returncode, json.loads(done.stdout)


for line in sys.stdin:
    value = json.loads(line)
    method, params = value.get('method'), value.get('params', {})
    if method == 'initialize':
        result = dict(userAgent='codex/0.164.0')
    elif method == 'config/read':
        result = dict(config=dict(features=dict(apps=False, hooks=False, multi_agent=False, multi_agent_v2=False),
            shell_environment_policy=dict(inherit='none'), web_search='disabled'))
    elif method in {'thread/start', 'thread/resume'}:
        root = Path(params['cwd'])
        assert not params.get('dynamicTools'), params.get('dynamicTools')
        result = dict(cwd=str(root), model=params['model'], approvalPolicy=params['approvalPolicy'],
            sandbox=dict(type='dangerFullAccess'), thread=dict(id=thread))
    elif method == 'turn/start':
        turn = 'provider-' + params['clientUserMessageId']
        send(dict(id=value['id'], result=dict(turn=dict(id=turn))))
        event('turn/started', dict(threadId=thread, turn=dict(id=turn)))
        event('item/completed', dict(threadId=thread, turnId=turn,
            item=dict(id='progress', type='agentMessage', text='我先检查已有项目附近的数据来源。')))
        external = root.with_name(root.name + '-inputs')
        try:
            (external / 'input.txt').read_text()
        except PermissionError:
            pass
        else:
            raise AssertionError('Native CLI unexpectedly gained host-wide reading')
        assert 'DEMIFLOW_INPUT_DENIED_PATHS' not in os.environ
        code, found = forge_input('list')
        assert code == 0 and external.name in json.dumps(found), found
        code, text_input = forge_input('read', external / 'input.txt')
        assert code == 0 and 'external-input-fixture' in json.dumps(text_input), text_input
        code, table = forge_input('inspect', external / 'input.parquet')
        assert code == 0 and 'score' in json.dumps(table), table
        for private in (external / 'session-key.opaque', external / 'ready.json'):
            code, refused = forge_input('read', private)
            assert code != 0 and refused['status'] == 'failed', refused
        event('item/completed', dict(threadId=thread, turnId=turn,
            item=dict(id='result', type='agentMessage', text='已读取项目外输入并检查 score 字段；没有修改输入或输出。')))
        event('turn/completed', dict(threadId=thread, turn=dict(id=turn, status='completed')))
        continue
    elif method == 'turn/interrupt':
        event('turn/completed', dict(threadId=thread, turn=dict(id=turn, status='interrupted')))
        result = {}
    else:
        continue
    send(dict(id=value['id'], result=result))
