import hashlib
import json

import pytest

from demiflow.workbench.projects import workspace as ws
from demiflow.forge.platform import content_digest
from test_workbench_native_submission import root, execute
from test_forge_runs import rows
from _forge_project_fixtures import declare_existing_flow
from demiflow.forge.runs import manager as runs
from test_collect_flow_contract import document, picture


@pytest.mark.parametrize('family', ['document', 'image', 'wiki'])
def test_sealed_collect_nodes_and_external_object_binding(root, family):
    from demiflow.forge.project import load_project, save_project
    _, control = load_project(root)
    expected = content_digest(control)
    control['locations']['local'] = {'root': 'data', 'writable': True}
    save_project(root, control, expected=expected)
    _, workspace, _ = ws.load_workspace(root)
    ws.bind_platform(root, expected=workspace['platform']['digest'], extras=['images', 'wikitext'])
    _, workspace, _ = ws.load_workspace(root)
    ws.set_budgets(root, {'memory_bytes': 1024**3, 'cancel_grace_s': 20}, expected=content_digest(workspace))
    if family == 'wiki':
        expression = "data.from_items([{'text': '[[A|label]] {{lang|en|word}}'}]).map(ParseWikitext(column='text', output='syntax', max_chars=4096, max_bytes=65536), execution='thread')"
        columns = ['text']
    else:
        raw = picture() if family == 'image' else json.dumps(document()).encode()
        obj = root / 'data/object'
        obj.write_bytes(raw)
        ref = {'uri': obj.as_uri(), 'sha256': hashlib.sha256(raw).hexdigest()}
        expression = 'data.from_items(' + repr([{'ref': ref}]) + ").map_fetch(request='ref', output='fetched', policy=FetchPolicy(local=LocalSource(" + repr(str(root / 'data')) + ")), layout='bytes', max_bytes=65536).map(raw_payload)"
        if family == 'image':
            expression += ".map(EncodeImage(column='raw', output='image', profile='oriented_white_bicubic_v1', max_side=17, max_bytes=65536, memory_bytes=268435456, timeout_s=5), execution='thread')"
            columns = ['image']
        else:
            expression += ".map(DecodeDocument(column='raw', output='document', max_bytes=65536), execution='thread')"
            columns = ['raw']
    source = ("from demiflow import data\n"
        "from demiflow.lance.model import LanceWriteSpec\n"
        "from demiflow.collect import FetchPolicy, LocalSource\n"
        "from demiflow.collect.documents import DecodeDocument\n"
        "from demiflow.collect.image_resize import EncodeImage\n"
        "from demiflow.collect.wiki_syntax import ParseWikitext\n"
        "def raw_payload(row):\n"
        "    result = row['fetched']\n"
        "    if result['status'] != 'ok': raise ValueError(result['detail'])\n"
        "    return {**row, 'raw': result['body']}\n"
        "def run(*, target):\n    return " + expression + ".select_columns(" + repr(columns)
        + ").write(LanceWriteSpec(target['uri'], mode='create'), mode='create').run()\n")
    (root / 'flows/collect.py').write_text(source)
    parameters = {'format': 'demiflow_forge_flow_parameters_v1', 'arguments': {
        'target': {'kind': 'output', 'location_id': 'local', 'relative_uri': 'collect.lance'}}}
    (root / 'flows/collect.json').write_text(json.dumps(parameters))
    declare_existing_flow(root, 'flows/collect.py:run', params='flows/collect.json')
    prepared = runs.prepare(root, 'flows/collect.py:run', params='flows/collect.json')
    result = execute(root, prepared)
    assert result['status'] == 'succeeded', result
    output = result['outputs'][0]
    assert output['status'] == 'committed'
    assert output['result']['ref']['row_count'] == 1
    fact = output['result']['write_fact']
    assert fact['occurrence_id'] == output['occurrence_id']
    from demiflow.execution.journal.run_journal import RunJournal
    ack = RunJournal(runs.directory(root, result['run_id'])).execution_commit(fact['commit_id'])
    assert ack['status'] == 'acked' and ack['action_id'] == fact['scope_id']
    receipt = ack['receipts']['lance']
    assert receipt['status'] == 'committed'
    assert receipt['data']['status'] == 'committed' and receipt['data']['written_rows'] == 1
    assert receipt['data']['committed_version'] == output['result']['ref']['lance_version'] == 1
    assert receipt['data']['uri'] == output['uri']
    if family == 'image':
        assert rows(root, result)[0]['image']['data_url'].startswith('data:image/jpeg;base64,')
    elif family == 'document':
        import lance
        _, reference, path = runs.result_table(root, result['run_id'], 'target', attempt=1)
        assert lance.dataset(path, version=reference.lance_version).to_table().to_pylist()[0]['raw'] == raw
    elif family == 'wiki':
        assert rows(root, result)[0]['text'] == '[[A|label]] {{lang|en|word}}'
