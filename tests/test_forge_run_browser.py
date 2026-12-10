"""Actual browser execution through a transparent loopback TCP forward."""
from _forge_project_fixtures import declare_existing_flow
import json
import os
from pathlib import Path
import select
import shutil
import socket
import socketserver
import threading
import sys
import time

import pytest

from test_forge_runs import base, root, wait
from demiflow.forge.runs import manager as runs

from demiflow.workbench.api import WorkspaceServer


@pytest.fixture(autouse=True)
def private_domain(tmp_path,monkeypatch):
    monkeypatch.setenv('DEMIFLOW_FORGE_DOMAIN',str(tmp_path/'runtime-domain'))


def test_browser_prepare_run_reconnect_compare_and_continue(root, tmp_path):
    playwright = pytest.importorskip('playwright.sync_api')
    expect = playwright.expect
    expect.set_options(timeout=65000)
    executable = Path(os.environ.get('FORGE_CHROMIUM', '/yzp/zhaozy/yangzepeng/0905/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome'))
    if not executable.is_file():
        pytest.skip('Set FORGE_CHROMIUM to an installed Chromium binary')
    if os.environ.get('FORGE_STAGE3_DEMO_ROOT'):
        destination = Path(os.environ['FORGE_STAGE3_DEMO_ROOT'])
        shutil.copytree(root, destination)
        root = destination
    (root / 'flows/continue_result.py').write_text('''from demiflow import data

def take_one(*, source, target):
    """从固定版本输入中取一个 case，另存为新的实验结果。"""
    return data.read_lance(source['uri'], version=source['version']).limit(1).write_lance(target['uri'], mode='create').run()
''')
    (root / 'flows/continue_result.json').write_text(json.dumps({
        'format': 'demiflow_forge_flow_parameters_v1', 'arguments': {
            'source': {'kind': 'table', 'alias': 'candidates'},
            'target': {'kind': 'output', 'location_id': 'local', 'relative_uri': 'continued.lance'}}}))
    declare_existing_flow(root, 'flows/continue_result.py:take_one', params='flows/continue_result.json')
    # Each authored variant has its own entry and saved parameter binding.
    for variant in ('a', 'b'):
        document = json.loads((root / f'flows/select_{variant}.json').read_text())
        document['arguments'].pop('minimum')
        path = f'flows/config_{variant}.json'
        (root / path).write_text(json.dumps(document))
        declare_existing_flow(root, f'flows/questions.py:select_{variant}', params=path)
    output_dir = Path(os.environ.get('FORGE_ACCEPTANCE_DIR', str(tmp_path)))
    output_dir.mkdir(parents=True, exist_ok=True)
    from demiflow.workbench.projects import registry
    registry_path = tmp_path / 'project-python.json'
    key = registry.add(registry_path, root, allow_runs=True)['workspace_id']
    registry.set_python(registry_path, key, python=sys.executable,
        expected=registry.projects(registry.load_registry(registry_path))['digest'])
    server = WorkspaceServer(None, registry=registry_path, enable_runs=True)
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()

    class Forward(socketserver.BaseRequestHandler):
        def handle(self):
            with socket.create_connection(server.server_address, timeout=60) as upstream:
                peers = {self.request: upstream, upstream: self.request}
                while True:
                    readable, _, _ = select.select(list(peers), [], [], 60)
                    if not readable:
                        return
                    for source in readable:
                        chunk = source.recv(65536)
                        if not chunk:
                            return
                        peers[source].sendall(chunk)

    class ForwardServer(socketserver.ThreadingTCPServer):
        daemon_threads = True
    forward = ForwardServer(('127.0.0.1', 0), Forward)
    forward_thread = threading.Thread(target=forward.serve_forever, daemon=True)
    forward_thread.start()
    origin = 'http://localhost:' + str(forward.server_address[1])
    errors = []
    evidence = {'workspace': str(root), 'browser_origin': origin, 'server_origin': server.origin}
    try:
        with playwright.sync_playwright() as runtime:
            browser = runtime.chromium.launch(executable_path=str(executable), headless=True,
                args=['--no-sandbox', '--disable-dev-shm-usage'])
            context = browser.new_context(viewport={'width': 1600, 'height': 1050}, device_scale_factor=1)
            pending_reads = set()
            def observe_reads(context):
                pending_reads.clear()
                def requested(request):
                    endpoint = request.url.split('?', 1)[0].rsplit('/', 1)[-1]
                    if endpoint in {'graph', 'graph-source', 'plan-preview',
                                    'plan-node-detail', 'plan-pipeline-source'}:
                        pending_reads.add(request)
                context.on('request', requested)
                context.on('requestfinished', lambda request: pending_reads.discard(request))
                context.on('requestfailed', lambda request: pending_reads.discard(request))
            observe_reads(context)
            page = context.new_page()
            page.set_default_timeout(90000)
            page.on('pageerror', lambda error: errors.append(str(error)))
            page.goto(origin + '/#token=' + server.token)
            page.locator('#workspace-name').filter(has_text='question-experiments').wait_for()
            def nav(label):
                page.get_by_role('navigation', name='项目功能').get_by_role('button', name=label, exact=True).click()
            def select_entry(entry):
                nav('管线')
                back = page.locator('.wb-actions').get_by_role('button', name='返回当前配置', exact=True)
                if back.is_visible():
                    back.click()
                page.get_by_role('complementary', name='管线导航').get_by_role('button', name=entry, exact=True).click()
                expect(page.locator('.wb-node').first).to_be_visible(timeout=65000)
                run_button = page.locator('.wb-actions').get_by_role('button', name='运行', exact=True)
                expect(run_button).to_be_enabled()
                # Selecting an entry also reads its source and compiles a
                # preview through the bounded HTTP worker. Finish those reads
                # before this test submits; do not retry or hide admission errors.
                deadline = time.monotonic() + 65000 / 1000
                while pending_reads or not run_button.is_enabled():
                    assert time.monotonic() < deadline, [r.url.split('?', 1)[0] for r in pending_reads]
                    page.wait_for_timeout(20)
            def submit():
                page.locator('.wb-actions').get_by_role('button', name='运行', exact=True).click()
            def run(variant, paused=False):
                select_entry('flows/questions.py:select_' + variant)
                held = []
                if paused:
                    page.route('**/run-start', lambda route: held.append(route))
                with page.expect_response('**/run-prepare', timeout=90000) as prepared:
                    with page.expect_response('**/run-admission', timeout=90000) as admitted:
                        submit()
                    admission = admitted.value
                    assert admission.ok, admission.text()
                    assert admission.json()['status'] == 'requires_prepare', admission.text()
                response = prepared.value
                assert response.ok, response.text()
                identity = response.json()['run_id']
                page.wait_for_function('id=>ForgeView.decodeView(location.hash)?.run_id===id', arg=identity)
                expect(page.locator('.wb-run-bar > .wb-tag')).to_have_text('待启动' if paused else '已完成',timeout=90000)
                return identity, held
            def pick(identity):
                entry=runs.show(root,identity)['entry']
                select_entry(entry)
                page.locator('.wb-actions').get_by_role('button', name='运行记录', exact=True).click()
                page.get_by_label('运行记录',exact=True).select_option(identity)
                expect(page.locator('.wb-run-bar')).to_contain_text(identity[-10:])
            def output():
                page.get_by_role('button',name='输出结果',exact=True).click()
            def get(endpoint, **params):
                response = context.request.get(origin + '/api/workspaces/' + key + '/' + endpoint, params=params,
                                               headers={'X-Forge-Token': server.token})
                assert response.ok, response.status
                return response
            a, held = run('a', paused=True)
            assert runs.show(root,a)['status']=='prepared'
            assert not Path(runs.show(root,a)['outputs'][0]['uri']).exists()
            page.wait_for_function('() => ForgeView.decodeView(location.hash)?.kind==="run"')
            for _ in range(100):
                if held:break
                page.wait_for_timeout(20)
            assert held
            page.screenshot(path=str(output_dir/'01-prepared-run.png'),full_page=True)
            started=held[0].fetch(timeout=90000);assert started.ok,started.text()
            held[0].fulfill(response=started)
            context.close()
            context=browser.new_context(viewport={'width':1600,'height':1050})
            observe_reads(context)
            page=context.new_page();page.set_default_timeout(90000)
            page.on('pageerror',lambda error:errors.append(str(error)))
            page.goto(origin+'/#token='+server.token)
            pick(a)
            expect(page.locator('.wb-run-bar > .wb-tag')).to_have_text('已完成',timeout=90000)
            output()
            expect(page.locator('.wb-result-preview tbody tr')).to_have_count(2)
            def sample(alias, case_id):
                binding = get('table', alias=alias).json()['binding']['digest']
                matched = get('sample', alias=alias, match=json.dumps({'field':'case_id','value':case_id}),
                              expected_binding=binding).json()
                assert matched['binding']['digest'] == binding
                return binding, matched['rows']
            binding, candidates = sample('candidates','c01')
            assert len(candidates) == 1
            image = get('media', alias='candidates', field='image_uri', row_id=candidates[0]['_rowid'],
                        expected_binding=binding)
            assert image.headers['x-forge-binding'] == binding
            assert image.headers['content-type'] == 'image/jpeg' and image.body().startswith(b'\xff\xd8')
            page.screenshot(path=str(output_dir/'02-result-and-input.png'),full_page=True)
            b, _ = run('b')
            page.evaluate("([left,right])=>{const {v,workspace}=ForgeView.decodeView(location.hash);location.hash=ForgeView.encodeView({v,workspace,kind:'run_compare',left,right})}",[a,b])
            page.get_by_role('heading',name='两次运行对比',exact=True).wait_for()
            assert page.evaluate('ForgeView.decodeView(location.hash).kind')=='run_compare'
            page.reload();page.get_by_role('heading',name='两次运行对比',exact=True).wait_for()
            assert '2 行' in page.locator('.wb-results').inner_text() and '1 行' in page.locator('.wb-results').inner_text()
            page.screenshot(path=str(output_dir/'03-actual-ab-results.png'),full_page=True)
            pick(a);output()
            alias_b = 'run:' + b + ':target:1'
            assert [len(sample(alias_b, case)[1]) for case in ('c01','c02')] == [1,0]
            # Current main previews results automatically and exposes the
            # continuation/alias contracts through HTTP; their old buttons
            # no longer exist. Verify those contracts and reopen the real run.
            def post(endpoint, body):
                response = context.request.post(origin + '/api/workspaces/' + key + '/' + endpoint,
                    data=body, headers={'X-Forge-Token': server.token}, timeout=90000)
                assert response.ok, response.text()
                return response.json()
            prepared = post('run-prepare', dict(entry='flows/continue_result.py:take_one',
                params='flows/continue_result.json', inputs={'source':'run:'+a+':target:1'}, new_outputs=True))
            post('run-start', dict(run_id=prepared['run_id'], expected=prepared['digest'],
                                  expected_attempt=prepared['attempt']))
            c = prepared['run_id']
            assert wait(root, c)['status'] == 'succeeded'
            pick(c)
            expect(page.locator('.wb-run-bar > .wb-tag')).to_have_text('已完成',timeout=90000)
            continued=runs.show(root,c,include_report=True)
            assert continued['report']['binding']['tables']['run:'+a+':target:1']['reference']['ref']==runs.show(root,a)['outputs'][0]['result']['ref']
            selected = page.locator('.wb-node').last
            selected.click()
            label = selected.get_attribute('aria-label')
            reference = page.evaluate('ForgeView.decodeView(location.hash)')
            assert reference['run_id'] == c
            assert all(reference.get(key) for key in ('node_id', 'action_id', 'occurrence_id', 'plan_id'))
            page.reload()
            expect(page.locator('.wb-node[aria-pressed="true"]')).to_have_attribute('aria-label', label)
            assert page.evaluate('ForgeView.decodeView(location.hash)') == reference
            output()
            post('run-attach', dict(run_id=c, attempt=continued['attempt'], output='target',
                alias='continued_case', expected_result=continued['outputs'][0]['result_digest']))
            page.reload()
            retained = get('table', alias='continued_case').json()
            assert retained['binding']['reference']['ref'] == runs.show(root,c)['outputs'][0]['result']['ref']
            assert not errors,errors
            evidence.update(runs={'a':a,'b':b,'continued':c},browser_errors=errors,
                checks=['prepare has not executed while start delivery held','actual TCP forward',
                        'browser disconnect','native A/B results','fixed input and Case image',
                        'explicit business key/missing match','fixed result continuation via HTTP','node URL reload','result alias via HTTP'])
            browser.close()
        (output_dir / 'browser-evidence.json').write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + '\n')
    finally:
        forward.shutdown()
        forward.server_close()
        server.shutdown()
        server.server_close()
        forward_thread.join(timeout=3)
        server_thread.join(timeout=3)


def test_prepared_view_observes_external_start_and_partial_cancel(root, tmp_path):
    from test_forge_run_faults import _slow
    playwright = pytest.importorskip('playwright.sync_api')
    expect = playwright.expect
    expect.set_options(timeout=65000)
    executable = Path(os.environ.get('FORGE_CHROMIUM', '/yzp/zhaozy/yangzepeng/0905/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome'))
    if not executable.is_file():
        pytest.skip('Set FORGE_CHROMIUM to an installed Chromium binary')
    value = _slow(root)
    from demiflow.workbench.projects import registry
    registry_path = tmp_path / 'project-python.json'
    key = registry.add(registry_path, root, allow_runs=True)['workspace_id']
    registry.set_python(registry_path, key, python=sys.executable,
        expected=registry.projects(registry.load_registry(registry_path))['digest'])
    server = WorkspaceServer(None, registry=registry_path, enable_runs=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with playwright.sync_playwright() as runtime:
            browser = runtime.chromium.launch(executable_path=str(executable), headless=True,
                args=['--no-sandbox', '--disable-dev-shm-usage'])
            page = browser.new_page(viewport={'width': 1600, 'height': 1050})
            page.set_default_timeout(90000)
            page.goto(server.origin + '/#token=' + server.token)
            page.get_by_role('navigation',name='项目功能').get_by_role('button',name='管线',exact=True).click()
            page.get_by_role('complementary', name='管线导航').get_by_role('button', name=value['entry'], exact=True).click()
            expect(page.locator('.wb-node').first).to_be_visible()
            page.locator('.wb-actions').get_by_role('button', name='运行记录', exact=True).click()
            expect(page.get_by_label('运行记录',exact=True)).to_have_value(value['run_id'], timeout=90000)
            page.get_by_role('button',name='开始这次运行',exact=True).wait_for()
            runs.start(root,value['run_id'],expected=value['digest'])
            page.locator('.wb-partial').wait_for()
            page.get_by_role('button',name='输出结果',exact=True).click()
            expect(page.locator('.wb-result-preview tbody tr')).to_have_count(3)
            fixed_version = page.locator('.wb-result-preview').get_attribute('data-version')
            page.get_by_role('button',name='停止',exact=True).click()
            page.get_by_role('button', name='确认停止', exact=True).click()
            expect(page.locator('.wb-run-bar > .wb-tag')).to_have_text('已停止',timeout=90000)
            expect(page.locator('.wb-result-preview')).to_have_attribute('data-version', fixed_version)
            expect(page.locator('.wb-result-preview tbody tr')).to_have_count(3)
            page.locator('.wb-monitor-tabs').get_by_role('button', name='执行图', exact=True).click()
            expect(page.locator('.wb-partial')).to_contain_text('部分输出已提交')
            assert sum(o['result'] is not None for o in runs.show(root,value['run_id'])['outputs'])==1
            output=Path(os.environ.get('FORGE_ACCEPTANCE_DIR',str(tmp_path)));output.mkdir(parents=True,exist_ok=True)
            page.screenshot(path=str(output/'05-cancelled-partial-result.png'),full_page=True)
            browser.close()
    finally:
        if runs.show(root,value['run_id'])['status'] in runs.ACTIVE:
            runs.cancel(root,value['run_id']);wait(root,value['run_id'],timeout=25)
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)
