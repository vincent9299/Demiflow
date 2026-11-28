"""Tests for independent Workbench data catalog, dictionary readers, and
engine-decoupled analysis SQL / Case / media queries."""
from __future__ import annotations

import ast
import hashlib
import io
import json
import os
from pathlib import Path
import sqlite3
import sys

import lance
import pyarrow as pa
import pytest

import demiflow
from demiflow.forge.platform import content_digest
from demiflow.forge.schema import ForgeError
from demiflow.workbench import catalog as table_view
from demiflow.workbench import project_operations as project_ops
from demiflow.workbench.notebooks import dictionary
from demiflow.workbench.projects import definitions, registry, workspace as ws
from demiflow.workbench.worker import operation

REPO_ROOT = Path(demiflow.__file__).resolve().parents[1]


@pytest.fixture
def warm_reader():
    from demiflow.workbench.reader import Reader, using

    reader = Reader()
    try:
        with using(reader):
            yield reader
    finally:
        reader.close()


@pytest.fixture
def native_project(tmp_path, monkeypatch, warm_reader):
    monkeypatch.setenv('DEMIFLOW_FORGE_DOMAIN', str(tmp_path / 'runtime'))
    root = tmp_path / 'project'
    root.mkdir()
    (root / 'README.md').write_text('# Native Notebook fixture\n', encoding='utf-8')
    reg_path = tmp_path / 'projects.json'
    key = registry.add(reg_path, root, name='Native Notebook')['workspace_id']
    value = json.loads(reg_path.read_text(encoding='utf-8'))
    value['format'] = registry.FORMAT_V3
    value['projects'][key].pop('allow_runs', None)
    value['projects'][key]['permissions'] = {
        **{k: False for k in registry.PERMISSIONS},
        **{k: False for k in registry.CAPABILITIES},
        'analysis_write': True,
        'analysis_execute': True,
    }
    value['projects'][key]['python'] = sys.executable
    reg_path.write_text(json.dumps(value), encoding='utf-8')

    data_dir = root / 'data'
    data_dir.mkdir()
    lance.write_dataset(
        pa.table({'name': ['alpha', 'beta', 'gamma'], 'score': [1, 2, 3]}),
        data_dir / 'samples.lance',
    )
    (root / 'tables').mkdir()
    ws.add_location(root, 'local', data_dir)
    project_ops.attach_table(
        root,
        'samples',
        relative_uri='samples.lance',
        version=1,
        dataset_id='samples',
        schema_name='fixture',
        schema_version='1',
    )
    return root, reg_path, key


def _png_bytes() -> bytes:
    from PIL import Image

    buf = io.BytesIO()
    Image.new('RGB', (8, 6), color=(20, 120, 220)).save(buf, format='PNG')
    return buf.getvalue()


def test_catalog_analysis_and_reader_have_zero_execution_or_private_cross_package_imports():
    targets = [
        REPO_ROOT / 'demiflow/workbench/catalog.py',
        REPO_ROOT / 'demiflow/workbench/reader.py',
        REPO_ROOT / 'demiflow/workbench/analysis/query.py',
        REPO_ROOT / 'demiflow/workbench/analysis/case_worker.py',
        REPO_ROOT / 'demiflow/workbench/analysis/materialize.py',
        REPO_ROOT / 'demiflow/workbench/analysis/read_worker.py',
        REPO_ROOT / 'demiflow/workbench/analysis/case_query.py',
        REPO_ROOT / 'demiflow/workbench/analysis/media_source_export.py',
    ]
    # A private engine name is allowed only where the engine-owned surface manifest
    # approves this exact consumer (the reader's pidfd stop: _pidfd/_signal_fd, as on main).
    surface = ast.parse((REPO_ROOT / 'demiflow/execution/host/_surface.py').read_text(encoding='utf-8'))
    approved = ast.literal_eval(surface.body[1].value)['independent_imports']
    for path in targets:
        rel = path.relative_to(REPO_ROOT).as_posix()
        tree = ast.parse(path.read_text(encoding='utf-8'), filename=rel)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith('demiflow.execution'), (rel, alias.name)
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ''
                assert not mod.startswith('demiflow.execution'), (rel, mod)
                if mod.startswith('demiflow.') and not mod.startswith(('demiflow.workbench.', 'demiflow.forge.')):
                    for alias in node.names:
                        assert not alias.name.startswith('_') or rel in approved.get(mod, {}).get(alias.name, ()), (
                            rel, mod, alias.name)
            elif isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id == 'preview':
                assert not node.attr.startswith('_'), (rel, f'preview.{node.attr}')

    # Engine surface consumer guard: runs/facts.py consumes resolve_local_artifact
    facts_source = (REPO_ROOT / 'demiflow/workbench/runs/facts.py').read_text(encoding='utf-8')
    assert 'resolve_local_artifact' in facts_source


def test_runs_facts_resolves_relocated_local_artifact_and_preserves_symlink_refusal(tmp_path):
    from demiflow.workbench.runs import facts

    base = tmp_path / 'storage'
    actual = base / 'relocated/r123'
    actual.mkdir(parents=True)
    manifest_dir = base / '_demiflow'
    manifest_dir.mkdir()
    (manifest_dir / 'artifact_locations.json').write_text(
        json.dumps({'version': 1, 'files': {'runs/r123': 'relocated/r123'}}),
        encoding='utf-8',
    )
    assert facts._local_run_directory(base / 'runs/r123') == actual.resolve()

    symlink_target = tmp_path / 'link_run'
    symlink_target.symlink_to(actual, target_is_directory=True)
    assert facts._local_run_directory(symlink_target) == symlink_target
    res = facts.read_sealed_plan(symlink_target, 'act-1')
    assert res['status'] == 'unavailable'
    assert res['reason'] in {'sealed_plan_carrier_unsafe', 'sealed_plan_read_failed'}


def test_discovered_project_and_external_lance_and_notebook_data_helpers(native_project, tmp_path, monkeypatch):
    from demiflow.workbench.notebooks import data as nb_data

    project, _, _ = native_project
    monkeypatch.setenv('DEMIFLOW_NOTEBOOK_ROOT', str(project))
    external = tmp_path / 'shared'
    external.mkdir()
    ws.add_location(project, 'shared', external)
    for base in (project, external):
        lance.write_dataset(pa.table({'name': ['one']}), base / 'batch.lance')
    (project / 'other').symlink_to(external, target_is_directory=True)
    (external / '.private.lance').mkdir()

    chosen = {row['path']: row for row in dictionary.discover(project)['tables']}
    assert set(chosen) == {'batch.lance', 'data/samples.lance', 'shared/batch.lance'}
    for key in ('batch.lance', 'shared/batch.lance'):
        item = chosen[key]
        info = project_ops.project_table(project, item['id'], expected=item['expected'])
        result = project_ops.project_sample(
            project, item['id'], expected=item['expected'],
            version=info['version'], binding=info['binding'], columns=['name'],
        )
        assert result['rows'][0]['name'] == 'one'

    assert nb_data.count('samples') == 3
    meta = nb_data.describe('samples')
    assert meta['version'] == 1 and meta['row_count'] == 3 and set(meta['fields']) == {'name', 'score'}
    df = nb_data.sample('samples', columns=['name'], limit=2)
    assert df['name'].tolist() == ['alpha', 'beta']

    # The read-only data tools panel tells a project tool from a platform tool with the same name.
    package = project / 'data_tools' / 'reviews'
    package.mkdir(parents=True)
    (package / '__init__.py').write_text('__demiflow_data_tools__={"label_picker":"tool"}\n'
                                         'def label_picker():\n    return "third party"\n')
    index = definitions.catalog(project, data_tools=True, include_platform=True)
    items = [item for item in index['definitions'] if item['symbol'] == 'label_picker']
    assert {(i['origin'], i['module']) for i in items} == {
        ('project', 'data_tools.reviews'), ('platform', 'demiflow.data_tools.annotation')}
    assert len({i['id'] for i in items}) == 2
    for item in items:
        detail = definitions.read(project, id=item['id'], data_tools=True, include_platform=True)
        assert detail['module'] == item['module'] and detail['source'].startswith('def label_picker')


def test_generated_readers_use_dictionary_paths_and_upgrade_only_matching_source(native_project, tmp_path, monkeypatch):
    from demiflow.workbench.notebooks.data import sample
    from demiflow.workbench.notebooks.table_code import migrate_readers

    project, _, _ = native_project
    monkeypatch.setenv('DEMIFLOW_NOTEBOOK_ROOT', str(project))
    external = tmp_path / 'shared'
    external.mkdir()
    ws.add_location(project, 'shared', external)
    for directory, value in [(project, 11), (external, 22)]:
        lance.write_dataset(pa.table({'n': [value]}), directory / '每月 样本.lance')
    visible = {row['path']: row for row in dictionary.discover(project)['tables']}
    assert sample('每月 样本.lance', version=1).n.tolist() == [11]
    assert sample('shared/每月 样本.lance', version=1).n.tolist() == [22]
    assert sample('samples', version=1, limit=1).name.tolist() == ['alpha']

    old = visible['每月 样本.lance']
    directory = project / 'notebooks'
    directory.mkdir()
    source = (
        'from demiflow.workbench.notebooks.data import project_sample\n\n'
        f'df = project_sample("{old["id"]}", expected="{old["expected"]}", version=1, '
        f'binding="{"f" * 64}", columns=["n"], limit=20)\ndf'
    )
    output = {'output_type': 'stream', 'name': 'stdout', 'text': ['unchanged\n']}
    cells = [
        {'id': 'first', 'cell_type': 'code', 'source': source.splitlines(True), 'execution_count': 1, 'outputs': [output]},
        {'id': 'note', 'cell_type': 'markdown', 'source': [source]},
    ]
    doc = directory / '分析.ipynb'
    doc.write_text(json.dumps({'cells': cells, 'metadata': {}, 'nbformat': 4, 'nbformat_minor': 5}), encoding='utf-8')
    migrate_readers(project, directory, [doc.name])
    migrated = json.loads(doc.read_bytes())['cells']
    code = ''.join(migrated[0]['source'])
    assert '"每月 样本.lance", version=1' in code and old['id'] not in code and 'binding=' not in code
    exec(code, {'__name__': '__main__'})
    assert migrated[0]['outputs'] == [output] and migrated[0]['execution_count'] == 1 and migrated[1] == cells[1]
    unchanged = doc.stat().st_mtime_ns
    migrate_readers(project, directory, [doc.name])
    assert doc.stat().st_mtime_ns == unchanged


def _native_query_job(tmp_path, monkeypatch):
    """The native query with its fixed job mounts relocated under tmp_path; published results are captured."""
    from demiflow.workbench.analysis import case_index, query

    obj_id = 'o' + 'a' * 32
    mounts = {
        '/sources': tmp_path / 'sources',
        '/scratch/native': tmp_path / 'scratch_native',
        '/scratch/diagnostics': tmp_path / 'scratch_diag',
        '/var/lib/demiflow-analysis/native-slots': tmp_path / 'slots',
    }
    for d in mounts.values():
        d.mkdir(parents=True)

    src_lance = mounts['/sources'] / obj_id / 'data.lance'
    src_lance.parent.mkdir(parents=True)
    lance.write_dataset(
        pa.table({
            'item': ['a', 'b', 'c', 'd'],
            'score': pa.array([10, 25, 5, 30], type=pa.int64()),
        }),
        str(src_lance),
    )

    def fake_job_path(p: str) -> str:
        for prefix in sorted(mounts, key=len, reverse=True):
            if p == prefix or p.startswith(prefix + '/'):
                suffix = p[len(prefix):].lstrip('/')
                return str(mounts[prefix] / suffix) if suffix else str(mounts[prefix])
        return p

    captured = {}

    def fake_send_result(output_dir: Path, *, publish_id: str, description: dict):
        ds = lance.dataset(str(output_dir), version=1)
        captured['publish_id'] = publish_id
        captured['description'] = description
        captured['rows'] = ds.to_table().to_pylist()
        captured['has_index'] = (output_dir / case_index.NAME).is_file()
        return {'published': True}

    monkeypatch.setattr(query, 'job_path', fake_job_path)
    monkeypatch.setattr(query, 'send_result', fake_send_result)
    return query, obj_id, captured


def test_native_sql_query_executes_via_standard_datafusion_and_rejects_mutations(tmp_path, monkeypatch):
    query, obj_id, captured = _native_query_job(tmp_path, monkeypatch)
    res = query.run_query({
        'operation': 'query',
        'sql': 'SELECT item, score FROM orders WHERE score >= 15 ORDER BY score DESC',
        'sources': [{'alias': 'orders', 'object_id': obj_id}],
        'publish_id': 'pub_ok_1',
    })
    assert res == {'published': True}
    assert captured['description']['version'] == 1
    assert captured['description']['rows'] == 2
    assert captured['rows'] == [{'item': 'd', 'score': 30}, {'item': 'b', 'score': 25}]
    assert captured['has_index'] is True

    # DDL / DML must be rejected by read-only SQLOptions
    for bad_sql in ('CREATE TABLE t AS SELECT * FROM orders', 'INSERT INTO orders VALUES (\'x\', 1)'):
        with pytest.raises(ForgeError):
            query.run_query({
                'operation': 'query',
                'sql': bad_sql,
                'sources': [{'alias': 'orders', 'object_id': obj_id}],
                'publish_id': 'pub_bad',
            })


@pytest.mark.parametrize('guard', ['timeout', 'rss', 'scratch', 'cgroup_memory'])
def test_native_sql_child_is_stopped_by_main_query_guards(tmp_path, monkeypatch, guard):
    """Main's sampled query guards, without the engine: the SQL child is stopped and nothing is published."""
    query, obj_id, captured = _native_query_job(tmp_path, monkeypatch)
    options = query.NATIVE_OPTIONS
    if guard == 'timeout':
        monkeypatch.setitem(options, 'timeout_s', 0)
    elif guard == 'rss':
        monkeypatch.setitem(options, 'max_rss_bytes', 1)
    elif guard == 'scratch':
        monkeypatch.setitem(options, 'max_scratch_bytes', 1)  # its request alone exceeds this
    else:
        # Admission sees room; once its slot is recorded, the detected cgroup reaches its limit.
        slot, limit = tmp_path / 'slots' / 'slot-0.json', 64 * 1024**3
        monkeypatch.setattr(query, '_cgroup_memory', lambda levels: [(limit if slot.exists() else 0, limit)])
    with pytest.raises(ForgeError) as caught:
        query.run_query({'operation': 'query', 'sql': 'SELECT item FROM orders',
                         'sources': [{'alias': 'orders', 'object_id': obj_id}], 'publish_id': 'pub_guard'})
    assert caught.value.code == 'resource_limit'
    assert ('timed out' if guard == 'timeout' else f'its {guard} guard') in str(caught.value)
    assert not captured and not any((tmp_path / 'scratch_native').iterdir())


def test_native_sql_child_without_a_receipt_is_a_failed_query(tmp_path, monkeypatch):
    query, obj_id, captured = _native_query_job(tmp_path, monkeypatch)
    monkeypatch.setattr(query, '_CHILD', 'import sys; print("lost"); raise SystemExit(3)')
    with pytest.raises(ForgeError, match=r'ended without a result \(exit 3\): lost') as caught:
        query.run_query({'operation': 'query', 'sql': 'SELECT item FROM orders',
                         'sources': [{'alias': 'orders', 'object_id': obj_id}], 'publish_id': 'pub_lost'})
    assert caught.value.code == 'operation_failed' and not captured


def test_catalog_evidence_case_query_and_media_export_without_engine_coupling(native_project, tmp_path):
    from demiflow.workbench.analysis import case_query, web_sources

    root, _, _ = native_project

    # 1. Case query over Lance dataset with non-finite floats (no preview._* calls)
    vals_path = tmp_path / 'vals.lance'
    lance.write_dataset(pa.table({'v': pa.array([None, 2.5, float('nan'), -1.0], type=pa.float64())}), str(vals_path))
    ds = lance.dataset(str(vals_path), version=1)
    page = case_query.read(
        ds,
        {'rows': 4, 'schema': [{'name': 'v', 'type': 'float64', 'nullable': True}]},
        {'kind': 'cases', 'columns': ['v'], 'sort': [{'field': 'v', 'direction': 'desc'}]},
    )
    assert page['rows'][0]['v'] == 2.5
    assert page['rows'][1]['v'] == -1.0
    assert page['rows'][2]['v'] is None or page['rows'][2]['v'] == {'type': 'float', 'value': 'nan'}

    # 2. Catalog evidence and media export through workspace worker
    raw_png = _png_bytes()
    png_sha = hashlib.sha256(raw_png).hexdigest()
    (root / 'data/pic.png').write_bytes(raw_png)

    ev_dir = tmp_path / 'evidence'
    ev_dir.mkdir()
    ledger = ev_dir / 'calls.sqlite'
    with sqlite3.connect(ledger) as db:
        db.execute('CREATE TABLE calls(request_key TEXT PRIMARY KEY, request_json TEXT, response_json TEXT, error_json TEXT)')
        db.execute(
            'INSERT INTO calls VALUES(?,?,NULL,NULL)',
            ('req-1', json.dumps({'headers': {'Authorization': 'secret-token'}, 'answer': 'clean'})),
        )
    ws.add_location(root, 'evidence', ev_dir)

    ref_row = {'journal_path': str(ledger), 'request_id': 'req-1', 'kind': 'request'}
    rich_path = root / 'data/rich.lance'
    lance.write_dataset(
        pa.Table.from_pylist(
            [{'img': 'pic.png', 'img_sha': png_sha, 'call': ref_row}],
            schema=pa.schema([
                ('img', pa.string()),
                ('img_sha', pa.string()),
                ('call', pa.struct([('journal_path', pa.string()), ('request_id', pa.string()), ('kind', pa.string())])),
            ]),
        ),
        str(rich_path),
    )
    attached = project_ops.attach_table(
        root, 'rich', relative_uri='rich.lance', version=1,
        dataset_id='rich', schema_name='rich', schema_version='1',
    )
    display = {
        'fields': [
            {'path': ['img'], 'sha256_path': ['img_sha'], 'kind': 'image', 'location_id': 'local', 'max_bytes': 1024 * 1024, 'mime': 'image/png'},
            {'path': ['call'], 'kind': 'evidence', 'location_id': 'evidence', 'max_bytes': 1024 * 1024},
        ],
    }
    project_ops.set_table_view(root, 'rich', expected=attached['digest'], display=display, provenance={})

    ev_res = project_ops.table_evidence(root, 'rich', row_id=0, field_path=['call'])
    assert ev_res['document']['answer'] == 'clean'
    assert ev_res['document']['headers']['Authorization'] == '[redacted]'

    img_res = project_ops.table_media(root, 'rich', row_id=0, field_path=['img'])
    assert img_res['media_identity'] == 'sha256:' + png_sha

    info = project_ops.describe_table(root, 'rich')
    locator = {'kind': 'workspace_table', 'alias': 'rich', 'binding': info['binding']['digest'], 'columns': ['img']}
    source = web_sources.resolve(root, locator)['source']
    out_bin = tmp_path / 'exported.png'
    fd = os.open(out_bin, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        exported = operation(
            'analysis_media_export', root,
            source_locator=locator, source_snapshot=source['digest'],
            case_key='0', field='img', output_fd=fd, _pass_fds=(fd,),
        )
    finally:
        os.close(fd)
    assert out_bin.read_bytes() == raw_png
    assert exported['sha256'] == png_sha and exported['mime'] == 'image/png'


def test_retired_routes_and_interfaces_cleaned_up(native_project):
    assert not hasattr(definitions, 'write_data_tool')
    assert callable(project_ops.audit_check) and callable(project_ops.begin_change_scope)
    assert not (REPO_ROOT / 'demiflow/workbench/notebooks/cell_commands.py').exists()
    assert (REPO_ROOT / 'demiflow/workbench/notebooks/card_store.py').is_file()  # native per-cell save service
    assert (REPO_ROOT / 'demiflow/workbench/web/data-tools.js').is_file()

    from demiflow.workbench.runs import http as run_http
    http_src = Path(run_http.__file__).read_text(encoding='utf-8')
    assert 'demiflow.forge.runs.tools' in http_src
    assert 'demiflow.forge.bridge' not in http_src

    api_src = (REPO_ROOT / 'demiflow/workbench/api.py').read_text(encoding='utf-8')
    assert 'from demiflow.forge.runs.tools import describe' in api_src
    assert 'demiflow.forge.bridge' not in api_src
    for dead in ('data-tool-write',):
        assert dead not in api_src, dead
    # Workspace audit (change scope / audit-check) is a live Workbench feature, not a retired route.
    for alive in ('/data-tools.js', 'project-data-tools', 'data-tool-definition', "'audit':", "'audit-check':",
                  'notebook-open', 'dictionary-sources', 'project-operators', 'workflows', 'run-snapshot', 'project-create'):
        assert alive in api_src, alive

    # Read-only built-in notebooks.data & compatible data_tools definitions remain browsable
    root, _, _ = native_project
    tool_index = definitions.catalog(root, data_tools=True, include_platform=True)
    builtin_data = [
        item for item in tool_index['definitions']
        if item.get('origin') == 'platform' and item.get('module') == 'demiflow.workbench.notebooks.data'
    ]
    assert {'describe', 'count', 'sample', 'project_sample'} <= {item['symbol'] for item in builtin_data}
    sample_item = next(item for item in builtin_data if item['symbol'] == 'sample')
    detail = definitions.read(root, id=sample_item['id'], data_tools=True, include_platform=True)
    assert detail['module'] == 'demiflow.workbench.notebooks.data'
    assert detail['origin'] == 'platform'
    assert 'def sample(' in detail['source']
