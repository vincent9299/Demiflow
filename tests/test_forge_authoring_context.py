"""Authoring evidence has a single, product-independent source."""
from hashlib import sha256
from importlib.resources import files
import json

import pytest

from demiflow.forge.runtime.context.sdk import build_reference
from demiflow.forge.runtime.context import assemble, build_context, render_context
from demiflow.forge.runtime.context import (
    Limits,
    ROLE_DIRS,
    api_markdown,
    assemble_context,
    collect_project_facts,
    select_apis,
)
from demiflow.forge.schema import ForgeError


@pytest.fixture(scope='module')
def reference():
    return build_reference()


def test_selected_topic_and_real_sdk_without_project(tmp_path, reference):
    (tmp_path / 'PIPELINE_SPEC.md').write_text('retired parent marker')
    target = tmp_path / 'new'
    overview = build_context(target, reference=reference)
    assert overview['status'] == 'ready' and not target.exists()
    assert overview['project']['state'] == 'uninitialized'
    assert overview['registered_flows']['total'] == 0
    assert all(item['topic'] == 'core' for item in overview['guidance'])
    result = build_context(target, paths=['prompts/score.yaml'], api='demiflow.data:Dataset.filter',
                           reference=reference)
    assert result['status'] == 'ready'
    assert [i['topic'] for i in result['guidance']] == ['core', 'prompt']
    assert any(r['id'] == 'DF-05' for r in result['rules'])
    assert result['rules_id'] == overview['rules_id']
    info, = result['sdk']['apis']
    native = next(i for i in reference['catalog']['objects'] if i['id'] == info['id'])
    assert info['signature'] == native['signature']['text']
    assert info['native_semantics'] == native['native_semantics']
    text = render_context(result)
    assert result['sdk']['sdk_revision'] in text and result['rules_id'] in text
    assert info['signature'] in text and '正反例' in text and 'retired parent marker' not in text
    with pytest.raises(ForgeError, match='Unknown SDK symbol'):
        build_context(target, api='demiflow.data:absent', reference=reference)
    partial = build_context(target, api=['demiflow.data:Dataset.filter', 'Dataset.filtr'], reference=reference)
    assert [item['id'] for item in partial['sdk']['apis']] == ['demiflow.data:Dataset.filter']
    assert partial['sdk']['unresolved'] == ['Dataset.filtr']
    assert any('Unknown SDK symbol: Dataset.filtr; similar:' in d['detail'] and 'Dataset.filter' in d['detail']
               for d in partial['diagnostics'])
    assert 'Dataset.filtr' in render_context(partial)
    with pytest.raises(ForgeError, match='similar: .*Dataset.filter'):
        build_context(target, api='Dataset.filtr', reference=reference)


def test_context_and_workbench_read_same_project_and_protect_paths(tmp_path, reference):
    (tmp_path/'operators').mkdir()
    (tmp_path/'operators/secret.py').write_text('hidden marker')
    (tmp_path/'operators/public.py').write_text('def even(row): return row["id"] % 2 == 0\n')
    (tmp_path/'flows').mkdir()
    (tmp_path/'flows/test.py').write_text('from operators.public import even\n'
                                         'def run(rows): return rows.filter(even).count()\n')
    (tmp_path/'workspace.json').write_text(json.dumps(dict(
        format='demiflow_forge_workspace_v3', name='project', id='w'+'a'*32,
        entries={'flows/test.py:run':['params.json']}, platform={'path':'.forge/platform/'+ 'b'*64 + '.json', 'digest':'b'*64},
        locations={}, audit={'reports':[], 'change_scope':None})))
    (tmp_path/'README.md').write_text('HIDDEN README')
    (tmp_path/'PIPELINE_SPEC.md').write_text('retired rules')
    protected = ['operators/secret.py', 'README.md']
    result = build_context(tmp_path, reference=reference, exclude=protected)
    assert result['registered_flows']['total'] == 1
    assert result['role_files']['operators'] == {'total':1, 'items':['operators/public.py']}
    scoped = build_context(tmp_path, paths=['operators/public.py'], reference=reference, exclude=protected)
    assert scoped['targets']['known_consumers'] == [
        {'path':'operators/public.py','entry':'flows/test.py:run','evidence':'direct_source_reference',
         'source_sha256':sha256((tmp_path/'flows/test.py').read_bytes()).hexdigest()}]
    assert scoped['targets']['parameter_paths'] == ['params.json']
    source = next(i for i in scoped['sources'] if i['path']=='operators/public.py')
    assert source['sha256'] == sha256((tmp_path/'operators/public.py').read_bytes()).hexdigest()
    grant = dict(root=str(tmp_path), kind='pipeline', phase='implementation', writes=[], watch=[], sources=[],
                 non_goals=[], authorization='test', protected=protected)
    evidence, prompt = assemble(grant, 'read', Limits(), coding=reference)
    skill = files('demiflow.forge').joinpath('skills', 'demiforge', 'SKILL.md').read_text()
    assert skill in prompt and 'retired rules' not in prompt
    assert 'secret.py' not in prompt and 'HIDDEN README' not in prompt
    assert evidence['coding_guidance']['rules_id'] == result['rules_id']
    with pytest.raises(ForgeError, match='protected'):
        build_context(tmp_path, sources=['operators/secret.py'], reference=reference, exclude=protected)


def test_restricted_context_uses_only_the_turns_dependency_read_scope(tmp_path, reference, monkeypatch):
    from click.testing import CliRunner
    from demiflow.cli import main
    from demiflow.forge.runtime.sandbox import read_runtime_config
    from demiflow.forge.wire import digest

    root = tmp_path / 'project'
    root.mkdir()
    dependencies = tmp_path / 'references'
    allowed, private = dependencies / 'approved_lib', dependencies / 'private_lib'
    for package in (allowed, private):
        package.mkdir(parents=True)
        (package / '__init__.py').write_text('VALUE = 1\n')
    (root / 'pyproject.toml').write_text('[tool.demiflow.packages]\n' + ''.join(
        f'{pkg.name} = {{source = "local_ref", path = {json.dumps(str(pkg))}}}\n' for pkg in (allowed, private)))
    grant = dict(root=str(root), kind='pipeline', phase='implementation', writes=[], watch=[], sources=[],
                 non_goals=[], authorization='fixture')

    def assembled_version(**scope):
        manifest, _ = assemble(grant, 'inspect', Limits(), coding=reference, execution_mode='restricted', **scope)
        skill = next(row for row in manifest['sources'] if row['source_id'] == 'forge-skill')
        return skill['version']

    no_grants = build_context(root, reference=reference, allowed_roots=())
    assert no_grants['project_dependencies']['packages'] == {}
    assert assembled_version(allowed_roots=()) == digest(no_grants)
    inherited = build_context(root, reference=reference)
    assert set(inherited['project_dependencies']['packages']) == {allowed.name, private.name}
    assert assembled_version() == digest(inherited)
    scope = dict(allowed_roots=(dependencies,), denied_paths=(private,))
    scoped = build_context(root, reference=reference, **scope)
    assert set(scoped['project_dependencies']['packages']) == {'approved_lib'}
    assert assembled_version(**scope) == digest(scoped)

    config = tmp_path / 'runtime.json'
    config.write_text(json.dumps(dict(root=str(root), execution_mode='restricted',
                                      allowed_read_roots=[str(dependencies)], denied_paths=[str(private)])))
    monkeypatch.setenv('DEMIFLOW_FORGE_RUNTIME_CONFIG', str(config))
    result = CliRunner().invoke(main, ['forge', 'context', '--root', str(root), '--json'])
    assert result.exit_code == 0, result.output
    facts = json.loads(result.output)
    assert set(facts['project_dependencies']['packages']) == {'approved_lib'}
    assert 'denied_paths' not in facts['environment']
    assert 'allowed_read_roots' not in facts['environment']
    # The in-sandbox caller passes its sandbox binding; runtime.context reads no ambient binding itself.
    assert set(build_context(root, reference=reference)['project_dependencies']['packages']) == {allowed.name, private.name}
    config.write_text(json.dumps(dict(root=str(root), execution_mode='restricted')))
    bound = build_context(root, reference=reference, runtime_config=read_runtime_config(root))
    assert bound['project_dependencies']['packages'] == {}
    assert bound['environment']['execution_mode'] == 'restricted'
    config.write_text(json.dumps(dict(root=str(tmp_path / 'another-project'), execution_mode='restricted')))
    with pytest.raises(ForgeError, match='another project.*demiflow forge projects'):
        read_runtime_config(root)


def test_skill_and_guide_are_distinct_installable_resources():
    forge = files('demiflow.forge')
    skill = forge.joinpath('skills', 'demiforge', 'SKILL.md').read_text()
    guide = forge.joinpath('standards', 'pipeline-authoring.md').read_text()
    review = forge.joinpath('standards', 'pipeline-review.md').read_text()
    for command in ('context', 'init', 'add', 'check'):
        assert 'demiflow forge ' + command in skill
    for symbol in ('Dataset.fit', 'TrainingRecipe', 'ResponderSpec', 'Dataset.map_prompt'):
        assert f'--api demiflow.data:{symbol}' in skill
    for doc in (skill, guide):
        assert 'demiflow forge context --root . --api SYM1 --api SYM2' in doc
        assert 'demiflow forge input --table' in doc
        assert '盲搜平台源码' in doc
    assert 'DF-05' in guide and 'DF-05' not in skill
    assert '正反例' in guide
    for doc in (skill, guide, review):
        assert '受管模型' in doc and '已提交' in doc and 'workflows/*.json' in doc


def test_optional_and_required_source_failures_are_distinct(tmp_path, reference):
    result = build_context(tmp_path, sources=['missing.md'], reference=reference)
    assert result['status'] == 'incomplete' and result['diagnostics'][0]['path'] == 'missing.md'
    (tmp_path/'workspace.json').write_text('broken')
    with pytest.raises(ForgeError):
        build_context(tmp_path, reference=reference)


def test_context_mismatched_sdk_cache_fails_closed(tmp_path, reference):
    result = build_context(tmp_path, reference={**reference, 'catalog_id':'stale'})
    assert result['status']=='incomplete' and not result['sdk']['apis']
    assert result['diagnostics'][0]['code'] == 'conflict'


def test_progressive_disclosure_topics_and_flow_titles(tmp_path, reference):
    (tmp_path / 'flows').mkdir()
    (tmp_path / 'flows/delivery.py').write_text(
        '"""评测题与参考图联合交付：出题、复用、定稿。"""\n'
        'from demiflow.data import from_items\n'
        'def run():\n'
        '    """评测题与参考图联合交付。"""\n'
        '    return from_items([{"id": 1}]).count()\n',
        encoding='utf-8',
    )
    (tmp_path / 'parameters').mkdir()
    (tmp_path / 'parameters/delivery.json').write_text(json.dumps({
        'format': 'demiflow_forge_flow_parameters_v2', 'arguments': {},
    }))
    (tmp_path / 'workspace.json').write_text(json.dumps(dict(
        format='demiflow_forge_workspace_v3', name='demo', id='w' + 'c' * 32,
        entries={'flows/delivery.py:run': ['parameters/delivery.json']},
        platform={'path': '.forge/platform/' + 'd' * 64 + '.json', 'digest': 'd' * 64},
        locations={}, audit={'reports': [], 'change_scope': None},
    )))
    overview = build_context(tmp_path, reference=reference)
    flow_item, = overview['registered_flows']['items']
    assert flow_item['title'] == '评测题与参考图联合交付'
    assert '出题、复用、定稿' in flow_item['summary']
    overview_text = render_context(overview)
    assert '评测题与参考图联合交付 | flows/delivery.py:run' in overview_text
    assert '## 当前版本 DemiFlow 原生 API' not in overview_text
    assert '--topic <sdk|rules|files|changes|skill|flow|operator|prompt|workflow>' in overview_text

    sdk_ctx = build_context(tmp_path, topic='sdk', reference=reference)
    sdk_text = render_context(sdk_ctx)
    assert '## 当前版本 DemiFlow 原生 API' in sdk_text
    assert 'demiflow.execution' in sdk_ctx['sdk']['symbol_index']
    assert 'ExecutionConfig' in sdk_ctx['sdk']['symbol_index']['demiflow.execution']
    assert 'RunContext' not in sdk_ctx['sdk']['symbol_index']['demiflow.execution']
    assert 'local_execution' not in sdk_ctx['sdk']['symbol_index']['demiflow.data']
    assert 'demiflow.data:Dataset.run' in {row['id'] for row in sdk_ctx['sdk']['apis']}
    assert 'Dataset.fit' in sdk_ctx['sdk']['symbol_index']['demiflow.data']
    assert 'LocalObjectStore' in sdk_ctx['sdk']['symbol_index']['demiflow.objects']
    assert 'demiflow.execution' in sdk_text and 'ExecutionConfig' in sdk_text

    exec_ctx = build_context(tmp_path, api='demiflow.execution:ExecutionConfig', reference=reference)
    assert exec_ctx['sdk']['apis'][0]['id'] == 'demiflow.execution:ExecutionConfig'
    run_ctx = build_context(tmp_path, api='demiflow.data:Dataset.run', reference=reference)
    assert run_ctx['sdk']['apis'][0]['id'] == 'demiflow.data:Dataset.run'

    rules_text = render_context(build_context(tmp_path, topic='rules', reference=reference))
    assert '## Forge 开发规范' in rules_text and 'DF-05' in rules_text

    files_text = render_context(build_context(tmp_path, topic='files', reference=reference))
    assert 'flows/delivery.py' in files_text and '## 项目角色文件' in files_text

    with pytest.raises(ForgeError, match='Unknown context topic'):
        build_context(tmp_path, topic='unknown_topic', reference=reference)


def test_sdk_topic_dynamically_discovers_flow_apis_and_expands_project_used_symbols(tmp_path, reference):
    # 1. Even in an empty project, --topic sdk surfaces live-discovered @flow_api summaries
    #    and own methods of every @flow_api class (without inherited MaterializedDataset duplicates).
    empty_proj = tmp_path / 'empty_proj'
    empty_proj.mkdir()
    empty_ctx = build_context(empty_proj, topic='sdk', reference=reference)
    data_syms = empty_ctx['sdk']['symbol_index']['demiflow.data']
    assert 'demiflow.data:Dataset.map_batches' in {row['id'] for row in empty_ctx['sdk']['apis']}
    assert 'FitRef.select' in data_syms
    assert 'read_queue' not in data_syms and 'ModelSelection.predict' not in data_syms
    assert not any(s.startswith('MaterializedDataset.') for s in data_syms)

    summaries = {row['id']: row for row in empty_ctx['sdk'].get('flow_api_summaries', ())}
    full_docs = {row['id']: row for row in empty_ctx['sdk']['apis']}
    for expected in (
        'demiflow.data:Dataset.fit',
        'demiflow.data:TrainingRecipe',
        'demiflow.data:Dataset.map_batches',
        'demiflow.data:Dataset.map_embeddings',
    ):
        assert expected in summaries or expected in full_docs
        assert (summaries[expected]['summary'] if expected in summaries else full_docs[expected]['documentation'])
    assert not any('MaterializedDataset.' in sid for sid in summaries)
    empty_text = render_context(empty_ctx)
    assert '其余实时发现的原生流程 API 速览' in empty_text
    assert 'demiflow.data:Dataset.map_batches' in empty_text
    # Table-of-contents summary must precede long full API bodies so head-N reads see all native flow APIs.
    assert empty_text.index('其余实时发现的原生流程 API 速览') < empty_text.index('## 当前版本 DemiFlow 原生 API')

    # 2. In a project referencing non-essential public APIs across domains, --topic sdk
    #    dynamically expands their live docs (while respecting exclude boundaries).
    proj = tmp_path / 'used_proj'
    (proj / 'flows').mkdir(parents=True)
    (proj / 'flows/train.py').write_text(
        'from demiflow import data\n'
        'def run(ds):\n'
        '    recipe = data.TrainingRecipe\n'
        '    responder = data.ResponderSpec\n'
        '    return ds.map_prompt("answer", config="prompts.yaml", inputs={"x": "x"}, output="y",\n'
        '                         model=ds.fit(recipe=recipe).select(steps=(1,)))\n',
        encoding='utf-8',
    )
    (proj / 'flows/embed.py').write_text(
        'from demiflow.data import read_lance\n'
        'def run():\n'
        '    return read_lance().map_embeddings()\n',
        encoding='utf-8',
    )
    (proj / 'flows/secret.py').write_text(
        'from demiflow.objects import LocalObjectStore\n',
        encoding='utf-8',
    )
    sdk_ctx = build_context(proj, topic='sdk', reference=reference, exclude=('flows/secret.py',))
    expanded = {row['id']: row for row in sdk_ctx['sdk']['apis']}
    for expected in (
        'demiflow.data:TrainingRecipe',
        'demiflow.data:ResponderSpec',
        'demiflow.data:Dataset.fit',
        'demiflow.data:FitRef.select',
        'demiflow.data:Dataset.map_prompt',
        'demiflow.data:read_lance',
        'demiflow.data:Dataset.map_embeddings',
    ):
        assert expected in expanded
        assert len(expanded[expected]['documentation']) >= 40
        assert 'source_excerpt' not in expanded[expected]
    # Excluded file must not leak its referenced symbols into expanded APIs.
    assert 'demiflow.objects:LocalObjectStore' not in expanded
    # Expanded symbols are omitted from flow_api_summaries to avoid duplicate bloat.
    summary_ids = {row['id'] for row in sdk_ctx['sdk'].get('flow_api_summaries', ())}
    assert not (summary_ids & set(expanded))
    rendered = render_context(sdk_ctx)
    assert 'context.model_dir' in rendered  # Live updated TrainingRecipe docstring surfaces automatically
    assert 'demiflow.data:Dataset.map_embeddings' in rendered


def test_project_and_rules_meta_decoupled_without_upward_imports():
    from pathlib import Path
    import subprocess
    import sys

    repo = Path(__file__).resolve().parents[1]
    script = (
        'import sys\n'
        'sys.path.insert(0, sys.argv[1])\n'
        'import demiflow.forge.runtime.context.rules_meta as rm\n'
        'import demiflow.forge.project as proj\n'
        'import demiflow.forge.runtime.context as rc\n'
        'bad = [m for m in sys.modules if any(k in m for k in ('
        '"pipeline_check", "development", "project_rules", "review", "workbench", "demiflow.execution"))]\n'
        'assert not bad, bad\n'
        'assert "data_tools" not in rm.ROLE_DIRS and "data_tools" not in proj.ROLE_DIRS\n'
        'assert rc.ROLE_DIRS == ("flows", "operators", "prompts", "configs", "workflows")\n'
    )
    proc = subprocess.run([sys.executable, '-I', '-B', '-c', script, str(repo)], capture_output=True, text=True, timeout=20)
    assert proc.returncode == 0, proc.stderr
    assert 'data_tools' not in ROLE_DIRS

    # Stage-2 zero-hit guard on runtime.context for retired literals (its old facades are deleted).
    checked_files = list((repo / 'demiflow' / 'forge' / 'runtime' / 'context').glob('*.py'))
    assert checked_files and not (repo / 'demiflow' / 'forge' / 'context.py').exists()
    for path in checked_files:
        content = path.read_text(encoding='utf-8')
        for retired in ('data_tools', 'dataskill', 'notebook_guidance'):
            assert retired not in content, f'{retired} found in {path}'


def test_multi_symbol_and_related_callback_contracts_reflection(tmp_path, reference, monkeypatch):
    from dataclasses import dataclass
    import sys
    import types
    from typing import Protocol

    # 1. Multi-symbol select_apis and build_context (comma-separated, list, unqualified names).
    rows_csv = select_apis(reference, api='Dataset.fit, Dataset.map_batches')
    assert [r['id'] for r in rows_csv] == ['demiflow.data:Dataset.fit', 'demiflow.data:Dataset.map_batches']

    rows_list = select_apis(
        reference,
        apis=['Dataset.reduce_by_key', 'Dataset.map_prompt'],
        maximum=28 * 1024,
    )
    assert [r['id'] for r in rows_list] == ['demiflow.data:Dataset.reduce_by_key', 'demiflow.data:Dataset.map_prompt']

    ctx_multi = build_context(
        tmp_path,
        apis=['Dataset.fit', 'Dataset.map_batches'],
        reference=reference,
    )
    assert [r['id'] for r in ctx_multi['sdk']['apis']] == [
        'demiflow.data:Dataset.fit',
        'demiflow.data:Dataset.map_batches',
    ]
    multi_md = render_context(ctx_multi)
    assert '关联公开契约：' in multi_md

    # Base Dataset.fit Markdown includes untruncated trainer callback documentation on TrainingRecipe.
    base_fit = select_apis(reference, ['Dataset.fit'])
    base_fit_md = api_markdown(base_fit)
    assert 'report_snapshot' in base_fit_md and 'reconcile' in base_fit_md and 'model_dir' in base_fit_md

    # 2. P1-2: Each of the 4 callback-bearing APIs attaches public callback contracts automatically
    #    whether queried with or without module prefix.
    for query, expected_contract in (
        ('Dataset.fit', 'demiflow.data:TrainingRecipe'),
        ('demiflow.data:Dataset.fit', 'demiflow.data:ResponderSpec'),
        ('demiflow.data:Dataset.map_prompt', 'demiflow.data:ResponderSpec'),
        ('Dataset.reduce_by_key', 'callable_port:reducer'),
        ('Dataset.map_prompt', 'demiflow.operator_llm:PromptPack'),
    ):
        single = select_apis(reference, api=query)
        assert len(single) == 1
        rel_ids = {c['id'] for c in single[0].get('related_contracts', ())}
        assert expected_contract in rel_ids, (query, rel_ids)
        md = api_markdown(single)
        assert expected_contract in md

    # 3. Two-hop reflective extraction across a lazy `demiflow.training` public facade and `TrainingRecipe`
    #    type annotations (Dataset.fit -> TrainingRecipe -> TrainerProtocol -> FitRequest / ManagedFitContext /
    #    FitResult / unseeded CheckpointArtifact), with zero hardcoded internal private paths.
    import demiflow.data as data_mod

    @dataclass(frozen=True)
    class CheckpointArtifact:
        """Unseeded 3rd-hop artifact contract referenced by FitResult."""
        step: int
        model_format: str
        files: dict

    @dataclass(frozen=True)
    class FitRequest:
        """Public training request passed to trainer(request, context)."""
        project_id: str
        inputs: dict
        semantics: dict

    @dataclass(frozen=True)
    class FitResult:
        """Public training result summarizing delivered checkpoints."""
        instance_id: str
        fit_key: str
        snapshots: tuple[CheckpointArtifact, ...]
        final_step: int

    class ManagedFitContext:
        """Managed training worker context exposing model_dir and snapshot reporting."""
        work_dir: str
        model_dir: str

        def report_snapshot(self, snapshot=None, *, step=None, files=None, resume_files=None):
            """Report a saved optimizer step checkpoint inside model_dir."""

        def report_progress(self, metrics):
            """Publish bounded training metrics."""

        def check_cancelled(self):
            """Raise if the managed training job was cancelled or timed out."""

    class TrainerProtocol(Protocol):
        """Two-hop callback protocol referenced on TrainingRecipe.trainer."""
        def __call__(self, request: FitRequest, context: ManagedFitContext) -> FitResult: ...

    lazy_exports = {
        'FitRequest': FitRequest,
        'FitResult': FitResult,
        'ManagedFitContext': ManagedFitContext,
        'TrainerProtocol': TrainerProtocol,
        'CheckpointArtifact': CheckpointArtifact,
    }
    for cls in lazy_exports.values():
        cls.__module__ = 'demiflow.training'

    def _lazy_getattr(name):
        if name not in lazy_exports:
            raise AttributeError(name)
        return lazy_exports[name]

    training_mod = types.ModuleType('demiflow.training')
    training_mod.__all__ = list(lazy_exports)
    training_mod.__getattr__ = _lazy_getattr  # Simulates lazy _EXPORTS facade
    monkeypatch.setitem(sys.modules, 'demiflow.training', training_mod)
    monkeypatch.setitem(data_mod.TrainingRecipe.__annotations__, 'trainer', 'TrainerProtocol')

    fit_rows = select_apis(reference, ['Dataset.fit'])
    assert len(fit_rows) == 1
    fit_related = {c['id']: c for c in fit_rows[0]['related_contracts']}
    for pub_id in (
        'demiflow.training:ManagedFitContext',
        'demiflow.training:FitRequest',
        'demiflow.training:FitResult',
        'demiflow.training:TrainerProtocol',
        'demiflow.training:CheckpointArtifact',
        'demiflow.data:TrainingRecipe',
        'demiflow.data:ResponderSpec',
    ):
        assert pub_id in fit_related, fit_related.keys()
    assert any(m.startswith('report_snapshot(') for m in fit_related['demiflow.training:ManagedFitContext'].get('members', ()))
    req_fields = {f['name'] for f in fit_related['demiflow.training:FitRequest'].get('fields', ())}
    assert {'project_id', 'inputs', 'semantics'} <= req_fields
    fit_md = api_markdown(fit_rows)
    for expected_token in ('ManagedFitContext', 'report_snapshot(', 'FitRequest', 'FitResult', 'CheckpointArtifact'):
        assert expected_token in fit_md


def test_collect_project_facts_and_role_based_assemble_context(tmp_path, reference):
    import lance
    import pyarrow as pa
    from demiflow.forge.project import initialize_project
    from demiflow.forge.development.check import register_flow

    proj = tmp_path / 'ctx-proj'
    initialize_project(proj, name='Context Project')
    (proj / 'flows').mkdir()
    (proj / 'configs').mkdir()
    (proj / 'data').mkdir()

    lance.write_dataset(pa.Table.from_pylist([{'id': 1, 'label': 'ok'}, {'id': 2, 'label': 'bad'}]),
        str(proj / 'data' / 'items.lance'), mode='create')
    ext_secret = tmp_path / 'ungranted_ext' / 'secret.lance'
    ext_secret.parent.mkdir(parents=True)
    lance.write_dataset(pa.Table.from_pylist([{'k': 9}]), str(ext_secret), mode='create')

    (proj / 'flows' / 'main.py').write_text(
        '"""样本清洗主流程。"""\n'
        'from demiflow import data\n'
        'def run(*, source, external):\n'
        '    """清洗并统计有效样本。"""\n'
        '    return data.read_lance(source["uri"], version=source["version"]).count().take_all(max_rows=1, max_bytes=65536)\n',
        encoding='utf-8',
    )
    (proj / 'configs' / 'main.json').write_text(
        json.dumps({
            'source': {'uri': 'data/items.lance', 'version': 1},
            'external': {'uri': str(ext_secret), 'version': 1},
        }),
        encoding='utf-8',
    )
    register_flow(proj, 'flows/main.py:run', params='configs/main.json')

    facts = collect_project_facts(proj, reference=reference, allowed_roots=())
    assert facts['rules_id']
    tables = {t['uri']: t for t in facts['input_tables']['items']}
    assert 'data/items.lance' in tables
    assert tables['data/items.lance']['row_count'] == 2
    assert [c['name'] for c in tables['data/items.lance']['columns']] == ['id', 'label']
    assert '<external>/secret.lance' in tables
    assert tables['<external>/secret.lance']['status'] == 'outside_read_scope'
    assert str(ext_secret.parent) not in json.dumps(facts)

    # Developer role: Turn-1 inline overview (P1-1), PATH python/pytest + forge CLI, SKILL.md + authoring guide.
    dev_ctx = assemble_context(proj, role='developer', goal='新增过滤步骤', reference=reference, allowed_roots=())
    assert set(dev_ctx) >= {'text', 'facts', 'rules_id', 'guide_digest', 'sdk'}
    assert '清洗并统计有效样本 | flows/main.py:run' in dev_ctx['text']
    assert 'data/items.lance' in dev_ctx['text']
    assert 'python` / `pytest' in dev_ctx['text']
    assert 'demiflow forge context --root . --api SYM1 --api SYM2' in dev_ctx['text']
    assert 'pipeline-authoring.md' in dev_ctx['text']
    for retired in ('notebook_guidance', 'dataskill', '__demiflow_data_tools__'):
        assert retired not in dev_ctx['text']
    # Owner decision (2026-11-29): the guidance names data_tools/ only beside notebooks/ (the exempt Workbench
    # data-page directories, the root allowlist and the import prohibition); no data-tool authoring returns.
    asset_lines = [line for line in dev_ctx['text'].splitlines() if 'data_tools' in line]
    assert asset_lines and all('notebooks/' in line for line in asset_lines)
    assert any('不得' in line or '严禁' in line for line in asset_lines)

    dev_no_overview = assemble_context(proj, role='developer', include_overview=False, reference=reference, allowed_roots=())
    assert '### 已登记管道' not in dev_no_overview['text']

    # Readonly role: shared project facts + rules + pipeline-review.md for forge.review.
    ro_ctx = assemble_context(proj, role='readonly', goal='独立评审过滤步骤', reference=reference, allowed_roots=())
    assert '# Forge Pipeline 评审指南' in ro_ctx['text']
    assert '清洗并统计有效样本 | flows/main.py:run' in ro_ctx['text']
    assert ro_ctx['guide_digest'] == ro_ctx['review_guide_digest']
    assert ro_ctx['guide_digest'] != dev_ctx['guide_digest']

    # Legacy assemble(..., include_overview=True) inlines Turn-1 overview while keeping skill version bound to facts.
    grant = dict(
        root=str(proj), kind='pipeline', phase='implementation',
        writes=[], watch=[], sources=[], non_goals=[], authorization='test',
    )
    manifest_inlined, prompt_inlined = assemble(grant, 'task', Limits(), coding=reference, include_overview=True, allowed_roots=())
    assert '清洗并统计有效样本 | flows/main.py:run' in prompt_inlined
    assert any(s['source_id'] == 'forge-project-overview' for s in manifest_inlined['sources'])
    manifest_plain, prompt_plain = assemble(grant, 'task', Limits(), coding=reference, include_overview=False, allowed_roots=())
    assert not any(s['source_id'] == 'forge-project-overview' for s in manifest_plain['sources'])
    assert '清洗并统计有效样本 | flows/main.py:run' not in prompt_plain
