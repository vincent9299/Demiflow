"""Static DF-08 findings: code written against a parameter file's text instead of the bound arguments."""
import json
import textwrap

import pytest
from click.testing import CliRunner

from demiflow.cli import main as cli_main
from demiflow.forge.binding_lint import DATA_PATH, PARAMETER_FILE, URI_PREFIX, check_binding_usage
from demiflow.forge.development.check import register_flow
from demiflow.forge.project import initialize_project

SOURCES = {
    'flows/prefix.py': '''
        from demiflow import data
        def run(*, output_table, source):
            data.require(output_table["uri"].startswith("data/"), "must be under data/")
            if not str(source.get("uri")).startswith(("./data/", "data")): raise ValueError("x")
            if not output_uri.startswith('data/'): pass
    ''',
    'flows/clean.py': '''
        """Mentions configs/generate.json in documentation only."""
        def run(*, name, output_table):
            if name.startswith('data_'): pass
            if output_table["uri"].endswith('.lance'): pass
            raise ValueError('configs/generate.json lacks models')
    ''',
    'flows/reads.py': '''
        import json, os
        from pathlib import Path
        ROOT = Path(__file__).resolve().parents[1]
        A = json.loads(Path('configs/generate.json').read_text())
        B = json.loads((ROOT / 'configs' / 'generate.json').read_text())
        C = open(os.path.join(ROOT, 'configs', 'generate.json'), 'r')
        CONFIG = 'configs/generate.json'
        D = open('configs/other.yaml')
    ''',
    'operators/paths.py': '''
        import os
        from pathlib import Path
        ROOT = Path(__file__).resolve().parents[1]
        DATA = ROOT / 'data' / 'x.lance'
        HERE = Path(__file__).parent
        RESOURCE = HERE / 'data' / 'vocab.txt'
        UP = HERE.parent / 'runs'
        J = os.path.join(os.path.dirname(os.path.dirname(__file__)), 'data', 'y')
        CWD = Path.cwd() / 'logs'
        G = os.path.join(os.getcwd(), 'data/z.csv')
        PROMPT = Path(__file__).parent / 'prompts' / 'a.txt'
    ''',
    'tests/test_reads.py': '''
        import json
        from pathlib import Path
        DOC = json.loads(Path('configs/generate.json').read_text())
    ''',
}


def test_patterns_that_only_hold_against_the_parameter_file_text(tmp_path):
    for rel, text in SOURCES.items():
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_text(textwrap.dedent(text), encoding='utf-8')
    found = check_binding_usage(tmp_path, sorted(SOURCES), parameter_files=['configs/generate.json'])
    kinds = {URI_PREFIX: 'uri', DATA_PATH: 'path', PARAMETER_FILE.format(path='configs/generate.json'): 'params'}
    assert {(d['path'], d['line'], kinds[d['detail']]) for d in found} == {
        ('flows/prefix.py', 4, 'uri'), ('flows/prefix.py', 5, 'uri'), ('flows/prefix.py', 6, 'uri'),
        ('flows/reads.py', 5, 'params'), ('flows/reads.py', 6, 'params'), ('flows/reads.py', 7, 'params'),
        ('flows/reads.py', 8, 'params'),
        ('operators/paths.py', 5, 'path'), ('operators/paths.py', 8, 'path'), ('operators/paths.py', 9, 'path'),
        ('operators/paths.py', 10, 'path'), ('operators/paths.py', 11, 'path'),
    }
    assert all(d['rule'] == 'DF-08' and d['status'] == 'invalid' for d in found)


def test_forge_check_reports_the_finding_before_any_plan_is_resolved(tmp_path):
    root = tmp_path / 'proj'
    initialize_project(root, name='binding-lint')
    for name in ('flows', 'configs', 'data'):
        (root / name).mkdir()
    flow = root / 'flows' / 'generate.py'
    body = ('from demiflow import data\n'
            'def run(*, output_table):\n'
            '{guard}'
            '    return data.from_items([{{"id": 1}}]).write_lance(output_table["uri"], mode=output_table["mode"],'
            ' return_receipt=True)\n')
    flow.write_text(body.format(guard=''), encoding='utf-8')
    (root / 'configs' / 'generate.json').write_text(json.dumps({'output_table': {'kind': 'output', 'uri': 'data/g.lance'}}))
    register_flow(root, 'flows/generate.py:run', params='configs/generate.json')
    flow.write_text(body.format(guard='    data.require(output_table["uri"].startswith("data/"), "under data/")\n'),
                    encoding='utf-8')
    report = json.loads(CliRunner().invoke(cli_main, ['forge', 'check', '--root', str(root), '--entry',
                                                      'flows/generate.py:run', '--params', 'configs/generate.json',
                                                      '--json']).output)
    assert report['status'] == 'failed' and report['native_flow']['status'] == 'failed'
    finding = next(d for d in report['native_flow']['diagnostics'] if d['rule'] == 'DF-08')
    assert finding['path'] == 'flows/generate.py' and finding['line'] == 3 and finding['detail'] == URI_PREFIX
    assert 'execution_plan' not in report  # the static finding needs no plan resolution
    with pytest.raises(ValueError, match='DF-08|startswith'):
        register_flow(root, 'flows/generate.py:run', params='configs/generate.json')
