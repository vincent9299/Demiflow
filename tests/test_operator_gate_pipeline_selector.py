"""The optional carrier starts only in the original admitted host scope."""
import ast
import hashlib
from pathlib import Path

import pytest

from test_operator_static_gate import gate


ROOT = Path(__file__).resolve().parents[1]
MODULE = 'demiflow.execution.hosts.pipeline_deployment'
CALLER = MODULE + ':driver_worker_scope'
TARGET = 'demiflow.execution.hosts.ray_connection:connect_ray_core'


def metadata(module, source):
    tree = ast.parse(source)
    return {'module': module, 'path': module.replace('.', '/') + '.py', 'tree': tree,
            'source_sha256': hashlib.sha256(source.encode()).hexdigest(),
            'definitions': {node.name: {'node': node} for node in tree.body
                            if isinstance(node, (ast.FunctionDef, ast.ClassDef))}}


def check_scope(source, *, caller=CALLER, owner='08'):
    proof = gate.production
    module = caller.partition(':')[0]
    meta = metadata(module, source)
    node = proof._node(meta, caller)
    guards = [(path, part) for path, part in proof.walk_paths(node) if isinstance(part, ast.If)]
    path, guard = guards[0]
    target_module = TARGET.partition(':')[0]
    original = metadata(target_module, (ROOT / (target_module.replace('.', '/') + '.py')).read_text())
    closure = proof.parse_optional({'feature': 'ray-core', 'members': {
        target_module + ':<module>': {'module_sha256': original['source_sha256'],
                                     'ast_sha256': proof.digest(original['tree'])}},
        'activations': [{'caller': caller, 'target': TARGET,
            'module_sha256': meta['source_sha256'], 'ast_sha256': proof.digest(node),
            'guard_path': list(path)}]})
    errors = []
    fail = lambda *args: errors.append(args)
    for item in (original, meta):
        proof.observe_optional(closure, item,
            lambda reference, _: {'module_id': owner if reference == caller else '08', 'role': 'common'}, fail)
    proof.finish_optional(closure, fail)
    return closure, errors, guard.body[0].lineno


def actual_scope():
    tree = ast.parse((ROOT / (MODULE.replace('.', '/') + '.py')).read_text())
    node, = [part for part in tree.body if isinstance(part, ast.FunctionDef) and part.name == 'driver_worker_scope']
    return ast.unparse(node)


def test_current_pipeline_host_scope_activates_only_the_selected_connection():
    closure, errors, line = check_scope(actual_scope())
    assert not errors and closure['valid']
    assert gate.production.dormant(closure, CALLER, TARGET, line)
    assert not gate.production.dormant(closure, CALLER, TARGET, line - 1)
    assert not gate.production.dormant(closure, CALLER, TARGET, line, feature='ray-jobs')


@pytest.mark.parametrize('before,after', [
    ('binding = admitted_pipeline_worker(request)', 'binding = request'),
    ('binding = admitted_pipeline_worker(request)', 'binding = unadmitted_worker(request)'),
    ("binding.provider == 'ray_core'", "request.submission_backend == 'ray'"),
    ("binding.provider == 'ray_core'", "binding.provider != 'ray_core'"),
    ('namespace=binding.namespace', 'namespace=request.namespace'),
    ('yield binding', 'binding = request\n        yield binding'),
])
def test_changed_host_scope_is_refused_even_after_source_pins_are_updated(before, after):
    source = actual_scope()
    assert source.count(before) == 1
    closure, errors, _ = check_scope(source.replace(before, after))
    assert errors and not closure['valid']


def test_retired_driver_submission_branch_cannot_activate_a_worker_carrier():
    source = "def execute_driver(request):\n    if request.backend == 'ray':\n        connect_ray_core()\n"
    closure, errors, _ = check_scope(source, caller='demiflow.execution.pipeline.driver:execute_driver', owner='01')
    assert errors and not closure['valid']


def test_current_host_selector_cannot_be_owned_by_the_driver_module():
    closure, errors, _ = check_scope(actual_scope(), owner='01')
    assert errors and not closure['valid']
