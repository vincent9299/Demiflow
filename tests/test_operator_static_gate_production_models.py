"""Production proof vocabulary retains exact owners, sources and consumers."""
import ast
import copy
import hashlib
import json

import pytest

from test_operator_static_gate import repos, check, caller, gate, owner, COMMON, CONTRACT, OPERATOR


def definitions(source):
    tree = ast.parse(source)
    ambiguous = set()
    result = gate._index_definitions(tree, 'demiflow.model', gate.diag.Budget(), ambiguous)
    scopes = gate._scopes(tree, 'demiflow', {'demiflow.model': {}}, gate.diag.Budget(), module='demiflow.model')
    return result, ambiguous, scopes


def test_original_property_and_overload_have_distinct_source_identities():
    result, ambiguous, scopes = definitions('''from typing import overload
class Value:
 @property
 def value(self): return self._value
 @value.setter
 def value(self, value): self._value = value
 @overload
 def call(self, value: int) -> int: ...
 @overload
 def call(self, value: str) -> str: ...
 def call(self, value): return value
''')
    assert ambiguous == set()
    assert {'Value.value', 'Value.value.<setter>', 'Value.call', 'Value.call.<overload@0>',
            'Value.call.<overload@1>'} <= result.keys()
    assert len({scope.definition for scope in scopes}) == len(scopes)


@pytest.mark.parametrize('prefix,decorators', [
    ('property = evil\n', ('property', 'value.setter')),
    ('', ('unknown', 'value.setter')),
    ('from typing import overload\noverload = evil\n', ('overload', 'overload')),
    ('from evil import overload\n', ('overload', 'overload')),
])
def test_unknown_or_rebound_decorators_do_not_hide_ambiguous_overwrite(prefix, decorators):
    source = prefix + f'''class Value:
 @{decorators[0]}
 def value(self): ...
 @{decorators[1]}
 def value(self): ...
'''
    assert 'Value.value' in definitions(source)[1]


def application_fixture(repos, *, direct=False, reverse=False):
    candidate, policy, _, _, rules = repos
    app = 'demiflow/workbench/query.py'
    facade = 'demiflow/__init__.py'
    files = {facade: 'from .ports import Narrow\n',
             app: 'from demiflow' + ('.ports' if direct else '') + ' import Narrow\n'}
    if reverse:
        files[COMMON] = 'from demiflow.workbench.query import Narrow\n'
    fixed = candidate.commit(files)
    selected = copy.deepcopy(rules)
    selected['owners'][app] = {'module_id': 'application', 'role': 'application'}
    selected['application_interfaces'] = [['demiflow:Narrow', 'demiflow.ports:Narrow']]
    selected['allowed_edges'] += [[caller(facade), 'demiflow.ports:Narrow'],
                                 [caller(app), 'demiflow.ports:Narrow']]
    protected = policy.commit({gate.POLICY_PATH: json.dumps(selected)})
    return fixed, protected


def test_application_enters_only_named_actual_public_facade(repos):
    fixed, protected = application_fixture(repos)
    assert check(repos, fixed, policy_commit=protected)['status'] == 'passed'


def test_ordinary_edge_cannot_authorize_application_private_import(repos):
    fixed, protected = application_fixture(repos, direct=True)
    result = check(repos, fixed, policy_commit=protected)
    assert any(v['rule'] == 'application_private_dependency' for v in result['violations'])


def test_engine_cannot_reenter_through_application_reexport(repos):
    fixed, protected = application_fixture(repos, reverse=True)
    result = check(repos, fixed, policy_commit=protected)
    # Even when the final value is neutral, the product module must execute.
    assert result['status'] == 'failed'
    assert any(v['rule'] == 'engine_application_dependency' for v in result['violations'])


@pytest.mark.parametrize('path', [COMMON, 'demiflow/execution/worker/runtime.py'])
def test_application_scope_cannot_launder_engine_owner(repos, path):
    candidate, policy, _, _, rules = repos
    selected = copy.deepcopy(rules)
    selected['owners'][path] = {'module_id': 'application', 'role': 'application'}
    fixed = policy.commit({gate.POLICY_PATH: json.dumps(selected)})
    result = check(repos, policy_commit=fixed)
    assert result['error']['code'] == 'static_policy'


@pytest.mark.parametrize('target', ['ray.data:Dataset', 'ray.job_submission:JobSubmissionClient',
                                  'ray.dashboard.modules.job:JobHead', 'ray.util.queue:Queue'])
def test_ray_core_closure_never_changes_forbidden_execution_kinds(target):
    assert gate._external_kind(target) == 'forbidden-ray-execution'


def test_certificate_empty_or_incomplete_member_set_cannot_create_work_facts():
    with pytest.raises(ValueError, match='complete original chain'):
        gate.production.parse({'schema': gate.production.SCHEMA, 'certificates': [{
            'kind': 'worker_work_v1', 'members': {}, 'facts': [], 'consumers': []}]})


def test_dormant_closure_requires_original_positive_selector_and_08_owner():
    module = 'demiflow.execution.hosts.configuration'
    source = "def activate(policy):\n if policy.provider == 'ray_core':\n  import ray\n"
    tree = ast.parse(source)
    node = tree.body[0]
    proof = gate.production
    member = module + ':activate'
    closure = {'feature': 'ray-core', 'members': {member: {
        'module_sha256': hashlib.sha256(source.encode()).hexdigest(), 'ast_sha256': proof.digest(node)}},
        'activations': [{'caller': member, 'target': 'ray',
            'module_sha256': hashlib.sha256(source.encode()).hexdigest(), 'ast_sha256': proof.digest(node),
            'guard_path': ['body', 0]}]}
    meta = {'module': module, 'path': module.replace('.', '/') + '.py', 'tree': tree,
            'source_sha256': hashlib.sha256(source.encode()).hexdigest(),
            'definitions': {'activate': {'node': node}}}
    value = proof.parse_optional(closure)
    errors = []
    proof.observe_optional(value, meta, lambda *args: {'module_id': '08', 'role': 'common'},
                           lambda *args: errors.append(args))
    proof.finish_optional(value, lambda *args: errors.append(args))
    assert not errors and proof.dormant(value, member, 'ray', 3)
    value = proof.parse_optional(closure)
    proof.observe_optional(value, meta, lambda *args: {'module_id': '09', 'role': 'common'},
                           lambda *args: errors.append(args))
    proof.finish_optional(value, lambda *args: errors.append(args))
    assert errors and not proof.dormant(value, member, 'ray', 3)


@pytest.mark.parametrize('change,passed', [('', True), ('unknown_kwargs', False), ('extra_capture', False),
                                        ('wrong_target', False), ('wide_capture', False), ('fake_partial', False)])
def test_partial_requires_original_function_finite_capture_and_full_signature(repos, change, passed):
    from test_operator_static_gate import port_fixture, proof_identity, BOUND
    expression = 'partial(apply, make_bound())'
    replacements = {
        'unknown_kwargs': 'partial(apply, **unknown)',
        'extra_capture': 'partial(apply, make_bound(), value=5)',
        'wrong_target': 'partial(other, make_bound())',
        'wide_capture': 'partial(apply, RunJournal())',
        'fake_partial': 'fake_partial(apply, make_bound())',
    }
    expression = replacements.get(change, expression)
    common = f'''from functools import partial
from .ports import make_bound, apply, other
from .authority import RunJournal
from .feature import install
def assemble():
 return install(make_bound(), callback={expression})
'''
    provider = '''class Narrow: pass
def make_bound(): return Narrow()
def apply(capability, value): return value
def other(capability, value): return value
'''
    operator = 'class Nimbus: pass\ndef install(capability, *, callback):\n return capability\n'
    fixed, _, selected = port_fixture(repos, common=common, operator=operator, provider=provider)
    literal = {'kind': 'literal'}
    partial = {'kind': 'partial', 'target': 'demiflow.ports:apply', 'arguments': {'value': literal},
               'captures': {'capability': BOUND}, 'result': literal}
    selected['ports'][0]['arguments']['callback'] = partial
    selected['capabilities']['demiflow.ports:apply'] = {
        'arguments': {'capability': BOUND, 'value': literal}, 'result': literal,
        **proof_identity(provider, 'apply')}
    selected['allowed_edges'] = [edge for edge in selected['allowed_edges']
                                 if edge[0] != caller(COMMON, 'assemble.status')
                                 and edge[1] != caller(COMMON, 'assemble.status')]
    for ref in ('demiflow.ports:apply', 'demiflow.ports:other', 'demiflow.authority:RunJournal'):
        selected['allowed_edges'].extend([[caller(COMMON), ref], [caller(COMMON, 'assemble'), ref]])
    protected = repos[1].commit({gate.POLICY_PATH: json.dumps(selected)})
    result = check(repos, fixed, policy_commit=protected)
    assert (result['status'] == 'passed') == passed, json.dumps(result, indent=2)
    if not passed:
        assert any(v['rule'] == 'unproved_port_argument' for v in result['violations'])


@pytest.mark.parametrize('argument,passed', [('1', True), ('wide', False)])
def test_lambda_caller_has_exact_source_identity_phase_and_finite_arguments(repos, argument, passed):
    from test_operator_static_gate import proof_identity
    candidate, policy, _, _, rules = repos
    source = f'from .feature import install\ndef assemble(wide=None):\n return (lambda: install({argument}))()\n'
    implementation = 'class Nimbus: pass\ndef install(value): return value\n'
    fixed = candidate.commit({COMMON: source, OPERATOR: implementation})
    selected = copy.deepcopy(rules)
    scopes = gate._scopes(ast.parse(source), 'demiflow', {}, gate.diag.Budget(), module='demiflow.core')
    identity = next(scope.definition for scope in scopes if '<lambda@' in scope.definition)
    selected['definitions'][identity] = {'module_id': '03', 'role': 'assembly', 'phase': 'invoke'}
    literal = {'kind': 'literal'}
    selected['ports'] = [{'caller': identity, 'callee': 'demiflow.feature:install', 'phase': 'invoke',
                          'arguments': {'value': literal}, 'result': literal,
                          **proof_identity(implementation, 'install')}]
    fixed_policy = policy.commit({gate.POLICY_PATH: json.dumps(selected)})
    result = check(repos, fixed, policy_commit=fixed_policy)
    assert (result['status'] == 'passed') == passed, result
    if not passed:
        assert any(v['rule'] == 'unproved_port_argument' for v in result['violations'])
