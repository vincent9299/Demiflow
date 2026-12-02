"""Production proof vocabulary retains exact owners, sources and consumers."""
import ast
import copy
import hashlib
import json
from pathlib import Path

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


@pytest.mark.parametrize('side', ['control', 'inspection'])
@pytest.mark.parametrize('fault', [None, 'direct', 'neighbor', 'ungranted', 'mutate_table', 'replace_getter'])
def test_host_application_entry_requires_exact_proven_named_contract(repos, side, fault):
    candidate, policy, _, _, rules = repos
    module = 'demiflow.execution.host.' + ('internal' if fault == 'neighbor' else side)
    facade = module.replace('.', '/') + '.py'
    table_path = 'demiflow/execution/host/_surface.py'
    app = 'demiflow/workbench/query.py'
    source = (Path(__file__).resolve().parents[1] / f'demiflow/execution/host/{side}.py').read_text()
    table = f"SURFACE = {{'exports': {{'{side}': {{'Narrow': ['demiflow.ports', 'Narrow']}}}}}}\n"
    if fault == 'mutate_table':
        table += f"SURFACE['exports']['{side}']['Narrow'] = ['demiflow.feature', 'Nimbus']\n"
    if fault == 'replace_getter':
        source = source.replace('value = getattr(import_module(module), member)',
                                'value = custom_loader(module, member)')
    imported = 'demiflow.ports' if fault == 'direct' else module
    fixed = candidate.commit({facade: source, table_path: table,
                              app: f'from {imported} import Narrow\n'})
    selected = copy.deepcopy(rules)
    selected['owners'].update({facade: owner('other'), table_path: owner('other'),
                              app: {'module_id': 'application', 'role': 'application'}})
    selected['application_interfaces'] = ([] if fault == 'ungranted' else
                                          [[module + ':Narrow', 'demiflow.ports:Narrow']])
    selected['allowed_edges'] += [[caller(facade), 'demiflow.execution.host._surface:SURFACE'],
                                 [caller(table_path), 'demiflow.ports'],
                                 [caller(facade), 'demiflow.ports:Narrow'],
                                 [caller(app), 'demiflow.ports:Narrow']]
    protected = policy.commit({gate.POLICY_PATH: json.dumps(selected)})
    result = check(repos, fixed, policy_commit=protected)
    assert (result['status'] == 'passed') == (fault is None), result
    if fault in ('direct', 'ungranted'):
        assert any(v['rule'] == 'application_private_dependency' for v in result['violations']), result
    if fault == 'neighbor':
        assert any(v['rule'] == 'invalid_application_interface' for v in result['violations']), result


@pytest.mark.parametrize('bad_pin', [False, True])
def test_actual_catalog_extends_precise_facade_without_private_grant(repos, bad_pin):
    candidate, policy, _, _, rules = repos
    catalog = "PUBLIC_MODULES = ('demiflow.lance',)\n"
    facade = 'demiflow/lance/__init__.py'
    app = 'demiflow/workbench/query.py'
    path = 'demiflow/forge/platform.py'
    fixed = candidate.commit({facade:'from demiflow.ports import Narrow\n', app:'from demiflow.lance import Narrow\n', path:catalog})
    selected = copy.deepcopy(rules)
    selected['owners'][facade] = {'module_id':'12','role':'other'}
    selected['owners'][app] = selected['owners'][path] = {'module_id':'application','role':'application'}
    selected['application_catalog'] = {'module_sha256':'0'*64 if bad_pin else hashlib.sha256(catalog.encode()).hexdigest(), 'modules':['demiflow.lance']}
    selected['application_interfaces'] = [['demiflow.lance:Narrow','demiflow.ports:Narrow']]
    selected['allowed_edges'] += [['demiflow.lance:<module>','demiflow.ports:Narrow'],[caller(app),'demiflow.ports:Narrow']]
    protected = policy.commit({gate.POLICY_PATH:json.dumps(selected)})
    result = check(repos, fixed, policy_commit=protected)
    assert (result['status']=='passed') != bad_pin, json.dumps(result, indent=2)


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


@pytest.mark.parametrize('target', ['ray.data:Dataset',
                                  'ray.dashboard.modules.job:JobHead', 'ray.util.queue:Queue'])
def test_ray_core_closure_never_changes_forbidden_execution_kinds(target):
    assert gate._external_kind(target) == 'forbidden-ray-execution'


def test_pipeline_jobs_has_separate_optional_feature_and_exact08_entry():
    assert gate._external_kind('ray.job_submission:JobSubmissionClient') == 'ray-jobs'
    entry = 'demiflow.execution.hosts.ray:RayPipelineBackend._run_impl'
    assert gate._optional_owner(entry, 'demiflow/execution/hosts/ray.py', {'module_id':'08','role':'common'}, 'ray-jobs')
    assert not gate._optional_owner(entry, 'demiflow/execution/hosts/ray.py', {'module_id':'09','role':'common'}, 'ray-jobs')
    assert not gate._optional_owner(entry + '_other', 'demiflow/execution/hosts/ray.py', {'module_id':'08','role':'common'}, 'ray-jobs')
    closure = {'feature':'ray-core','valid':True,'members':{entry:{}},'sites':{}}
    assert not gate.production.optional_entry(closure, 'ray-jobs', entry, 'ray.job_submission:JobSubmissionClient')
    assert not gate.production.dormant(closure, entry, 'ray.job_submission:JobSubmissionClient', 1, 'ray-jobs')


def test_closed_none_reset_keeps_definition_but_never_supplies_callable_origin():
    result, ambiguous, scopes = definitions('''def outer(flag):
 callback = None
 if flag:
  def callback(): return 1
 try: return callback
 finally: callback = None
''')
    assert not ambiguous
    assert result['outer.callback']['kind'] == 'function'
    scope = next(s for s in scopes if s.qualified == 'outer')
    assert len(scope.bindings['callback']) == 3
    # The binding still contains both None values; definition indexing does
    # not turn this conditional value into a capability/closed callee.
    assert sum(isinstance(v, ast.Constant) and v.value is None for v in scope.bindings['callback']) == 2


@pytest.mark.parametrize('binding', ['evil', 'other()'])
def test_unknown_function_replacement_is_still_ambiguous(binding):
    assert 'callback' in definitions('def callback(): return 1\ncallback = '+binding+'\n')[1]


def test_conditional_function_bodies_remain_distinct_and_binding_is_not_selected():
    result, ambiguous, scopes = definitions('''def outer(flag):
 if flag:
  def callback(): return 1
 else:
  def callback(): return 2
 return callback()
''')
    assert not ambiguous
    assert len([name for name in result if name.startswith('outer.callback.__branch_')]) == 2
    scope = next(s for s in scopes if s.qualified == 'outer')
    assert len(scope.bindings['callback']) == 2


def test_real_runtime_import_survives_duplicate_static_type_import():
    _, _, scopes = definitions('''from typing import TYPE_CHECKING
from authority import Value
if TYPE_CHECKING:
 from authority import Value
def use(): return Value()
''')
    assert scopes[0].bindings['Value'] == [gate.Ref('authority', 'Value')]


@pytest.mark.parametrize('mutation', ['typing.TYPE_CHECKING = True', 'setattr(typing, "TYPE_CHECKING", True)', 'escape(typing)'])
def test_mutated_or_escaped_typing_namespace_cannot_hide_runtime_import(mutation):
    _, _, scopes = definitions('import typing\n'+mutation+'\nif typing.TYPE_CHECKING:\n from authority import Value\n')
    assert scopes[0].bindings['Value'] == [gate.Ref('authority', 'Value')]


@pytest.mark.parametrize('future,guard,rebound,runtime,expected', [
    (True, 'TYPE_CHECKING', '', False, True),
    (True, 'TYPE_CHECKING', 'TYPE_CHECKING = True\n', False, False),
    (True, 'TYPE_CHECKING', '', True, False),
    (False, 'TYPE_CHECKING', '', False, False),
])
def test_type_only_import_is_not_runtime_authority(repos, future, guard, rebound, runtime, expected):
    candidate, policy, _, _, rules = repos
    source = ('from __future__ import annotations\n' if future else '') + 'from typing import TYPE_CHECKING\n' + rebound
    source += 'if '+guard+':\n from .authority import RunJournal\n'
    source += 'def declared(value: RunJournal):\n return '+('RunJournal()' if runtime else 'None')+'\n'
    fixed = candidate.commit({COMMON: source})
    result = check(repos, fixed)
    assert (result['status']=='passed') == expected, result
    if runtime or not future:
        assert any(v['rule']=='type_only_runtime_reference' for v in result['violations'])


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


def public_identity_source():
    parents = {'RuntimeContractError': 'TypeError', 'ServiceStopped': 'RuntimeError',
               'ModelServiceError': 'RuntimeError', 'ModelServiceConfigurationError': 'ModelServiceError, ValueError'}
    return '\n'.join(f'class {name}({parents[name]}):\n __module__ = {module!r}\n'
                     for name, module in gate.production.PUBLIC_ERROR_NAMES.items())


@pytest.mark.parametrize('change', ['original', 'other_module', 'execute', 'class_effect'])
def test_public_pickle_identity_requires_inert_original_class(change):
    source = public_identity_source()
    if change == 'other_module':
        source = source.replace("'demiflow.data.runtime_contract'", "'demiflow.services.contracts'")
    elif change == 'execute':
        source = source.replace("'demiflow.data.runtime_contract'", 'execute()')
    elif change == 'class_effect':
        source = source.replace("'demiflow.data.runtime_contract'", "'demiflow.data.runtime_contract'\n effect = execute()")
    cert = {'metadata_symbols': set()}
    if change == 'original':
        gate.production._metadata_semantics('public_identity_v1', gate.production.ERROR_MODULE + ':<module>', ast.parse(source), cert)
        assert len(cert['metadata_symbols']) == 4
    else:
        with pytest.raises(ValueError):
            gate.production._metadata_semantics('public_identity_v1', gate.production.ERROR_MODULE + ':<module>', ast.parse(source), cert)


@pytest.mark.parametrize('wrong', [False, True])
def test_public_identity_resolves_to_same_neutral_type(wrong):
    m = gate.production
    cert = {'kind': 'public_identity_v1', 'valid': True}
    originals = {module + ':' + name: {m.ERROR_MODULE + ':' + name} for name, module in m.PUBLIC_ERROR_NAMES.items()}
    if wrong:
        originals['demiflow.data.runtime_contract:RuntimeContractError'] = {m.ERROR_MODULE + ':ServiceStopped'}
    errors = []
    m.metadata_exports([cert], originals.__getitem__, lambda *e: errors.append(e))
    assert cert['valid'] != wrong
    assert bool(errors) == wrong


def test_public_identity_does_not_exempt_new_consumer_or_arbitrary_literal():
    m = gate.production
    cert = {'kind': 'public_identity_v1', 'valid': True, 'seen_consumers': set(),
            'metadata_symbols': {(m.ERROR_MODULE, 2, 'demiflow.data.runtime_contract')}}
    assert not m.metadata_symbol([cert], 'demiflow.other', 2, 'demiflow.data.runtime_contract')
    errors = []
    m.check_consumer([cert], 'demiflow.other:read', m.ERROR_MODULE + ':RuntimeContractError.__module__', lambda *e: errors.append(e))
    assert errors and not cert['valid']


@pytest.mark.parametrize('expression', ['value.kernel_symbol', 'value.compiler_symbol', 'value.kernel_symbol = other'])
def test_new_symbol_field_consumer_never_inherits_registry_proof(expression):
    module = 'demiflow.consumer'
    tree = ast.parse('def use(value):\n ' + expression + '\n')
    scopes = gate._scopes(tree, 'demiflow', {module: {}}, gate.diag.Budget(), module=module)
    cert = {'kind': 'symbolic_registry_v1', 'failed': False}
    errors = []
    gate.production.metadata_field_consumers([cert], {'scopes': {s.definition: s for s in scopes}}, lambda *e: errors.append(e))
    assert cert['failed'] and errors


def test_finite_lowering_route_never_transfers_to_new_caller_or_new_arguments():
    m = gate.production
    call = ast.parse('_lowering(definition.compiler_symbol)(operation, program_ref=program_ref, bounds=bounds)').body[0].value
    caller = m.COMPILE_MODULE + ':compile_kernel_spec'
    cert = {'valid': True, 'metadata_routes': {(caller, call.lineno, m.digest(call)): m.REGISTRY_LOWERINGS}}
    assert m.metadata_route([cert], caller, call) == m.REGISTRY_LOWERINGS
    assert m.metadata_route([cert], 'demiflow.other:invoke', call) is None
    call.func.args[0] = ast.Name(id='unknown', ctx=ast.Load())
    assert m.metadata_route([cert], caller, call) is None
