"""Bounded real-repository scale without granting new architecture permissions."""
import json
import hashlib

import pytest
from test_operator_static_gate import repos, check, caller, owner, gate, COMMON, CONTRACT, OPERATOR


def bundle(repos, edge_groups, mutate=None):
    _, policy, _, _, rules = repos
    parts, files = [], {}
    for index, edges in enumerate(edge_groups):
        path = f'edges/part_{index}.json'
        raw = json.dumps(edges)
        parts.append({'path': path, 'sha256': hashlib.sha256(raw.encode()).hexdigest()})
        files[path] = raw
    value = {'schema': gate._BUNDLE_SCHEMA, 'policy': {**rules, 'allowed_edges': []}, 'edge_shards': parts}
    if mutate:
        mutate(value, files)
    files[gate.POLICY_PATH] = json.dumps(value)
    return policy.commit(files)


def test_shards_keep_exact_original_edges_and_fixed_git_identity(repos):
    candidate, policy, _, _, rules = repos
    fixed = bundle(repos, [rules['allowed_edges'][:2], rules['allowed_edges'][2:]])
    (policy.path / 'edges/part_0.json').write_text('[]')
    result = check(repos, policy_commit=fixed)
    assert result['status'] == 'passed', result
    assert len(result['policy']['edge_shards']) == 2
    changed = candidate.commit({COMMON: 'from .feature import Nimbus\n'})
    result = check(repos, changed, policy_commit=fixed)
    assert any(x['rule'] == 'common_domain_dependency' for x in result['violations'])


@pytest.mark.parametrize('change', ['digest', 'duplicate_path', 'escape', 'duplicate_edge', 'inline', 'extra'])
def test_shards_reject_incomplete_or_conflicting_protected_inputs(repos, change):
    rules = repos[4]
    groups = [rules['allowed_edges'][:2], rules['allowed_edges'][2:]]
    if change == 'duplicate_edge':
        groups[1].append(groups[0][0])
    def mutate(value, files):
        if change == 'digest':
            value['edge_shards'][0]['sha256'] = '0' * 64
        elif change == 'duplicate_path':
            value['edge_shards'][1] = value['edge_shards'][0]
        elif change == 'escape':
            value['edge_shards'][0]['path'] = '../policy.json'
        elif change == 'inline':
            value['policy']['allowed_edges'] = rules['allowed_edges']
        elif change == 'extra':
            value['skip'] = ['demiflow']
    result = check(repos, policy_commit=bundle(repos, groups, mutate))
    assert result['status'] == 'failed'
    assert result['error']['code'] == 'static_policy'


def test_source_ast_is_not_report_rows_and_is_released_between_modules(repos):
    candidate, _, _, _, _ = repos
    changed = candidate.commit({COMMON: 'from .ports import Narrow\nvalues=(' + '0,' * 60000 + ')\nNarrow()\n'})
    result = check(repos, changed)
    assert result['status'] == 'passed', result
    assert result['scan']['source_ast_nodes'] > gate.diag.Limits().rows
    assert result['scan']['retained_proof_ast_nodes'] == 0
    assert result['scan']['peak_resident_ast_nodes'] < gate._MAX_PROOF_NODES


def test_actual_single_module_over_fixed_syntax_bound_fails_before_scope_retention(repos):
    candidate, _, _, _, _ = repos
    changed = candidate.commit({COMMON: 'values=(' + '0,' * gate._MAX_PROOF_NODES + ')\n'})
    result = check(repos, changed)
    assert result['status'] == 'failed'
    assert result['error']['code'] == 'budget_proof_nodes'
    assert result['scan'] == {}


def test_total_source_bound_is_separate_and_does_not_auto_grow(repos, monkeypatch):
    monkeypatch.setattr(gate, '_MAX_SOURCE_NODES', 4)
    result = check(repos)
    assert result['status'] == 'failed'
    assert result['error']['code'] == 'budget_source_nodes'


def test_ambiguous_definition_stays_denied_without_hiding_later_modules(repos):
    candidate, _, _, _, _ = repos
    changed = candidate.commit({CONTRACT: 'class Narrow:\n def x(self): pass\n def x(self): pass\n',
                                COMMON: 'from .feature import Nimbus\n'})
    result = check(repos, changed)
    assert result['status'] == 'failed'
    assert 'error' not in result
    rules = {item['rule'] for item in result['violations']}
    assert {'ambiguous_definition', 'common_domain_dependency'} <= rules
    assert result['scan']['modules'] == 7


@pytest.mark.parametrize('actual_owner,expected', [('08', 'passed'), ('09', 'failed'), ('10', 'failed')])
def test_actual_resource_provider_is_exact_08_ray_core_entry(repos, actual_owner, expected):
    from test_operator_static_gate import optional_fixture
    fixed, protected, selected = optional_fixture(repos, path='demiflow/resources/ray.py')
    selected['owners']['demiflow/resources/ray.py'] = {'module_id': actual_owner, 'role': 'common'}
    if actual_owner != '08':
        protected = repos[1].commit({gate.POLICY_PATH: json.dumps(selected)})
    assert check(repos, fixed, policy_commit=protected)['status'] == expected


def test_local_value_cannot_be_a_forged_original_global_definition(repos):
    candidate, policy, _, _, rules = repos
    changed = candidate.commit({COMMON: 'def compute():\n local_value = 42\n return local_value\n'})
    selected = {**rules, 'definitions': {caller(COMMON, 'compute.local_value'): owner('other')}}
    protected = policy.commit({gate.POLICY_PATH: json.dumps(selected)})
    result = check(repos, changed, policy_commit=protected)
    assert result['status'] == 'failed'
    assert any(x['rule'] == 'invalid_policy_definition' for x in result['violations'])
