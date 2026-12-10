"""Detachment preserves preallocation bounds and never invokes mapping hooks."""
from dataclasses import replace
from types import MappingProxyType

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.local_boundary import _Budget
from test_runtime_v3_x import make_bounds


def test_caller_growth_between_admission_and_copy_still_obeys_original_limit(monkeypatch):
    from demiflow.execution.contracts import local_boundary
    original = {'rows': ['small']}
    measure = local_boundary._document_size
    def growing(*args, **kwargs):
        if kwargs.get('detach'):
            original['rows'].append('x' * 4096)
        return measure(*args, **kwargs)
    monkeypatch.setattr(local_boundary, '_document_size', growing)
    bounds = replace(make_bounds(), max_control_bytes=2048, max_state_bytes=2048)
    with pytest.raises(DataflowError) as failure:
        _Budget(bounds).copy(original)
    assert failure.value.code == 'BUDGET_EXCEEDED'


def test_foreign_proxy_is_rejected_without_business_callbacks():
    class Foreign(dict):
        def __len__(self):
            raise AssertionError('foreign length')
        def __getitem__(self, key):
            raise AssertionError('foreign lookup')
        def get(self, key, default=None):
            raise AssertionError('foreign get')
        def items(self):
            raise AssertionError('foreign items')
    with pytest.raises(DataflowError, match='builtin mapping'):
        _Budget(make_bounds()).copy(MappingProxyType(Foreign()))


def test_nested_proxy_detaches_and_cycles_and_live_peers_still_fail():
    original = {'rows': [{'text': '雪\n"\\'}]}
    copied = _Budget(make_bounds()).copy(MappingProxyType(original))
    original['rows'][0]['text'] = 'changed'
    assert copied == {'rows': [{'text': '雪\n"\\'}]}
    cyclic = {}
    cyclic['self'] = MappingProxyType(cyclic)
    with pytest.raises(DataflowError, match='[Cc]yclic'):
        _Budget(make_bounds()).copy(cyclic)
    with pytest.raises(DataflowError, match='live peer'):
        _Budget(make_bounds()).copy({'nested': {'schema': 'demiflow.peer.v2'}})


@pytest.mark.parametrize('raw', [b'{"k":1,"k":2}', b'{"k":NaN}', b'{"k":"\\ud800"}',
    b'{"nested":{"schema":"demiflow.peer.v2"}}'])
def test_parsed_private_metadata_still_rejects_ambiguous_or_nondurable_values(raw):
    with pytest.raises(DataflowError):
        _Budget(make_bounds()).copy(raw)


@pytest.mark.parametrize('frozen', [False, True])
def test_scalar_metadata_admission_matches_canonical_bytes_at_exact_limit(frozen):
    import json
    from demiflow.execution.contracts.recovery_contract import _document_size, RecoveryContractError
    value = {'empty': [[], {}, ()], 'values': [None, True, False, 0, -123456789,
        2**63-1, 1.25, -0.0, 'plain', '雪😀\n\t\x00"\\', '\u0080\u0800']}
    expected = json.dumps(value, sort_keys=True, ensure_ascii=False,
                          allow_nan=False, separators=(',', ':')).encode('utf-8')
    source = MappingProxyType(value) if frozen else value
    assert _document_size(source, len(expected), frozen=frozen) == len(expected)
    copied = _document_size(source, len(expected), frozen=frozen, detach=True)
    value['values'].append('changed after capture')
    assert json.dumps(copied, sort_keys=True, ensure_ascii=False,
                      allow_nan=False, separators=(',', ':')).encode('utf-8') == expected
    with pytest.raises(RecoveryContractError, match='byte budget'):
        _document_size(copied, len(expected)-1, frozen=frozen)


def test_scalar_metadata_still_counts_each_logical_value_before_aliasing():
    from demiflow.execution.contracts.recovery_contract import _document_size, RecoveryContractError
    # Shared immutable leaves save storage, but do not remove JSON value nodes.
    values = [[None] * 16383 for _ in range(4)]
    values[-1].pop()
    assert _document_size(values, 1 << 20, detach=True) == values  # exactly 65536 nodes
    values[-1].append(None)
    with pytest.raises(RecoveryContractError, match='structural budget'):
        _document_size(values, 1 << 20, detach=True)
