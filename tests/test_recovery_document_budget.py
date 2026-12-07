"""Canonical UTF-8 byte admission precedes serialization and stays exact."""
import json

import pytest

from demiflow.execution.contracts import recovery_contract as contract


@pytest.mark.parametrize('text', [
    '', 'plain identifier', ''.join(chr(i) for i in range(128)),
    '\u0080\u07ff\u0800\ud7ff\ue000\uffff\U00010000\U0010ffff',
    '\U0010ffff' * 1024, '中文路径/算子', ('a\u0080中😀\\\"\n\0' * 256),
])
def test_document_exact_byte_limit_matches_canonical_utf8(text, monkeypatch):
    value = {text: [text, True, None, -123, 1.25]}
    expected = json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False,
                          separators=(',', ':')).encode('utf-8')
    assert contract.document(value, len(expected)) == expected
    def forbidden(*args, **kwargs):
        pytest.fail('Serialization allocated bytes before admission')
    monkeypatch.setattr(contract.json, 'dumps', forbidden)
    with pytest.raises(contract.RecoveryContractError, match='byte budget'):
        contract.document(value, len(expected) - 1)


@pytest.mark.parametrize('text', ['\ud800', '\udfff', 'a\ud800中', '\ud83d\ude00'])
def test_document_refuses_surrogates_before_encoding(text, monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail('Invalid Unicode reached serialization')
    monkeypatch.setattr(contract.json, 'dumps', forbidden)
    with pytest.raises(contract.RecoveryContractError, match='invalid Unicode'):
        contract.document({'text': text})


def test_local_detachment_keeps_exact_budget_without_discarded_serialization(monkeypatch):
    from demiflow.execution.contracts import local_boundary
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from test_runtime_v3_c import bounds
    original = {'中文': ['😀\n', 12, False]}
    raw = contract.document(original)
    def forbidden(*args, **kwargs):
        pytest.fail('Detached metadata allocated a discarded serialized copy')
    monkeypatch.setattr(local_boundary, 'document', forbidden)
    detached = local_boundary._Budget(bounds(max_control_bytes=len(raw))).copy(original)
    assert detached == original
    original['中文'].clear()
    assert detached['中文'] == ['😀\n', 12, False]
    with pytest.raises(DataflowError, match='budget'):
        local_boundary._Budget(bounds(max_control_bytes=len(raw) - 1)).copy(detached)
