"""Trace unchanged prompt JSON and the explicit old/current policy boundary.

Original evidence: b4dd417:execution/recovery_identity.py:plan_identity and
b4dd417:execution/chain.py:plan_code_pin select exactly five policy fields.
The current SDK's MapStreamOptions is a different execution declaration.
Never regenerate the archived golden from current code.
"""
import copy
import hashlib
import json
from pathlib import Path

import pytest

GOLDEN = Path(__file__).parent / 'fixtures/runtime_v3_history/prompt-identities.json'


def verify_prompt_identities(golden_path=GOLDEN):
    from demiflow import data
    from demiflow.operator_llm.parser import parse_prompt_pack
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.seal.program_identity import plan_identity
    from demiflow.execution.seal.plan_facts import operation_facts
    from demiflow.execution.seal.business_sources import plan_code_pin
    golden = json.loads(golden_path.read_text())
    assert golden['original_commit'] == 'b4dd41722130be3898a8a98057541d843777906e'
    assert hashlib.sha256(golden['prompt'].encode()).hexdigest() == golden['prompt_sha256']
    measured, historical = {}, {}
    for size in (1024, 1025, 1500):
        configured = golden['prompt'].replace('result: {type: string}', 'result: {type: string, enum: '
            + json.dumps([str(index) for index in range(size)]) + '}')
        dataset = data.from_items([{'item': 'one'}]).map_prompt('enrich',
            config=parse_prompt_pack(configured), inputs={'payload': 'item'}, output='answer')
        native = operation_facts(dataset._plan.operations[-1])['native']
        action = plan_identity('materialize', dataset._source, dataset._plan)
        operation = action['operations'][0]
        fields = operation['policy']['stream_options']['fields']
        original = copy.deepcopy(action)
        original['operations'][0]['policy'] = {key: fields[key] for key in
            ('concurrency', 'queue_depth', 'catch', 'hard_timeout', 'execution')}
        historical[str(size)] = dict(native_id=identity(native), operation_id=identity(original['operations'][0]),
            action_id=identity(original), code_operations_id=identity(original['operations']))
        assert historical[str(size)] == golden['identities'][str(size)], (size, historical[str(size)])
        current_code = plan_code_pin(dataset._plan)['operations']
        assert current_code == action['operations']
        assert fields == {'concurrency': 1, 'queue_depth': None, 'execution': 'inline', 'catch': [],
            'callable_scope': 'stage', 'row_result': 'mapping', 'hard_timeout': None,
            'node_concurrency': None, 'concurrency_group': None, 'request_policy': None}
        measured[str(size)] = dict(native_id=identity(native), operation_id=identity(operation),
            action_id=identity(action), code_operations_id=identity(current_code))
        assert measured[str(size)]['native_id'] == historical[str(size)]['native_id']
        assert measured[str(size)]['operation_id'] != historical[str(size)]['operation_id']
    return dict(original_commit=golden['original_commit'], identities=measured, historical=historical,
                fixture_sha256=hashlib.sha256(golden_path.read_bytes()).hexdigest())


def test_original_prompt_golden_and_current_full_options_are_both_verified():
    result = verify_prompt_identities()
    assert set(result['identities']) == {'1024', '1025', '1500'}


def test_original_prompt_golden_drift_is_still_rejected(tmp_path):
    original = json.loads(GOLDEN.read_text())
    original['identities']['1025']['operation_id'] = '0' * 64
    path = tmp_path / 'corrupt-golden.json'
    path.write_text(json.dumps(original))
    with pytest.raises(AssertionError):
        verify_prompt_identities(path)
