"""A model request policy does not invent control over independently declared tools."""
import pytest
from demiflow.environment import OperatorEnvironment
from demiflow.operator_llm.flow_contract import agent_facts
from test_agentmap_async import agent


def test_model_policy_keeps_native_local_tool_declaration_valid():
    declaration = agent([{'item': 'question', 'resources': {}}], request_policy='model-policy')
    actor = declaration._stages[0]
    facts = agent_facts(actor, actor.environment)
    assert facts['contract'] == 'demiflow.agent.node.v3'
    assert 'read_documents' in actor.environment.operators


def test_unsupported_tool_request_policy_rejects_before_binding_or_call():
    with pytest.raises(ValueError, match='Unknown operator declaration fields'):
        OperatorEnvironment(operators={'read_documents': {'request_policy': 'tool-policy'}},
                            resources='resources')
