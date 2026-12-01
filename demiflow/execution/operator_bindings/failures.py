"""Translate bounded operator error data at the original public/narrow boundary.

Only these exact built-in operator types are reconstructed. The engine neither
imports a supplied class name nor interprets domain tags when making decisions.
"""
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_errors import OperatorFailureSpec, OperatorFailure, operator_failure_spec, operator_failure_data


def _error_types():
    from demiflow.operator_llm.errors import (
        PromptBudgetExceededError, PromptReplayMissError, PromptProviderUnavailableError,
        PromptProviderCapabilityError, PromptResponseParseError, PromptResponseContractError, PromptStreamError)
    from demiflow.operator_llm.journal import UncertainPromptCall
    from demiflow.embeddings.payload import EmbeddingProtocolError
    from demiflow.errors import InvalidLanceRequest, LanceWriteConflict, LanceWriteError
    return (PromptBudgetExceededError, PromptReplayMissError, PromptProviderUnavailableError,
        PromptProviderCapabilityError, PromptResponseParseError, PromptResponseContractError, PromptStreamError,
        UncertainPromptCall, EmbeddingProtocolError, InvalidLanceRequest, LanceWriteConflict, LanceWriteError)


def restore_operator_failure(error):
    """Restore approved public types without changing unknown/control semantics.

    Called by the result adapter and by the operator's own journal adapter.
    Unknown tags remain neutral fatal errors. No retry or resource decision is
    made here; a known tag must match its original mandatory classification.
    """
    remaining = 32

    def restore(value, depth):
        nonlocal remaining
        remaining -= 1
        result = value
        if type(value) is OperatorFailure:
            spec = operator_failure_spec(value)
            for cls in _error_types():
                expected = OperatorFailureSpec(*type.__getattribute__(cls, '__dict__')['__operator_failure_spec__'])
                if expected.tag != spec.tag:
                    continue
                if spec != expected:
                    raise DataflowError('INVALID_CONTRACT', 'Operator error changed its declared classification')
                fields = BaseException.__dict__['__dict__'].__get__(value)
                from demiflow.errors import LanceWriteError
                if cls is LanceWriteError:
                    data = operator_failure_data(value)
                    if data is None:
                        break  # Unknown stays fatal when a receipt cannot be carried.
                    import json
                    from demiflow.lance.model import LanceWriteReceipt
                    try:
                        receipt = LanceWriteReceipt.from_dict(json.loads(data))
                        result = cls(receipt)
                    except (ValueError, TypeError, KeyError, RecursionError):
                        break  # Malformed domain data grants no public receipt.
                else:
                    result = cls(fields['_message'])
                break
        elif isinstance(value, BaseExceptionGroup) and depth < 4:
            children = BaseExceptionGroup.exceptions.__get__(value)
            # Local errors outside the bounded transport vocabulary retain
            # their original surface; this adapter does not expand them.
            if 1 <= len(children) <= min(16, remaining):
                restored = [restore(child, depth + 1) if remaining > 0 else child for child in children]
                if any(a is not b for a, b in zip(children, restored)):
                    message = BaseExceptionGroup.message.__get__(value)
                    result = BaseExceptionGroup(message[:2048], restored)
                    # The common transport may have omitted unknown members.
                    # Rebuilding approved public leaves cannot discard its
                    # fatal summary of those original omitted members.
                    fields = BaseException.__dict__['__dict__'].__get__(value)
                    if type(fields.get('code')) is str and fields['code'] == 'UNKNOWN_EFFECT':
                        result.code = 'UNKNOWN_EFFECT'
        if result is not value:
            fields = BaseException.__dict__['__dict__'].__get__(value)
            notes = fields.get('__notes__', ())
            if type(notes) in (tuple, list):
                available = 8000
                for note in notes[:16]:
                    if type(note) is str:
                        result.add_note(note[-available:])
                        available -= min(available, len(note))
                        if not available:
                            break
        return result

    return restore(error, 0)
