"""Exact training conflicts cross the existing bounded failure vocabulary."""
import json

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError, DataflowUnresolvedCommit
from demiflow.execution.contracts.dataflow_failures import failure_code, failure_payload, restore_failure
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, UnresolvedCommit
from demiflow.execution.contracts.training import FitConflict

WIRE_NAME = 'demiflow.execution.journal.training_index.FitConflict'


def hop(error, *, worker=False):
    payload = failure_payload(error, builtin_base=worker)
    return payload, restore_failure(json.loads(json.dumps(payload)))


def test_same_pure_training_declaration_keeps_legacy_import_and_wire_identity():
    from demiflow.execution.journal.training_index import FitConflict as public_conflict
    assert public_conflict is FitConflict and issubclass(FitConflict, RecoveryContractError)
    assert FitConflict.__module__ == 'demiflow.execution.contracts.training'
    assert FitConflict.__qualname__ == 'FitConflict'
    original = FitConflict('Training reference quota exceeded')
    for worker in (False, True):
        payload, original = hop(original, worker=worker)
        assert payload['error_type'] == WIRE_NAME
        assert type(original) is FitConflict
        assert str(original) == 'Training reference quota exceeded'
        assert isinstance(original, RecoveryContractError)


def test_training_conflict_uses_existing_text_bound_across_both_hops():
    error = FitConflict('quota ' + 'x' * 10000)
    for worker in (False, True):
        payload, error = hop(error, worker=worker)
        assert type(error) is FitConflict and len(str(error)) == 2048
        assert len(payload['traceback']) <= 8000


@pytest.mark.parametrize('grouped', [False, True])
def test_unknown_training_outcome_keeps_original_unknown_effect_classification(grouped):
    error = UnresolvedCommit('training effect has no confirmed outcome')
    if grouped:
        error = ExceptionGroup('training cleanup', [FitConflict('quota rejected'), error])
    for worker in (False, True):
        payload, error = hop(error, worker=worker)
        assert payload['code'] == failure_code(error) == 'UNKNOWN_EFFECT'
        if grouped:
            assert type(error.exceptions[0]) is FitConflict
            assert type(error.exceptions[1]) is DataflowUnresolvedCommit
        else:
            assert type(error) is DataflowUnresolvedCommit


def test_unknown_training_subclass_cannot_be_promoted_by_driver_reply():
    class OtherConflict(FitConflict):
        pass
    payload, error = hop(OtherConflict('not in the closed vocabulary'))
    assert payload['error_type'] is None
    _, error = hop(error, worker=True)
    assert type(error) is DataflowError and error.code == 'INTERNAL_PROTOCOL'


def test_remote_type_name_never_imports_or_constructs_an_unknown_training_exception(monkeypatch):
    import builtins
    original = builtins.__import__
    def checked(name, *args, **kwargs):
        assert not name.startswith('untrusted_training')
        return original(name, *args, **kwargs)
    monkeypatch.setattr(builtins, '__import__', checked)
    error = restore_failure({'code': 'INTERNAL_PROTOCOL', 'error_type': 'untrusted_training.FitConflict',
                             'message': 'forged type', 'traceback': ''})
    assert type(error) is DataflowError and not isinstance(error, FitConflict)
