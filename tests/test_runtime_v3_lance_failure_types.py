"""Lance request and budget failures reach the caller of an action with their own type."""
import json

import pytest

from demiflow.errors import InvalidLanceRequest, LanceWriteConflict, LanceWriteError
from demiflow.execution.contracts.dataflow_failures import failure_payload, restore_failure
from demiflow.execution.operator_bindings.failures import restore_operator_failure


@pytest.mark.parametrize('kind', [InvalidLanceRequest, LanceWriteConflict, MemoryError])
def test_lance_failure_type_and_message_survive_the_worker_boundary(kind):
    try:
        raise kind('query exceeds max_query_dimensions')
    except kind as error:
        payload = json.loads(json.dumps(failure_payload(error)))
    restored = restore_operator_failure(restore_failure(payload))
    assert type(restored) is kind and str(restored) == 'query exceeds max_query_dimensions'


def indeterminate_receipt():
    from demiflow._compat.error_transport import make_error
    from demiflow.lance.model import LanceWriteReceipt
    return LanceWriteReceipt(request_hash='request-identity', uri='/owned/output.lance',
        expected_version=1, committed_version=None, input_rows=1, written_rows=None,
        schema_hash='original-schema', status='indeterminate',
        error=make_error(module='builtins', type_name='OSError', message='lost commit response'))


def test_indeterminate_receipt_survives_two_neutral_hops_without_becoming_retryable():
    from demiflow.execution.contracts.dataflow_failures import failure_code, failure_memory_bound
    from demiflow.execution.contracts.operator_errors import OperatorFailure
    from demiflow.execution.contracts.record_codec import metadata_structure_bound
    from demiflow.execution.kernels.dataflow import _business_miss
    receipt = indeterminate_receipt()
    error = LanceWriteError(receipt)
    for _ in range(2):
        payload = failure_payload(error)
        assert failure_memory_bound(error) >= 3 * metadata_structure_bound(payload)
        assert payload['code'] == 'UNKNOWN_EFFECT'
        error = restore_failure(json.loads(json.dumps(payload)))
        assert type(error) is OperatorFailure
        assert _business_miss(error, {'catch': ['builtins.Exception']}) is None
    actual = restore_operator_failure(error)
    assert type(actual) is LanceWriteError
    assert actual.receipt.to_dict() == receipt.to_dict()
    assert failure_code(actual) == 'UNKNOWN_EFFECT' and actual.reconciliation_required


@pytest.mark.parametrize('data', [None, 'not json', '{}', '{"status":"committed"}'])
def test_missing_or_invalid_receipt_stays_unknown(data):
    from demiflow.execution.contracts.operator_errors import OperatorFailure
    payload = failure_payload(LanceWriteError(indeterminate_receipt()))
    if data is None:
        payload['operator_error'].pop('data')
    else:
        payload['operator_error']['data'] = data
    neutral = restore_failure(payload)
    assert restore_operator_failure(neutral) is neutral
    assert type(neutral) is OperatorFailure and neutral.code == 'UNKNOWN_EFFECT'


def test_operator_data_bound_is_checked_before_domain_decode():
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    payload = failure_payload(LanceWriteError(indeterminate_receipt()))
    payload['operator_error']['data'] = 'x' * 32769
    with pytest.raises(DataflowError, match='finite text envelope'):
        restore_failure(payload)


def test_oversized_local_receipt_is_never_truncated_into_a_different_receipt():
    from dataclasses import replace
    from demiflow.execution.contracts.operator_errors import OperatorFailure
    receipt = indeterminate_receipt()
    receipt = replace(receipt, error={**receipt.error, 'context': {'detail': 'x' * 100000}})
    error = LanceWriteError(receipt)
    assert error.receipt is receipt
    payload = failure_payload(error)
    assert 'data' not in payload['operator_error'] and payload['code'] == 'UNKNOWN_EFFECT'
    assert type(restore_operator_failure(restore_failure(payload))) is OperatorFailure


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_run_public_boundary_restores_the_original_domain_failure(tmp_path, mode):
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.pipeline.local_kernel import local_execution
    with pytest.raises(InvalidLanceRequest, match='original validation'):
        with RunContext.start(tmp_path/'run'), local_execution(worker_mode=mode):
            data.range(1).map(invalid_row).run()


def invalid_row(row):
    raise InvalidLanceRequest('original validation')
