"""The SDK and driver retain one bounded neutral consumption/value contract."""
from datetime import date
from decimal import Decimal
from pathlib import Path
import subprocess
import sys

import pytest

from demiflow.data import execution_contract as sdk
from demiflow.data.runtime_contract import check_size as sdk_size
from demiflow.execution.contracts import dataflow as dto
from demiflow.execution.contracts.control_errors import RuntimeContractError
from demiflow.execution.contracts.scalar_values import check_size


@pytest.mark.parametrize('kind,args,message', [
    ('take', {'limit': True}, 'Dataset.take n must be a non-negative integer'),
    ('take', {'limit': -1}, 'Dataset.take n must be a non-negative integer'),
    ('take', {'limit': 1.5}, 'Dataset.take n must be a non-negative integer'),
    ('take', {'format': None}, 'Dataset.take format must be rows, default, numpy, pandas or pyarrow'),
    ('take', {'format': 'unsupported'}, 'Dataset.take format must be rows, default, numpy, pandas or pyarrow'),
    ('take_all', {'max_rows': True, 'max_bytes': 1}, 'Dataset.take_all max_rows must be a non-negative integer'),
    ('take_all', {'max_rows': -1, 'max_bytes': 1}, 'Dataset.take_all max_rows must be a non-negative integer'),
    ('take_all', {'max_rows': 0, 'max_bytes': True}, 'Dataset.take_all max_bytes must be a positive integer'),
    ('take_all', {'max_rows': 0, 'max_bytes': 0}, 'Dataset.take_all max_bytes must be a positive integer'),
    ('take_all', {'max_rows': 0, 'max_bytes': '1'}, 'Dataset.take_all max_bytes must be a positive integer'),
])
def test_actual_sdk_and_driver_requests_keep_original_validation(kind, args, message):
    construct = (lambda: sdk.Take(None, None, args.get('limit', 20), args.get('format', 'rows'))
                 if kind == 'take' else sdk.TakeAll(None, None, args.get('max_rows'), args.get('max_bytes')))
    with pytest.raises(ValueError) as error:
        construct()
    assert str(error.value) == message
    with pytest.raises(dto.DataflowError) as error:
        dto.ActionRequest(kind, None, None, args, None, (), 'local', None)
    assert error.value.code == 'INVALID_CONTRACT' and message in str(error.value)


def test_shared_rules_preserve_valid_zero_consumption_and_all_formats():
    assert sdk.validate_take is dto.validate_take
    assert sdk.validate_take_all is dto.validate_take_all
    assert sdk.TAKE_FORMATS is dto.TAKE_FORMATS
    for format in sdk.TAKE_FORMATS:
        assert sdk.Take(None, None, 0, format).format == format
        request = dto.ActionRequest('take', None, None, {'limit': 0, 'format': format}, None, (), 'local', None)
        assert request.arguments['limit'] == 0
    sdk.TakeAll(None, None, 0, 1)
    dto.ActionRequest('take_all', None, None, {'max_rows': 0, 'max_bytes': 1}, None, (), 'local', None)


def test_original_resident_depth_item_and_closed_scalar_limits_are_shared():
    assert sdk_size is check_size
    value = {'date': date(2026, 12, 2), 'price': Decimal('-1.2300'), 'payload': (b'abc', {'x'})}
    measured = check_size(value)
    assert check_size(value, measured) == measured
    with pytest.raises(RuntimeContractError, match='byte budget'):
        check_size(value, measured - 1)
    nested = 0
    for _ in range(16):
        nested = [nested]
    check_size(nested)
    with pytest.raises(RuntimeContractError, match='nesting/item'):
        check_size([nested])
    check_size([None] * 99999)
    with pytest.raises(RuntimeContractError, match='nesting/item'):
        check_size([None] * 100000)
    class Unknown:
        def __reduce__(self):
            raise AssertionError('size check must not serialize unknown objects')
    with pytest.raises(RuntimeContractError, match='Unsupported runtime value type: Unknown'):
        check_size(Unknown())


def test_neutral_codec_and_consumers_do_not_import_retired_domain_owners():
    code = '''import importlib.abc, sys
class BlockFormerOwners(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname in {'demiflow.data.execution_contract', 'demiflow.data.runtime_contract',
                        'demiflow.data.dataflow_operation'}:
            raise AssertionError('neutral contract reverse-imported ' + fullname)
sys.meta_path.insert(0, BlockFormerOwners())
from demiflow.execution.contracts.dataflow import ActionRequest
from demiflow.execution.contracts.record_codec import _encode_payload, _decode_payload
from demiflow.execution.contracts.scalar_values import check_size
from decimal import Decimal
row = {'v': Decimal('1.2300')}
assert _decode_payload(_encode_payload(row, max_bytes=4096), max_bytes=4096) == row
assert check_size(row) > 0
ActionRequest('take', None, None, {'limit': 0}, None, (), 'local', None)
'''
    result = subprocess.run([sys.executable, '-B', '-c', code], cwd=Path(__file__).resolve().parents[1],
                            capture_output=True, text=True, timeout=20)
    assert result.returncode == 0, result.stdout + result.stderr
