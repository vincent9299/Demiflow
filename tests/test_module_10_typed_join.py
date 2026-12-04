"""Typed joins preflight finite keys and stream multiplicity within one grant."""
import itertools

import pyarrow as pa
import pytest

from demiflow.operators.typed_join import typed_join_positions


def positions(left, right, how='inner', maximum=512*1024, check=lambda: None):
    return typed_join_positions(left, right, how=how, max_resident_bytes=maximum,
        retained_bytes=4096, check_stop=check)


@pytest.mark.parametrize('how,expected', [
    ('inner', [(0, 0), (0, 2), (2, 0), (2, 2)]),
    ('left', [(0, 0), (0, 2), (1, None), (2, 0), (2, 2), (3, None)]),
    ('semi', [(0, None), (2, None)]), ('anti', [(1, None), (3, None)]),
])
@pytest.mark.parametrize('dtype', [pa.binary(), pa.large_binary(), pa.binary(1)])
def test_binary_slices_preserve_null_and_duplicate_semantics(dtype, how, expected):
    left = pa.chunked_array([pa.array([b'z', b'a', None, b'a', b'x'], type=dtype).slice(1)])
    right = pa.chunked_array([pa.array([b'a', None, b'a'], type=dtype)])
    pairs, peak = positions([left], [right], how)
    assert iter(pairs) is pairs and list(pairs) == expected and peak <= 512*1024


def test_many_to_many_pairs_do_not_accumulate_with_output_multiplicity():
    key = pa.chunked_array([pa.array([1] * 2048, type=pa.int64())])
    pairs, peak = positions([key], [key])
    assert peak < 512*1024
    assert list(itertools.islice(pairs, 3)) == [(0, 0), (0, 1), (0, 2)]
    pairs.close()


@pytest.mark.parametrize('dtype,values', [
    (pa.float64(), [0., float('nan')]), (pa.list_(pa.int64()), [[1], [2]]),
    (pa.struct([('a', pa.int64())]), [{'a': 1}, {'a': 2}]),
])
def test_unproved_types_decline_before_delivery(dtype, values):
    key = pa.chunked_array([pa.array(values, type=dtype)])
    assert positions([key], [key]) is None


def test_all_left_key_workspace_is_proved_before_first_pair():
    left = pa.chunked_array([pa.array(['a', 'x' * 8192])])
    right = pa.chunked_array([pa.array(['a'])])
    assert positions([left], [right], maximum=64*1024) is None


def test_error_after_first_pair_propagates_without_declining_candidate():
    stopped = False
    def check():
        if stopped:
            raise TimeoutError('original work deadline')
    key = pa.chunked_array([pa.array([1, 1], type=pa.int64())])
    pairs, _ = positions([key], [key], check=check)
    assert next(pairs) == (0, 0)
    stopped = True
    with pytest.raises(TimeoutError, match='original work'):
        next(pairs)
