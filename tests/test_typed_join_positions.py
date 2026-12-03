import pyarrow as pa
import pytest

from demiflow.operators import typed_join


WINDOW = 4 << 20
MODES = ("inner", "left", "semi", "anti")


def column(values, dtype, cuts=()):
    return pa.chunked_array(
        [pa.array(values[start:end], type=dtype)
         for start, end in zip((0, *cuts), (*cuts, len(values)))],
        type=dtype,
    )


def positions(left, right, how="inner", *, maximum=WINDOW, retained=4096, check_stop=lambda: None):
    return typed_join.typed_join_positions(left, right, how=how, max_resident_bytes=maximum,
                                          retained_bytes=retained, check_stop=check_stop)


@pytest.mark.parametrize(("how", "expected"), [
    ("inner", [(0, 2), (1, 0), (1, 3), (4, 0), (4, 3)]),
    ("left", [(0, 2), (1, 0), (1, 3), (2, None), (3, None), (4, 0), (4, 3)]),
    ("semi", [(0, None), (1, None), (4, None)]),
    ("anti", [(2, None), (3, None)]),
])
def test_matches_all_modes_with_independent_composite_chunk_boundaries(how, expected):
    left = [column([4, 1, None, 1, 1], pa.int64(), (1, 1, 3)),
            column(["x", "y", "y", None, "y"], pa.string(), (2,))]
    right = [column([1, None, 4, 1], pa.int64(), (2,)),
             column(["y", "y", "x", "y"], pa.string(), (1, 3))]
    pairs, peak = positions(left, right, how)
    assert list(pairs) == expected
    assert 4096 < peak <= WINDOW


@pytest.mark.parametrize(("dtype", "left", "right", "expected"), [
    (pa.float64(), [float("nan"), -0.0, 0.0, float("inf"), float("-inf"), None],
     [0.0, -float("nan"), -0.0, None, float("-inf")], [(0, 1), (1, 2), (2, 0), (4, 4)]),
    (pa.list_(pa.int64()), [[None], [], None, [0, None], [0]],
     [[0], None, [None], [0, None], []], [(0, 2), (1, 4), (3, 3), (4, 0)]),
    (pa.struct([("b", pa.int64()), ("a", pa.string())]),
     [{"b": None, "a": "é"}, None, {"a": None, "b": None}],
     [None, {"b": None, "a": None}, {"a": "é", "b": None}], [(0, 2), (2, 1)]),
    (pa.string(), ["a", "", None, "é", "e\u0301", "\x00"],
     ["\x00", "", None, "e\u0301", "é"], [(1, 1), (3, 4), (4, 3), (5, 0)]),
])
@pytest.mark.parametrize("mode", MODES)
def test_supported_keys_match_and_other_types_decline(dtype, left, right, expected, mode):
    # Exact offsets from the former typed SQL paths, with top-level nulls
    # excluded and nested nulls retained by the canonical key codec.
    matched = dict(expected)
    by_mode = {
        "inner": expected,
        "left": [(i, matched.get(i)) for i in range(len(left))],
        "semi": [(i, None) for i in matched],
        "anti": [(i, None) for i in range(len(left)) if i not in matched],
    }
    result = positions([column(left, dtype)], [column(right, dtype)], mode)
    if not pa.types.is_string(dtype):
        assert result is None  # The canonical spool retains these key semantics.
        return
    pairs, _ = result
    assert list(pairs) == by_mode[mode]


@pytest.mark.parametrize("how", MODES)
@pytest.mark.parametrize("empty_left", [False, True])
def test_empty_port_with_declared_types(how, empty_left, monkeypatch):
    def no_key(*args):
        pytest.fail("an empty side cannot need key encoding")

    monkeypatch.setattr(typed_join, "_encode_key", no_key)
    left = [] if empty_left else [None, "x", "x"]
    right = [None, "x"] if empty_left else []
    pairs, _ = positions([column(left, pa.string())], [column(right, pa.string())], how)
    expected = [(i, None) for i in range(len(left))] if how in ("left", "anti") else []
    assert list(pairs) == expected


def test_sliced_string_offsets_and_backing_must_both_fit(monkeypatch):
    large = "raw\x00é" * 12_000
    source = pa.array([large, "short", large], pa.large_string())
    left = [pa.chunked_array([source.slice(1, 1)])]
    right = [column(["short"], pa.large_string())]
    pairs, peak = positions(left, right)
    assert list(pairs) == [(0, 0)]
    assert peak > left[0].get_total_buffer_size()
    assert positions(left, right, maximum=65_536, retained=0) is None

    real_encode = typed_join._encode_key
    attempted = []

    def track(slots, fields):
        attempted.append(True)
        return real_encode(slots, fields)

    monkeypatch.setattr(typed_join, "_encode_key", track)
    unbounded = [pa.chunked_array([source.slice(2, 1)])]
    # The full backing fits 4 MiB. The estimate for extracting and encoding
    # this particular string must decline before even producing its scalar.
    assert positions(right, unbounded) is None
    assert not attempted


def test_nested_null_values_can_cost_memory_without_arrow_buffers(monkeypatch):
    dtype = pa.list_(pa.null(), list_size=32_768)
    large = column([[None] * 32_768], dtype)

    def no_key(*args):
        pytest.fail("large nested key was extracted before reserving codec workspace")

    assert large.get_total_buffer_size() == 0
    monkeypatch.setattr(typed_join, "_encode_key", no_key)
    assert positions([large], [large]) is None


def test_duplicate_group_streams_all_pairs_within_key_index_bound():
    left = [column([0] + [1] * 70, pa.int32())]
    right = [column([0] + [1] * 70, pa.int32())]
    pairs, peak = positions(left, right, maximum=64 << 10)
    expected = [(0, 0)] + [(i, j) for i in range(1, 71) for j in range(1, 71)]
    assert iter(pairs) is pairs
    assert list(pairs) == expected
    exact, exact_peak = positions(left, right, maximum=peak)
    assert exact_peak == peak and list(exact) == expected
    assert positions(left, right, maximum=peak - 1) is None
    semi, _ = positions(left, right, "semi", maximum=64 << 10)
    assert list(semi) == [(i, None) for i in range(71)]


def test_retained_charge_can_prevent_matching_even_with_small_keys():
    left = [column(["x"], pa.string())]
    right = [column(["x"], pa.string())]
    pairs, peak = positions(left, right, retained=2 << 20)
    assert list(pairs) == [(0, 0)]
    assert peak > 2 << 20
    assert positions(left, right, maximum=peak - 1, retained=2 << 20) is None


def test_unproven_types_decline():
    left = [column([1], pa.int64())]
    assert positions(left, [column([True], pa.bool_())]) is None
    binary = [column([b"x"], pa.binary())]
    assert list(positions(binary, binary)[0]) == [(0, 0)]
    duplicated = pa.struct([("field", pa.int32()), ("field", pa.int64())])
    assert not typed_join.supports_typed_join_key(duplicated)


def test_misaligned_columns_raise():
    left = [column([1], pa.int64()), column([1], pa.int64())]
    right = [column([1], pa.int64()), column([], pa.int64())]
    with pytest.raises(ValueError, match="misaligned"):
        positions(left, right)


def test_key_encoding_error_propagates(monkeypatch):
    error = ValueError("invalid key")

    def reject(*args):
        raise error

    monkeypatch.setattr(typed_join, "_encode_key", reject)
    keys = [column([5], pa.int32())]
    with pytest.raises(ValueError) as actual:
        positions(keys, keys)
    assert actual.value is error


def test_cancellation_during_duplicate_group_enumeration_propagates(monkeypatch):
    class Stopped(Exception):
        pass

    real_encode = typed_join._encode_key
    encoded = 0
    enumerating_checks = 0

    def encode(*args):
        nonlocal encoded
        encoded += 1
        return real_encode(*args)

    def check_stop():
        nonlocal enumerating_checks
        if encoded == 10:  # eight build keys, one preflight and one live probe
            enumerating_checks += 1
            if enumerating_checks == 3:
                raise error

    error = Stopped("cancel in pair enumeration")
    monkeypatch.setattr(typed_join, "_encode_key", encode)
    with pytest.raises(Stopped) as actual:
        pairs, _ = positions([column([5], pa.int32())], [column([5] * 8, pa.int32())], check_stop=check_stop)
        list(pairs)
    assert actual.value is error
