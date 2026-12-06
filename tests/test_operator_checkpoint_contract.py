"""Exact local progress, pending input and original output preservation."""
from copy import deepcopy
from dataclasses import replace
from itertools import combinations

import pytest

from demiflow.execution.checkpoint.operator_validation import validate_operator_transition
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint import (
    CANDIDATE_SCHEMA, MANIFEST_SCHEMA, SEGMENT_MEDIA, UNIT_SCHEMA,
    decode_operator_manifest, decode_operator_ranges, decode_operator_unit,
    encode_operator_manifest, merge_operator_ranges, operator_candidate_id,
    operator_ranges_contain, operator_ranges_difference, operator_unit_id,
)
from test_runtime_v3_x import make_bounds


def unit(occurrence='operator'):
    return dict(schema=UNIT_SCHEMA, run_id='run', action_id='action', plan_revision=0,
                occurrence_id=occurrence, partition_id='p0', scope_kind='partition', scope_id='p0')


def manifest(*, version=1, expected=0, represented=((0, 80),), completed=None, pending=(),
             output=((0, 80),), segment=None):
    bounds = make_bounds()
    key = unit()
    stream = dict(producer_unit_id=operator_unit_id(key, bounds=bounds), edge_id='out',
                  output_port='main', target_partition='p0', route_epoch=0)
    incoming = dict(stream, producer_unit_id=operator_unit_id(unit('upstream'), bounds=bounds), edge_id='in')
    coverage = [list(pair) for pair in output]
    selected = coverage if segment is None else [list(pair) for pair in segment]
    size = sum(end-start for start, end in selected)
    body = dict(store_id='store', key='a'*64, digest='a'*64, size_bytes=100, media_type=SEGMENT_MEDIA)
    return dict(schema=MANIFEST_SCHEMA,
        candidate=dict(schema=CANDIDATE_SCHEMA, unit=key, version=version, expected_version=expected,
            origin=dict(attempt=1, fence='fence', work_id='b'*64, allocation_id='allocation',
                        boot_id='boot', assignment_epoch=1)),
        inputs=[dict(stream=incoming, input_port='main', represented=[list(p) for p in represented],
            completed=[list(p) for p in (represented if completed is None else completed)],
            pending=[list(p) for p in pending])],
        outputs=[dict(stream=stream, coverage=coverage, segments=[] if not size else [
            dict(segment_id='c'*64, coverage=selected, selection=[[0, size]], material=body)])],
        state_refs={}, source_cursor=None, completion=None)


def _ranges(values):
    result = []
    for value in sorted(values):
        if result and result[-1][1] == value:
            result[-1][1] += 1
        else:
            result.append([value, value+1])
    return result


def test_range_subtraction_matches_finite_set_model_and_never_expands_large_ordinals():
    bounds = make_bounds()
    sets = [set(items) for count in range(6) for items in combinations(range(5), count)]
    for left in sets:
        for right in sets:
            result = operator_ranges_difference(_ranges(left), _ranges(right), bounds=bounds)
            assert thaw_json(result) == _ranges(left-right)
            assert operator_ranges_contain(_ranges(left), _ranges(right), bounds=bounds) == (right <= left)
    assert operator_ranges_difference([[0, 2**62]], [[1, 2**62-1]], bounds=bounds) == (
        (0, 1), (2**62-1, 2**62))


@pytest.mark.parametrize('bad', [[[0, 0]], [[2, 1]], [[0, 2], [1, 3]], [[0, 1], [1, 2]],
                              [[True, 2]], [[-1, 2]], [[0, 2**63]], [[1, 2], [0, 1]]])
def test_invalid_or_noncanonical_frontiers_reject(bad):
    with pytest.raises(DataflowError):
        decode_operator_ranges(bad, bounds=make_bounds())


def test_pending_input_is_excluded_from_external_redelivery():
    bounds = make_bounds()
    saved = decode_operator_manifest(manifest(represented=((0, 81),), completed=((0, 80),),
                                             pending=((80, 81),)), bounds=bounds)
    progress = saved['inputs'][0]
    assert operator_ranges_difference([[0, 100]], progress['represented'], bounds=bounds) == ((81, 100),)
    assert progress['pending'] == ((80, 81),)
    malformed = thaw_json(saved)
    malformed['inputs'][0]['completed'] = [[0, 81]]
    with pytest.raises(DataflowError, match='completed plus pending'):
        decode_operator_manifest(malformed, bounds=bounds)


def test_manifest_is_detached_and_versions_do_not_depend_on_worker_birth():
    bounds = make_bounds()
    original = manifest()
    saved = decode_operator_manifest(original, bounds=bounds)
    original['inputs'][0]['represented'][0][1] = 999
    assert saved['inputs'][0]['represented'] == ((0, 80),)
    with pytest.raises(TypeError):
        saved['candidate']['version'] = 99
    first = thaw_json(saved['candidate'])
    following = deepcopy(first)
    following['origin'].update(boot_id='new-boot', attempt=2, fence='new-fence')
    assert operator_unit_id(first['unit'], bounds=bounds) == operator_unit_id(following['unit'], bounds=bounds)
    assert operator_candidate_id(first, bounds=bounds) != operator_candidate_id(following, bounds=bounds)
    raw = encode_operator_manifest(saved, bounds=bounds)
    assert decode_operator_manifest(raw, bounds=bounds) == saved
    with pytest.raises(DataflowError):
        decode_operator_manifest(raw[:-1] + b',"schema":"forged"}', bounds=bounds)


def test_82_completion_does_not_confirm_81_and_zero_output_progress_can_advance():
    bounds = make_bounds()
    first = manifest(represented=((0, 80), (81, 82)), output=())
    validate_operator_transition(None, first, bounds=bounds)
    second = manifest(version=2, expected=1, represented=((0, 82),), output=())
    validate_operator_transition(first, second, bounds=bounds)
    assert operator_ranges_difference([[0, 82]], first['inputs'][0]['represented'], bounds=bounds) == ((80, 81),)
    regressed = manifest(version=2, expected=1, represented=((0, 80),), output=())
    with pytest.raises(DataflowError, match='input progress regressed'):
        validate_operator_transition(first, regressed, bounds=bounds)


def test_confirmation_requires_exact_new_output_material_not_old_files_or_a_maximum():
    bounds = make_bounds()
    first = manifest()
    second = manifest(version=2, expected=1, represented=((0, 100),), output=((0, 100),), segment=((80, 100),))
    validate_operator_transition(first, second, bounds=bounds)
    for missing in ([], [[81, 100]], [[0, 100]]):
        changed = manifest(version=2, expected=1, represented=((0, 100),), output=((0, 100),), segment=missing)
        with pytest.raises(DataflowError, match='exact material coverage'):
            validate_operator_transition(first, changed, bounds=bounds)
    with pytest.raises(DataflowError, match='missing declared predecessor'):
        validate_operator_transition(None, second, bounds=bounds)


def test_original_units_streams_and_pending_completion_cannot_be_forged():
    bounds = make_bounds()
    for mutate in (
        lambda value: value['outputs'][0]['stream'].update(producer_unit_id='e'*64),
        lambda value: value['inputs'][0]['stream'].update(target_partition='other'),
        lambda value: value['candidate']['unit'].update(worker_id='forged'),
        lambda value: value['candidate'].update(version=True),
    ):
        value = manifest(); mutate(value)
        with pytest.raises(DataflowError):
            decode_operator_manifest(value, bounds=bounds)
    value = manifest(represented=((0, 81),), completed=((0, 80),), pending=((80, 81),))
    value['completion'] = dict(reason='input_exhausted', evidence_refs=[])
    with pytest.raises(DataflowError, match='unfinished input'):
        decode_operator_manifest(value, bounds=bounds)


def test_progress_metadata_and_encoding_respect_the_combined_budget():
    bounds = make_bounds()
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        decode_operator_manifest(manifest(), bounds=replace(bounds, max_control_bytes=64))
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        operator_ranges_difference([[0, 10]], [[1, 2], [3, 4]], bounds=replace(bounds, max_pending_events=2))
    assert merge_operator_ranges([[3, 5], [0, 1], [1, 4]], bounds=bounds) == ((0, 5),)
    with pytest.raises(DataflowError):
        decode_operator_unit({**unit(), 'scope_kind': 'worker'}, bounds=bounds)
