"""D14 coordinates stay exact across sparse routed blocks and frozen cut facts."""
from copy import deepcopy
from dataclasses import asdict
import hashlib
import json

import pytest

from demiflow.execution.contracts import local_boundary as contract
from demiflow.execution.contracts.dataflow import SourceSnapshot
from demiflow.execution.contracts.dataflow_codec import encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from test_runtime_v3_x import make_bounds
from test_work_completion_contract import completion

BOUNDS = make_bounds()
WORK, CUT = 'a' * 64, 'b' * 64


def ref(name='data'):
    digest = identity(name)
    return dict(store_id='store', key=digest, digest=digest, size_bytes=50, media_type='application/json')


def source():
    return dict(kind='source', source_id='c' * 64, split_id='d' * 64, source_version='e' * 64)


def edge(**changes):
    return dict(kind='edge', edge_id='edge', producer_partition='upstream',
                target_partition='downstream', route_epoch=1, **changes)


def block(**changes):
    value = dict(delivery_id='f' * 64, block_id='1' * 64, first_route_sequence=0,
                 last_route_sequence=2, row_count=2, rows=[[1, 2]])
    value.update(changes)
    return value


def coverage(*, rows=((1, 2),), through=0):
    return dict(kind='edge', through_route=through, blocks=[block(rows=[list(pair) for pair in rows])])


def cursor():
    return dict(split_id='d' * 64, offset={'ordinal': 83}, next_sequence=83,
                end_of_input=False, lease_ref=None, pending_refs=[])


def input_(stream=None, *, covered=None, states=('kernel',)):
    stream = stream or edge()
    port = dict(occurrence_id='consumer', input_port=None if stream['kind'] == 'source' else 'main')
    covered = covered if covered is not None else coverage()
    return dict(input_id=contract.checkpoint_input_id(WORK, port, stream), port=port, stream=stream,
                coverage=covered, cursor=cursor() if stream['kind'] == 'source' else None, state_ids=list(states))


def material(*, start=0, end=1, row_start=0, body=None):
    return dict(kind='block', data_ref=body or ref(), frame_start=start, frame_end=end,
                delivery_id='f' * 64, block_id='1' * 64, block_row_start=row_start)


def boundary(**changes):
    value = dict(schema=contract.LOCAL_BOUNDARY_SCHEMA, cut_id=CUT, work_id=WORK,
                 plan_revision=2, inputs=[], outputs=[], pending_inputs=[], gaps=[], state_ids=[])
    value.update(changes)
    return value


def canonical(value):
    return json.loads(contract.encode_local_boundary(value, bounds=BOUNDS))


def zero_output(item):
    value = dict(output_id='0' * 64, occurrence_id='filter', partition_id='downstream', output_port='main',
                 start_output=0, end_output=0, rows=0, data_ref=None,
                 input_slices=[dict(input_id=item['input_id'], coverage=deepcopy(item['coverage']))], blocks=[])
    value['output_id'] = contract.checkpoint_output_id(value, work_id=WORK, bounds=BOUNDS)
    return value


def test_sparse_route_block_partial_is_its_original_second_row_not_route_one():
    item = input_()
    original = boundary(inputs=[item], state_ids=['kernel'])
    raw = contract.encode_local_boundary(original, bounds=BOUNDS)
    result = contract.decode_local_boundary(raw, bounds=BOUNDS)
    saved = result['inputs'][0]['coverage']
    assert saved['through_route'] == 0
    assert saved['blocks'][0]['row_count'] == 2
    assert saved['blocks'][0]['rows'] == ((1, 2),)
    assert saved['blocks'][0]['last_route_sequence'] == 2
    # Deep immutability severs the caller's mutable range containers.
    item['coverage']['blocks'][0]['rows'][0][0] = 0
    assert saved['blocks'][0]['rows'] == ((1, 2),)
    with pytest.raises(TypeError):
        result['plan_revision'] = 7
    assert contract.encode_local_boundary(result, bounds=BOUNDS) == raw


def test_larger_route_tail_does_not_promote_a_prefix():
    first = block(rows=[[0, 2]])
    later = block(delivery_id='2' * 64, block_id='3' * 64,
                  first_route_sequence=50, last_route_sequence=70, row_count=2, rows=[[0, 2]])
    item = input_(covered=dict(kind='edge', through_route=0, blocks=[first, later]))
    decoded = contract.decode_local_boundary(canonical(boundary(inputs=[item], state_ids=['kernel'])), bounds=BOUNDS)
    # The missing target block chain is a runtime proof, never guessed here.
    assert decoded['inputs'][0]['coverage']['through_route'] == 0
    assert len(decoded['inputs'][0]['coverage']['blocks']) == 2


@pytest.mark.parametrize('changes', [
    {'rows': [[1, 3]]}, {'row_count': 0}, {'row_count': True}, {'rows': [[0, 2], [1, 2]]},
    {'last_route_sequence': -1}, {'row_count': 4}, {'route_sequence': 1},
    {'first_route_sequence': 2**63}, {'rows': []},
])
def test_invalid_or_invented_block_coordinates_fail(changes):
    item = input_()
    item['coverage']['blocks'][0].update(changes)
    with pytest.raises(DataflowError):
        canonical(boundary(inputs=[item], state_ids=['kernel']))


def test_same_delivery_cannot_change_its_block_or_overlap_the_claimed_prefix():
    item = input_()
    item['coverage']['blocks'].append(block(block_id='3' * 64, first_route_sequence=3, last_route_sequence=5))
    with pytest.raises(DataflowError, match='repeats'):
        canonical(boundary(inputs=[item], state_ids=['kernel']))
    item = input_(covered=coverage(through=1))
    with pytest.raises(DataflowError, match='prefix'):
        canonical(boundary(inputs=[item], state_ids=['kernel']))


def test_source_out_of_order_completion_keeps_the_unfinished_hole():
    # Zero-based positions: index 80 is still pending, index 81 completed.
    item = input_(source(), covered=dict(kind='source', through=80, complete=[[81, 82]]))
    result = contract.decode_local_boundary(canonical(boundary(inputs=[item], state_ids=['kernel'])), bounds=BOUNDS)
    assert result['inputs'][0]['coverage'] == dict(kind='source', through=80, complete=((81, 82),))
    item['coverage']['complete'] = [[83, 84]]
    with pytest.raises(DataflowError, match='cursor'):
        canonical(boundary(inputs=[item], state_ids=['kernel']))


def test_zero_output_is_one_coalesced_input_range_without_a_data_file():
    item = input_(source(), covered=dict(kind='source', through=80, complete=[]), states=())
    output = zero_output(item)
    value = boundary(inputs=[item], outputs=[output])
    result = contract.decode_local_boundary(canonical(value), bounds=BOUNDS)
    assert len(result['outputs']) == 1 and result['outputs'][0]['rows'] == 0
    assert contract.local_boundary_roots(result, bounds=BOUNDS) == ()
    value['outputs'][0]['data_ref'] = ref()
    with pytest.raises(DataflowError, match='zero output'):
        canonical(value)


def test_processed_input_cannot_advance_without_output_or_state():
    item = input_(states=())
    with pytest.raises(DataflowError, match='neither corresponding output nor fixed state'):
        canonical(boundary(inputs=[item]))
    value = boundary(inputs=[item], outputs=[zero_output(item)])
    value['outputs'][0]['input_slices'][0]['coverage']['blocks'][0]['rows'] = [[0, 1]]
    value['outputs'][0]['output_id'] = contract.checkpoint_output_id(value['outputs'][0], work_id=WORK, bounds=BOUNDS)
    with pytest.raises(DataflowError, match='outside the fixed processed set'):
        canonical(value)


def test_nonzero_logical_output_can_be_covered_downstream_without_saving_it_again():
    item = input_(source(), covered=dict(kind='source', through=2, complete=[]), states=())
    output = zero_output(item)
    output.update(partition_id='upstream', end_output=2, rows=2,
                  blocks=[dict(stream=edge(), block=block(rows=[[0, 2]]), material=None)])
    output['output_id'] = contract.checkpoint_output_id(output, work_id=WORK, bounds=BOUNDS)
    decoded = contract.decode_local_boundary(canonical(boundary(inputs=[item], outputs=[output])), bounds=BOUNDS)
    assert decoded['outputs'][0]['data_ref'] is None
    assert contract.local_boundary_roots(decoded, bounds=BOUNDS) == ()
    # Shape acceptance preserves input effects; it does not authorize recovery.
    output['input_slices'] = []
    output['output_id'] = contract.checkpoint_output_id(output, work_id=WORK, bounds=BOUNDS)
    with pytest.raises(DataflowError, match='neither corresponding output nor fixed state'):
        canonical(boundary(inputs=[item], outputs=[output]))


def test_logical_frontier_reuses_original_descriptor_identity_and_closed_shape():
    item = input_(source(), covered=dict(kind='source', through=2, complete=[]), states=())
    output = zero_output(item)
    output.pop('data_ref')
    value = dict(work_id=WORK, outputs=[output])
    decoded = contract.decode_logical_output_frontier(value, bounds=BOUNDS)
    assert decoded['outputs'][0]['output_id'] == output['output_id']
    with pytest.raises(TypeError):
        decoded['outputs'][0]['rows'] = 3
    with pytest.raises(DataflowError, match='identity'):
        contract.decode_logical_output_frontier({**value, 'work_id': 'c' * 64}, bounds=BOUNDS)
    output['data_ref'] = None
    with pytest.raises(DataflowError):
        contract.decode_logical_output_frontier(value, bounds=BOUNDS)


def test_callback_sized_zero_outputs_must_be_coalesced_before_encoding():
    item = input_(source(), covered=dict(kind='source', through=2, complete=[]), states=())
    first, second = zero_output(item), zero_output(item)
    first['input_slices'][0]['coverage'] = dict(kind='source', through=1, complete=[])
    second['input_slices'][0]['coverage'] = dict(kind='source', through=0, complete=[[1, 2]])
    for output in (first, second):
        output['output_id'] = contract.checkpoint_output_id(output, work_id=WORK, bounds=BOUNDS)
    with pytest.raises(DataflowError, match='coalesced'):
        canonical(boundary(inputs=[item], outputs=[first, second]))


def test_pending_block_slice_has_exact_material_and_is_disjoint_from_processed():
    item = input_()
    pending = {key: deepcopy(item[key]) for key in ('input_id', 'port', 'stream', 'coverage')}
    pending['coverage'] = coverage(rows=((0, 1),))
    pending['materials'] = [material()]
    value = boundary(inputs=[item], pending_inputs=[pending], state_ids=['kernel'])
    assert len(contract.local_boundary_roots(canonical(value), bounds=BOUNDS)) == 1
    pending['materials'][0]['block_row_start'] = 1
    with pytest.raises(DataflowError, match='coverage'):
        canonical(value)
    pending['coverage'] = coverage()
    with pytest.raises(DataflowError, match='overlaps processed'):
        canonical(value)


def test_gap_and_runtime_replay_metadata_are_closed_and_only_original_material_is_rooted():
    gap = dict(stream=edge(), downstream_boundary='4' * 64, coverage=coverage(),
               recovery=dict(kind='material', materials=[material(row_start=1)]))
    value = canonical(boundary(gaps=[gap]))
    roots = contract.local_boundary_roots(value, bounds=BOUNDS)
    assert [asdict(item) for item in roots] == [ref()]
    gap['coverage']['through_route'] = 1
    with pytest.raises(DataflowError):
        canonical(boundary(gaps=[gap]))
    gap['coverage'] = coverage()
    gap['recovery']['materials'][0]['peer'] = {'schema': 'demiflow.peer.v2'}
    with pytest.raises(DataflowError, match='peer'):
        canonical(boundary(gaps=[gap]))


def test_typed_roots_do_not_follow_arbitrary_source_offset_dicts_or_strings():
    item = input_(source(), covered=dict(kind='source', through=1, complete=[]))
    item['cursor']['offset']['business'] = ref('not-an-edge')
    item['cursor']['offset']['encoded'] = json.dumps(ref('not-an-edge-2'))
    item['cursor']['lease_ref'] = ref('lease')
    item['cursor']['pending_refs'] = [ref('pending')]
    roots = contract.local_boundary_roots(canonical(boundary(inputs=[item], state_ids=['kernel'])), bounds=BOUNDS)
    assert {item.digest for item in roots} == {ref('lease')['digest'], ref('pending')['digest']}
    item['cursor']['offset']['runtime'] = {'schema': 'demiflow.peer.v2'}
    with pytest.raises(DataflowError, match='live peer'):
        canonical(boundary(inputs=[item], state_ids=['kernel']))


def test_replay_source_and_initial_state_roots_are_explicit_not_capability_grants():
    start, end = cursor(), cursor()
    start['next_sequence'] = 0
    start['offset'] = {'ordinal': 0}
    end['lease_ref'] = ref('lease')
    replay = dict(kind='replay', sealed_ref=ref('sealed'), occurrences=['kernel'],
                  sources=[dict(source_id='c' * 64, split_id='d' * 64, source_version='e' * 64,
                                start_cursor=start, end_cursor=end)], initial_states={'kernel': ref('state')})
    gap = dict(stream=edge(), downstream_boundary='4' * 64, coverage=coverage(), recovery=replay)
    result = canonical(boundary(gaps=[gap]))
    assert {item.digest for item in contract.local_boundary_roots(result, bounds=BOUNDS)} == {
        ref('sealed')['digest'], ref('state')['digest'], ref('lease')['digest']}
    # Whether the sealed code actually proves exact replay belongs to 13.
    replay['exact'] = True
    with pytest.raises(DataflowError, match='fields'):
        canonical(boundary(gaps=[gap]))


def test_same_physical_material_cannot_change_content_identity():
    first = input_(source(), covered=dict(kind='source', through=1, complete=[]))
    first['cursor']['lease_ref'] = ref()
    changed = ref()
    changed['digest'] = '9' * 64
    first['cursor']['pending_refs'] = [changed]
    with pytest.raises(DataflowError, match='conflicting content'):
        contract.local_boundary_roots(canonical(boundary(inputs=[first], state_ids=['kernel'])), bounds=BOUNDS)


def test_capture_digest_uses_frozen_logical_ranges_and_state_not_later_material_location():
    item = input_(source(), covered=dict(kind='source', through=4, complete=[]))
    out = zero_output(item)
    out.update(end_output=4, rows=4, data_ref=ref('old-location'))
    out['output_id'] = contract.checkpoint_output_id(out, work_id=WORK, bounds=BOUNDS)
    args = dict(cut_id=CUT, work_id=WORK, plan_revision=2, inputs=[item], outputs=[out], pending_inputs=[],
                state_digests={'kernel': hashlib.sha256(b'state-at-four').hexdigest()}, bounds=BOUNDS)
    original = contract.local_boundary_digest(**args)
    out['data_ref'] = ref('new-location')
    assert contract.local_boundary_digest(**args) == original
    out.pop('data_ref')  # The capture precedes persistence; no fake ArtifactRef.
    assert contract.local_boundary_digest(**args) == original
    args['state_digests']['kernel'] = hashlib.sha256(b'state-at-six').hexdigest()
    assert contract.local_boundary_digest(**args) != original
    args['state_digests']['kernel'] = hashlib.sha256(b'state-at-four').hexdigest()
    item['coverage']['through'] = 6
    assert contract.local_boundary_digest(**args) != original


def test_capture_digest_accepts_pending_logical_ranges_before_their_material_exists():
    item = input_()
    pending = {key: deepcopy(item[key]) for key in ('input_id', 'port', 'stream', 'coverage')}
    args = dict(cut_id=CUT, work_id=WORK, plan_revision=2, inputs=[], outputs=[], pending_inputs=[pending],
                state_digests={}, bounds=BOUNDS)
    before = contract.local_boundary_digest(**args)
    pending['materials'] = [material(row_start=1)]
    assert contract.local_boundary_digest(**args) == before


@pytest.mark.parametrize('change', [
    lambda value: value.update(peer={}),
    lambda value: value.update(plan_revision=True),
    lambda value: value.update(schema='old'),
    lambda value: value.update(work_id='wrong'),
    lambda value: value.update(state_ids=['same', 'same']),
])
def test_boundary_rejects_unknown_fields_or_invalid_identity(change):
    value = boundary()
    change(value)
    with pytest.raises(DataflowError):
        canonical(value)


def test_budget_canonical_and_duplicate_json_guards():
    item = input_(source(), covered=dict(kind='source', through=0, complete=[[2, 3], [1, 2]]))
    value = boundary(inputs=[item], state_ids=['kernel'])
    with pytest.raises(DataflowError, match='canonical'):
        contract.decode_local_boundary(value, bounds=BOUNDS)
    raw = contract.encode_local_boundary(value, bounds=BOUNDS)
    assert json.loads(raw)['inputs'][0]['coverage']['complete'] == [[1, 3]]
    with pytest.raises(DataflowError) as failed:
        contract.decode_local_boundary(raw, bounds=make_bounds(max_control_bytes=len(raw)-1))
    assert failed.value.code == 'BUDGET_EXCEEDED'
    with pytest.raises(DataflowError) as failed:
        contract.encode_local_boundary(value, bounds=make_bounds(max_pending_events=1))
    assert failed.value.code == 'BUDGET_EXCEEDED'
    duplicated = raw.replace(b'"plan_revision":2', b'"plan_revision":2,"plan_revision":2')
    with pytest.raises(DataflowError):
        contract.decode_local_boundary(duplicated, bounds=BOUNDS)
    with pytest.raises(DataflowError):
        contract.decode_local_boundary(b'[' * 40 + b']' * 40, bounds=BOUNDS)
    cyclic = boundary()
    cyclic['inputs'].append(cyclic)
    with pytest.raises(DataflowError, match='cyclic'):
        canonical(cyclic)


def storage_binding():
    unit = contract.checkpoint_logical_unit_id(plan_revision=0, stage_id='stage-1', partition_id='partition-1')
    return dict(schema='demiflow.checkpoint_storage.v1', run_id='run', action_id='action-1', attempt=1, fence='fence',
                cut_id=CUT, plan_id='a' * 64, plan_revision=0, physical_digest='5' * 64, reserved_bytes=1024,
                logical_units=[dict(unit_id=unit, stage_id='stage-1', partition_id='partition-1')])


def test_ordinary_cut_purpose_does_not_mint_a_planned_reservation():
    original = storage_binding()
    ordinary = {**original, 'schema': 'demiflow.checkpoint_storage.v2', 'reserved_bytes': None}
    frozen = contract.decode_checkpoint_storage_binding(ordinary, bounds=BOUNDS)
    assert frozen['reserved_bytes'] is None
    assert frozen['logical_units'][0]['unit_id'] == original['logical_units'][0]['unit_id']
    assert contract.decode_checkpoint_storage_binding(original, bounds=BOUNDS)['reserved_bytes'] == 1024
    for invalid in (
        {**original, 'reserved_bytes': None},
        {**ordinary, 'reserved_bytes': 0},
        {**ordinary, 'reserved_bytes': 1024},
        {**ordinary, 'reserved_bytes': False},
        {**ordinary, 'logical_units': []},
        {**ordinary, 'authorization': True},
        {**ordinary, 'schema': 'demiflow.checkpoint_storage.v3'},
    ):
        with pytest.raises(DataflowError):
            contract.decode_checkpoint_storage_binding(invalid, bounds=BOUNDS)


def capture_binding(*, inline=False):
    root = storage_binding()
    done = completion()
    frame = json.loads(encode_wire(done, type_name='WorkCompletion', bounds=BOUNDS))
    result = dict(schema='demiflow.checkpoint_capture.v1',
                  cut_key=contract.checkpoint_storage_key(root['action_id'], CUT), cut_id=CUT,
                  unit_id=root['logical_units'][0]['unit_id'], plan_revision=0, role='business',
                  request_digest='6' * 64, works=[], completed=[], gap=None)
    if inline:
        result['completed'] = [dict(work_id=done.work_id, completion=dict(kind='inline',
            digest=contract.checkpoint_completion_digest(done, bounds=BOUNDS), value=frame))]
    else:
        result['works'] = [dict(work_id=done.work_id, work_digest='7' * 64, allocation_id=done.allocation_id,
                               boot_id=done.boot_id, assignment_epoch=done.assignment_epoch, allocation_scope_id=None)]
    return result


def test_cut_and_capture_keys_are_original_unit_derived_and_registration_is_immutable():
    root = storage_binding()
    key = contract.checkpoint_storage_key('action-1', CUT)
    assert key == identity(['checkpoint-storage-v1', 'action-1', CUT])
    unit = root['logical_units'][0]
    expected = identity(['checkpoint-capture-v1', key, unit['unit_id']])
    assert contract.checkpoint_capture_key(key, plan_revision=0, stage_id='stage-1', partition_id='partition-1') == expected
    assert contract.checkpoint_closed_key('action-1', CUT) == identity(['checkpoint-storage-closed-v1', 'action-1', CUT])
    frozen = contract.decode_checkpoint_storage_binding(root, bounds=BOUNDS)
    root['logical_units'][0]['stage_id'] = 'changed'
    assert frozen['logical_units'][0]['stage_id'] == 'stage-1'
    with pytest.raises(DataflowError, match='logical unit'):
        contract.decode_checkpoint_storage_binding(root, bounds=BOUNDS)
    with pytest.raises(DataflowError):
        contract.checkpoint_capture_key(key, plan_revision=True, stage_id='stage-1', partition_id='partition-1')


def test_memory_completion_registration_uses_original_inline_wire_without_material_io(monkeypatch):
    value = capture_binding(inline=True)
    # None of this API has or accesses a store; arbitrary open attempts fail.
    monkeypatch.setattr('builtins.open', lambda *args, **kwargs: pytest.fail('registration attempted file I/O'))
    result = contract.decode_checkpoint_capture_binding(value, bounds=BOUNDS)
    assert result['completed'][0]['completion']['kind'] == 'inline'
    assert result['completed'][0]['completion']['value']['type'] == 'WorkCompletion'
    assert 'ref' not in result['completed'][0]['completion']


@pytest.mark.parametrize('field', ['digest', 'work_id', 'unit_id', 'plan_revision', 'wire'])
def test_inline_completed_identity_cannot_be_relabelled(field):
    value = capture_binding(inline=True)
    if field == 'digest':
        value['completed'][0]['completion']['digest'] = '8' * 64
    elif field == 'work_id':
        value['completed'][0]['work_id'] = '8' * 64
    elif field == 'unit_id':
        value['unit_id'] = '8' * 64
    elif field == 'plan_revision':
        value['plan_revision'] = 3
    else:
        value['completed'][0]['completion']['value']['payload']['claim'] = 'trusted'
    with pytest.raises(DataflowError):
        contract.decode_checkpoint_capture_binding(value, bounds=BOUNDS)


def test_material_only_registration_has_one_original_work_and_a_separate_stable_key():
    value = capture_binding()
    value['role'] = 'material_only'
    value['gap'] = dict(edge_id='edge', producer_partition='upstream', target_partition='partition-1',
                        route_epoch=1, downstream_boundary='9' * 64, start_range=coverage())
    result = contract.decode_checkpoint_capture_binding(value, bounds=BOUNDS)
    work = value['works'][0]
    args = dict(plan_revision=0, stage_id='stage-1', partition_id='partition-1',
                **{key: item for key, item in value['gap'].items() if key != 'start_range'},
                **{key: work[key] for key in ('work_id', 'allocation_id', 'boot_id', 'assignment_epoch')})
    first = contract.checkpoint_gap_capture_key(value['cut_key'], **args)
    assert first == contract.checkpoint_gap_capture_key(value['cut_key'], **args)
    args['assignment_epoch'] += 1
    assert first != contract.checkpoint_gap_capture_key(value['cut_key'], **args)
    value['works'].clear()
    assert len(result['works']) == 1
    with pytest.raises(DataflowError, match='exactly one'):
        contract.decode_checkpoint_capture_binding(value, bounds=BOUNDS)


def test_capture_registration_does_not_mix_live_completed_or_business_gap_roles():
    value = capture_binding()
    value['completed'] = capture_binding(inline=True)['completed']
    with pytest.raises(DataflowError, match='active and completed'):
        contract.decode_checkpoint_capture_binding(value, bounds=BOUNDS)
    value = capture_binding()
    value['gap'] = {}
    with pytest.raises(DataflowError, match='business capture'):
        contract.decode_checkpoint_capture_binding(value, bounds=BOUNDS)


def test_source_version_derives_only_from_original_sealed_source_facts():
    snapshot = SourceSnapshot('c' * 64, 'items', {'version': 'fixed'}, True, 'seek', None)
    assert contract.checkpoint_source_version(snapshot) == identity([
        'checkpoint-source-version-v1', snapshot.source_id, snapshot.kind, {'version': 'fixed'}, None])


def test_durable_completed_member_keeps_the_original_completion_media():
    from demiflow.execution.contracts.dataflow import WORK_COMPLETION_MEDIA
    value = capture_binding(inline=True)
    proof = dict(kind='artifact', ref={**ref('completion'), 'media_type': WORK_COMPLETION_MEDIA})
    value['completed'][0]['completion'] = proof
    assert contract.decode_checkpoint_capture_binding(value, bounds=BOUNDS)['completed'][0]['completion']['kind'] == 'artifact'
    proof['ref']['media_type'] = 'application/json'
    with pytest.raises(DataflowError, match='WorkCompletion media'):
        contract.decode_checkpoint_capture_binding(value, bounds=BOUNDS)


def prefix(*, inputs=(), outputs=(), positions=()):
    return dict(inputs=list(inputs), outputs=list(outputs), output_positions=list(positions))


def test_v2_prefix_is_explicit_closed_and_part_of_boundary_digest():
    item = input_(covered=dict(kind='edge', through_route=3, blocks=[]))
    old = dict(stream=edge(), through_route=3, rows=2)
    cert = prefix(inputs=[old])
    value = boundary(schema=contract.LOCAL_BOUNDARY_SCHEMA_V2, prefix=cert, inputs=[item], state_ids=['kernel'])
    parsed = contract.decode_local_boundary(canonical(value), bounds=BOUNDS)
    assert parsed['prefix']['inputs'][0]['rows'] == 2  # Sparse [0,2], not three rows.
    args = dict(cut_id=CUT, work_id=WORK, plan_revision=2, inputs=[item], outputs=[], pending_inputs=[],
                state_digests={'kernel': '9' * 64}, bounds=BOUNDS)
    legacy = contract.local_boundary_digest(**args)
    assert contract.local_boundary_digest(**args, prefix=cert) != legacy
    assert contract.local_boundary_digest(**args, prefix=None) == legacy
    bad = deepcopy(value); bad['prefix']['inputs'][0]['through_route'] = 4
    with pytest.raises(DataflowError, match='explicit confirmed prefix'):
        contract.encode_local_boundary(bad, bounds=BOUNDS)
    bad = deepcopy(value); bad['schema'] = contract.LOCAL_BOUNDARY_SCHEMA
    with pytest.raises(DataflowError, match='unexpected or missing'):
        contract.encode_local_boundary(bad, bounds=BOUNDS)
    assert contract.local_boundary_roots(canonical(value), bounds=BOUNDS) == ()


def test_v2_output_window_continues_prior_position_including_zero_new_rows():
    item = input_(covered=dict(kind='edge', through_route=3, blocks=[]))
    output = zero_output(item)
    output.update(start_output=5, end_output=5)
    output['output_id'] = contract.checkpoint_output_id(output, work_id=WORK, bounds=BOUNDS)
    cert = prefix(inputs=[dict(stream=edge(), through_route=3, rows=2)],
        positions=[dict(occurrence_id='filter', partition_id='downstream', output_port='main', end_output=5)])
    value = boundary(schema=contract.LOCAL_BOUNDARY_SCHEMA_V2, prefix=cert, inputs=[item],
                     outputs=[output], state_ids=['kernel'])
    value = canonical(value)
    logical = deepcopy(value['outputs']); logical[0].pop('data_ref')
    frontier = dict(schema=contract.LOGICAL_FRONTIER_SCHEMA_V2, work_id=WORK, outputs=logical, prefix=value['prefix'])
    frozen = contract.decode_logical_output_frontier(frontier, bounds=BOUNDS)
    assert frozen['outputs'][0]['start_output'] == 5
    bad = deepcopy(frontier); bad['prefix']['output_positions'][0]['end_output'] = 4
    with pytest.raises(DataflowError, match='confirmed original position'):
        contract.decode_logical_output_frontier(bad, bounds=BOUNDS)
    bad = deepcopy(frontier); bad.pop('schema')
    with pytest.raises(DataflowError, match='unexpected or missing'):
        contract.decode_logical_output_frontier(bad, bounds=BOUNDS)


def test_v2_prefix_cannot_overlap_new_output_block_or_claim_non_edge_source():
    cert = prefix(outputs=[dict(stream=edge(), through_route=3, rows=2)])
    assert contract.decode_checkpoint_prefix(cert, bounds=BOUNDS)['outputs'][0]['rows'] == 2
    cert['outputs'][0]['stream'] = source()
    with pytest.raises(DataflowError, match='previously confirmed routed'):
        contract.decode_checkpoint_prefix(cert, bounds=BOUNDS)


def test_constructed_multi_stream_frontier_normalizes_without_accepting_old_unordered_wire():
    from demiflow.execution.contracts.dataflow import thaw_json
    first = input_(source(), covered=dict(kind='source', through=2, complete=[]), states=())
    second = input_({**source(), 'split_id': '2' * 64},
                    covered=dict(kind='source', through=2, complete=[]), states=())
    output = zero_output(first)
    output.pop('data_ref')
    output.update(rows=2, end_output=2)
    output['input_slices'].append(dict(input_id=second['input_id'], coverage=second['coverage']))
    output['input_slices'].sort(key=lambda value: value['input_id'], reverse=True)
    output['blocks'] = [dict(stream={**edge(), 'producer_partition': 'downstream', 'target_partition': target},
        block=block(delivery_id=identity(target), first_route_sequence=index, last_route_sequence=index,
                    row_count=1, rows=[[0, 1]])) for index, target in enumerate(('target-a', 'target-b'))]
    output['blocks'].sort(key=lambda value: contract.checkpoint_stream_id(value['stream']), reverse=True)
    output['output_id'] = contract.checkpoint_output_id(output, work_id=WORK, bounds=BOUNDS)
    value = dict(work_id=WORK, outputs=[output])
    with pytest.raises(DataflowError, match='canonical'):
        contract.decode_logical_output_frontier(value, bounds=BOUNDS)
    constructed = contract.normalize_logical_output_frontier(value, bounds=BOUNDS)
    assert constructed['outputs'][0]['output_id'] == output['output_id']
    assert contract.decode_logical_output_frontier(thaw_json(constructed), bounds=BOUNDS) == constructed
    assert value['outputs'][0] == output  # The restored original input was not mutated.
    changed = deepcopy(value); changed['outputs'][0]['output_id'] = '0' * 64
    with pytest.raises(DataflowError, match='identity'):
        contract.normalize_logical_output_frontier(changed, bounds=BOUNDS)
