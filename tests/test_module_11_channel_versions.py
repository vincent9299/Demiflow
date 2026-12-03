"""New distribution evidence is explicit; old media never inherit new proof."""
from copy import deepcopy
from dataclasses import asdict, replace
import json

import pytest

from demiflow.execution.contracts.dataflow import CutRequest, Distribution
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.record_codec import STATE_MEDIA_TYPE
from demiflow.execution.exchange import dataflow_channels as channels
from test_runtime_v3_artifact_accounting import store_fixture
from test_whole_channel_completion import _channel, _services, _physical, _completion, _frontier, _cut, _put, _read


def test_current_snapshot_requires_exact_distribution_and_original_digest(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        distribution = Distribution('demiflow.distribution.v1', 'single', ('c',))
        spec = replace(_channel('outgoing', 'p', 'c'), distribution=distribution)
        state = channels.open_channels((spec,), services=_services(store))
        cut = CutRequest(identity('original-cut'), 1, 1, spec.route_epoch, ('participant',), False)
        refs = channels.snapshot_channels(state, cut=cut, store=store)
        ref = refs[spec.channel_id]
        assert ref.media_type == channels.CHANNEL_STATE_MEDIA_V6
        saved = json.loads(_read(store, ref))
        assert saved['distribution']['partitions'] == ['c']
        assert channels.restore_channels((spec,), refs, services=_services(store)).spec(spec.channel_id) == spec
        changed = deepcopy(saved)
        changed['distribution']['order'] = 'source_partition'
        with pytest.raises(DataflowError, match='distribution'):
            channels.restore_channels((spec,), {spec.channel_id: _put(store, changed, ref.media_type)}, services=_services(store))
        del changed['distribution']
        with pytest.raises(DataflowError):
            channels.channel_material_refs(changed, media_type=ref.media_type)
        with pytest.raises(DataflowError):
            channels.channel_material_refs(saved, media_type=STATE_MEDIA_TYPE)
        with pytest.raises(DataflowError):
            channels.restore_channels((spec,), {spec.channel_id: replace(ref, digest='0' * 64)}, services=_services(store))


def test_current_natural_completion_nullable_ranges_do_not_grant_exact_proof(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        spec = _channel('outgoing', 'p1', 'p2')
        physical = _physical(store, (), spec)
        state = channels.open_channels((spec,), services=_services(store))
        work = _completion(physical, {})
        refs = channels.snapshot_channels(state, cut=None, store=store, work_id=work.work_id,
                                          frontier=_frontier(emitted=(spec.edge_id,)))
        assert refs[spec.channel_id].media_type == channels.CHANNEL_COMPLETION_MEDIA_V4
        completion = _completion(physical, refs)
        docs = channels.read_completion_frontiers(completion, physical=physical, store=store, bounds=store._bounds)
        doc = docs[spec.channel_id]
        assert doc['exact_coverage'] is None and not channels.completion_has_exact_coverage(doc)
        wrapped = channels.bind_completion_channels(completion, cut=_cut(completion), physical=physical,
                                                    store=store, bounds=store._bounds)
        assert wrapped[spec.channel_id].media_type == channels.CHANNEL_STATE_MEDIA_V6
        channels.restore_channels((spec,), wrapped, services=_services(store))
        # Construct the actual previous closed v2 grammar, without new fields.
        legacy = deepcopy(doc)
        legacy['schema'] = 'demiflow.channel_completion.v2'
        legacy.pop('exact_coverage')
        legacy['channel_state']['schema'] = 'demiflow.channel_state.v3'
        legacy['channel_state'].pop('distribution')
        prior = _completion(physical, {spec.channel_id: _put(store, legacy, channels.CHANNEL_COMPLETION_MEDIA)})
        assert channels.read_completion_frontiers(prior, physical=physical, store=store, bounds=store._bounds)[spec.channel_id] == legacy
        prior_bound = channels.bind_completion_channels(prior, cut=_cut(prior), physical=physical, store=store, bounds=store._bounds)
        assert prior_bound[spec.channel_id].media_type == channels.CHANNEL_STATE_MEDIA_V4
        with pytest.raises(DataflowError):
            channels.channel_material_refs(doc, media_type=channels.CHANNEL_COMPLETION_MEDIA)


def test_distribution_boundary_artifact_remains_in_channel_material_closure(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        boundary = _put(store, {'original': 'range-boundaries'}, 'application/json')
        distribution = Distribution('demiflow.distribution.v1', 'range', ('c',), ('key',), boundaries_ref=boundary)
        spec = replace(_channel('ranged', 'p', 'c'), distribution=distribution)
        state = channels.open_channels((spec,), services=_services(store))
        cut = CutRequest(identity('range-cut'), 1, 1, spec.route_epoch, ('participant',), False)
        ref = channels.snapshot_channels(state, cut=cut, store=store)[spec.channel_id]
        saved = json.loads(_read(store, ref))
        assert channels.channel_material_refs(saved, media_type=ref.media_type) == (boundary,)


@pytest.mark.parametrize('change', [None, 'foreign-target', 'missing-stream', 'changed-route', 'peer', 'overlap'])
def test_current_exact_ranges_validate_content_under_the_correct_media(tmp_path, change):
    from test_completion_exact_coverage import _fixture
    with store_fixture(tmp_path) as (_, store, _):
        physical, completed, refs, exact = _fixture(store)
        original = {key: _read(store, ref) for key, ref in refs.items()}
        doc = json.loads(original['outgoing'])
        assert refs['outgoing'].media_type == channels.CHANNEL_COMPLETION_MEDIA_V4
        values = doc['exact_coverage']['outputs']
        if change is not None:
            if change == 'foreign-target': values[0]['stream']['target_partition'] = 'stranger'
            elif change == 'missing-stream': values.clear()
            elif change == 'changed-route': values[0]['stream']['route_epoch'] += 1
            elif change == 'peer': values[0]['peer'] = {}
            else: values[0]['coverage']['blocks'] *= 2
            bad = _put(store, doc, refs['outgoing'].media_type)
            altered = {**completed.channels, 'outgoing': dict(kind='whole_frontier', state_ref=asdict(bad))}
            with pytest.raises(DataflowError):
                channels.read_completion_frontiers(replace(completed, channels=altered),
                    physical=physical, store=store, bounds=store._bounds)
            return
        docs = channels.read_completion_frontiers(completed, physical=physical, store=store, bounds=store._bounds)
        assert docs['outgoing']['exact_coverage']['outputs'] == exact['outputs']
        bound = channels.bind_completion_channels(completed, cut=_cut(completed), physical=physical,
                                                  store=store, bounds=store._bounds)
        channels.restore_channels(physical.exchanges, bound, services=_services(store))
        assert all(ref.media_type == channels.CHANNEL_STATE_MEDIA_V6 for ref in bound.values())
        assert original == {key: _read(store, ref) for key, ref in refs.items()}


def test_current_completion_reuses_only_the_original_confirmed_prefix():
    from demiflow.execution.contracts.dataflow import ArtifactRef, thaw_json
    from demiflow.execution.exchange.boundary_proof import prove_local_boundaries
    from test_d14_boundary_proof import fixture, completed_producer, prove, advance_candidate, evidence
    first = fixture()
    completed = completed_producer(first)
    prior = prove(first)
    second = advance_candidate(first, prior, sequence=2, finish_input=True)
    store, bounds = first[1], first[0]
    spec, = first[3].exchanges
    ref = ArtifactRef(**dict(completed.channels[spec.channel_id]['state_ref']))
    doc = json.loads(_read(store, ref))
    prefix = thaw_json(prior.next_prefixes[completed.work_id])
    prefix['output_positions'] = []
    doc['exact_coverage']['prefix'] = prefix
    doc['exact_coverage']['outputs'][0]['coverage'] = dict(kind='edge', through_route=2, blocks=[])
    saved = _put(store, doc, ref.media_type)
    completed = replace(completed, channels={spec.channel_id: dict(kind='whole_frontier', state_ref=asdict(saved))})
    consumer = second[-2]['c'].work_id
    proof = prove_local_boundaries({consumer: second[-1][consumer]}, cut=second[4], physical=second[3], graph=second[2],
        store=store, bounds=bounds, delivery_evidence={consumer: evidence(second[-1], second[4], second[2], bounds)[consumer]},
        terminal_evidence={}, completed_evidence={completed.work_id: completed}, prior_proof=prior)
    assert proof.next_prefixes[consumer]['inputs'][0]['rows'] == 2
