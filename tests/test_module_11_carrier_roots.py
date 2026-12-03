"""Typed material tracing never promotes business lookalikes to artifact roots."""
from copy import deepcopy
from dataclasses import asdict, replace
import hashlib
import json

import pytest

from demiflow.execution.contracts.dataflow import ProducerCompletion
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identity
from demiflow.execution.contracts.record_codec import SEGMENT_MEDIA_TYPE, SEAL_MEDIA_TYPE
from demiflow.execution.exchange import dataflow_channels as channels
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_x import make_record, make_ref_record
from test_whole_channel_completion import _channel, _put, _read


def publish(store, *records):
    spec = _channel('original', 'p', 'c')
    encoded = tuple(channels.encode_record(record, bounds=store._bounds) for record in records)
    ref = channels.publish_segment(encoded, spec=spec, store=store, operation_id=identity('original-segment'))
    return json.loads(_read(store, ref)), ref


def rehash(value):
    value['content_digest'] = hashlib.sha256(document(value['records'])).hexdigest()
    value['segment_id'] = identity(['dataflow-segment-v3', value['channel_id'], value['route_epoch'],
        value['producer_partitions'], value['sequence_start'], value['sequence_end'], value['content_digest']])


def test_segment_projects_declared_dependencies_and_ignores_business_lookalikes(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        real = _put(store, {'original': 'material'}, 'application/json')
        unrelated = _put(store, {'ordinary': 'business value'}, 'application/json')
        inline = replace(make_record({'looks_like_ref': asdict(unrelated)}), material_refs=(real,))
        external_payload = make_ref_record({'payload': 'actual original bytes'}, store, sequence=1)
        value, _ = publish(store, inline, external_payload)
        assert channels.channel_material_refs(value, media_type=SEGMENT_MEDIA_TYPE, bounds=store._bounds) == (
            real, external_payload.payload_ref)
        with pytest.raises(DataflowError, match='original bounds'):
            channels.channel_material_refs(value, media_type=SEGMENT_MEDIA_TYPE)


@pytest.mark.parametrize('change', ['count', 'sequence', 'producer', 'digest', 'extra', 'second-body'])
def test_rehashed_false_segment_metadata_is_rejected(tmp_path, change):
    with store_fixture(tmp_path) as (_, store, _):
        value, ref = publish(store, make_record({'first': 1}), make_record({'second': 2}, sequence=1))
        value = deepcopy(value)
        if change == 'count': value['count'] += 1
        elif change == 'sequence': value['records'][1]['sequence'] = 0
        elif change == 'producer': value['producer_partitions'] *= 2
        elif change == 'digest': value['content_digest'] = '0' * 64
        elif change == 'extra': value['records'][0]['unproved_authority'] = asdict(ref)
        else: value['records'][0]['ref'] = asdict(ref)
        if change != 'digest': rehash(value)
        with pytest.raises(DataflowError):
            channels.channel_material_refs(value, media_type=SEGMENT_MEDIA_TYPE, bounds=store._bounds)


def test_oversized_base64_description_is_rejected_before_decode(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, _):
        value, _ = publish(store, make_record({'first': 1}))
        value['records'][0]['encoded_bytes'] = 2**63 - 1
        rehash(value)
        monkeypatch.setattr(channels.base64, 'b64decode', lambda *a, **k: pytest.fail('decoded before budget admission'))
        with pytest.raises(DataflowError) as failure:
            channels.channel_material_refs(value, media_type=SEGMENT_MEDIA_TYPE, bounds=store._bounds)
        assert failure.value.code == 'BUDGET_EXCEEDED'


def test_explicit_legacy_provenance_is_preserved_without_scanning_business_strings(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        ref = _put(store, {'history': 'original declared provenance'}, 'application/json')
        row = make_record({'ordinary_string': json.dumps(asdict(ref))},
                          source_position={'queue_delivery_ref': json.dumps(asdict(ref))})
        value, _ = publish(store, row)
        assert channels.channel_material_refs(value, media_type=SEGMENT_MEDIA_TYPE, bounds=store._bounds) == (ref,)
        value, _ = publish(store, make_record({'ordinary_string': json.dumps(asdict(ref))}))
        assert channels.channel_material_refs(value, media_type=SEGMENT_MEDIA_TYPE, bounds=store._bounds) == ()


def test_seal_projects_only_complete_ordered_successful_members(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        _, first = publish(store, make_record({'one': 1}))
        _, second = publish(store, make_record({'two': 2}))
        members = (ProducerCompletion('p', 2, 'succeeded', 0, first),
                   ProducerCompletion('q', 2, 'succeeded', 0, second))
        ref = channels.seal_scope('original-scope', members, store=store)
        value = json.loads(_read(store, ref))
        assert channels.channel_material_refs(value, media_type=SEAL_MEDIA_TYPE, bounds=store._bounds) == (first, second)
        for change in ('order', 'duplicate', 'generation', 'status'):
            bad = deepcopy(value)
            if change == 'order': bad['producers'].reverse()
            elif change == 'duplicate': bad['membership'][1] = 'p'
            elif change == 'generation': bad['producers'][0]['generation'] += 1
            else: bad['producers'][0]['status'] = 'failed'
            with pytest.raises(DataflowError):
                channels.channel_material_refs(bad, media_type=SEAL_MEDIA_TYPE, bounds=store._bounds)
