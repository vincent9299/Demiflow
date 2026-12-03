"""Known old producer slots are roots; business scalar dictionaries are not."""
from dataclasses import asdict, replace

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.errors import UnprovenGC
from demiflow.execution.contracts.record_schema import SCHEMA_MEDIA_TYPE
from demiflow.execution.outputs.manifests import legacy_output_material_refs
from test_module_12_followthrough import bounds


def original(kind):
    body = ArtifactRef('a' * 64, 32, 'store', 'a' * 64, 'application/x-demiflow-records-v1')
    schema = ArtifactRef('b' * 64, 32, 'store', 'b' * 64, SCHEMA_MEDIA_TYPE)
    business = ArtifactRef('c' * 64, 32, 'store', 'c' * 64, 'application/json')
    # The historical scalar producer could return arbitrary aggregate values.
    scalar = {'business_ref': asdict(business), 'uri': '/not-an-engine-root'}
    part = dict(partition_id='part', rows=1, bytes=32, data_ref=asdict(body))
    work = dict(schema='demiflow.dataflow_sink_manifest.v3', sink_id='sink',
        partition_id='part', rows=1, bytes=32, columns=['value'], schema_ref=asdict(schema), scalar=scalar)
    media = 'application/x-demiflow-sink-manifest-v3'
    if kind == 'flat':
        work['data_ref'] = part['data_ref']
        value = work
    elif kind == 'partitioned':
        work['partitions'] = [part]
        value = work
    else:
        combined = dict(schema='demiflow.dataflow_sink_combined.v3', sink_id='sink',
            partitions=[{**part, 'scalar': scalar}], total_rows=1, total_bytes=32,
            columns=['value'], schema_ref=asdict(schema))
        value = combined
        if kind == 'publication':
            media = 'application/x-demiflow-sink-publication-v3'
            value = dict(schema='demiflow.dataflow_sink_publication.v3', sink_id='sink',
                         commit_id='original-commit', manifest=combined)
    return value, media, body, schema, business


@pytest.mark.parametrize('kind', ['flat', 'partitioned', 'combined', 'publication'])
def test_only_old_original_material_slots_are_projected(kind):
    value, media, body, schema, business = original(kind)
    assert legacy_output_material_refs(value, media_type=media, bounds=bounds()) == (body, schema)
    assert business not in legacy_output_material_refs(value, media_type=media, bounds=bounds())


@pytest.mark.parametrize('changed', ['unknown_field', 'new_schema', 'changed_totals', 'foreign_wrapper', 'root_bound'])
def test_unknown_or_malformed_old_carriers_cannot_enable_complete_gc(changed):
    value, media, body, schema, _ = original('publication')
    limit = bounds()
    if changed == 'unknown_field':
        value['manifest']['extra'] = asdict(body)
    elif changed == 'new_schema':
        value['manifest']['schema'] = 'demiflow.dataflow_sink_combined.v99'
    elif changed == 'changed_totals':
        value['manifest']['total_rows'] = 2
    elif changed == 'foreign_wrapper':
        value['sink_id'] = 'another-sink'
    else:
        limit = replace(limit, max_nodes=1)
    with pytest.raises(UnprovenGC):
        legacy_output_material_refs(value, media_type=media, bounds=limit)
