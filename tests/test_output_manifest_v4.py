"""12 owns closed work/output metadata; source/output cardinalities are distinct."""
import copy
import json
from dataclasses import asdict, replace

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, DrainedDomainOutput
from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire_document
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.outputs.manifests import (
    build_work_manifest, validate_work_manifest, validate_combined_manifest,
    validate_publication, COMBINED_SCHEMA, PUBLICATION_SCHEMA, MANIFEST_MEDIA,
)
from test_chunk_contract import chunk, work
from test_runtime_v3_x import make_bounds


def ref(size=0):
    return ArtifactRef('f' * 64, size, 'run', 'f' * 64, 'application/x-demiflow-records-v3')


def manifest(w=None):
    w = work() if w is None else w
    return build_work_manifest(action_id='action-1', sink_id='sink', work=w,
        partitions=[dict(partition_id='partition-1', rows=0, bytes=0, data_ref=asdict(ref()))],
        columns=None, schema_ref=None, non_mapping_values=False, bounds=make_bounds())


def drained(**changes):
    c = chunk()
    values = dict(schema='demiflow.drained_domain_output.v1', cut_id='cut-1',
        domain_id=c.domain_id, sink_id='sink', start_cursors={'a' * 64: c.start_cursor},
        end_cursors={'a' * 64: c.end_cursor}, data_ref=ref(), row_count=0,
        encoded_bytes=0, completion='prefix')
    return DrainedDomainOutput(**dict(values, **changes))


@pytest.mark.parametrize('w', [work(), replace(work(), chunk=None)])
def test_empty_output_still_carries_work_identity_and_real_root(w):
    value = manifest(w)
    assert value['rows'] == value['bytes'] == 0
    assert value['work_id'] == w.work_id
    assert value['partitions'][0]['data_ref'] == asdict(ref())
    assert value['partitions'][0]['block_partition'] is None
    assert value['chunk'] == (None if w.chunk is None else
        dict(domain_id=w.chunk.domain_id, split_ordinal=0, chunk_ordinal=0))
    assert 'input_ref' not in json.dumps(value)


@pytest.mark.parametrize('mutation', [
    lambda m: m.update(schema='demiflow.dataflow_sink_manifest.v3'),
    lambda m: m.update(action_id='other'), lambda m: m.update(work_id='a' * 64),
    lambda m: m.update(stage_id='other'), lambda m: m.update(partition_id='other'),
    lambda m: m['chunk'].update(chunk_ordinal=1),
    lambda m: m['chunk'].update(input_ref=asdict(ref())),
    lambda m: m.update(rows=True), lambda m: m.update(non_mapping_values=1),
    lambda m: m.update(rows=1), lambda m: m.update(scalar=0),
    lambda m: m.pop('schema_ref'), lambda m: m.update(partitions=[]),
    lambda m: m['partitions'][0].update(grant=True),
    lambda m: m['partitions'][0]['data_ref'].update(owner='fake'),
])
def test_new_work_rejects_legacy_identity_drift_open_fields_and_missing_empty_output(mutation):
    value = manifest()
    mutation(value)
    with pytest.raises(DataflowError):
        validate_work_manifest(value, action_id='action-1', sink_id='sink',
                               expected_work=work(), bounds=make_bounds())


def combined(kind='delta'):
    part = dict(manifest()['partitions'][0], frontier=dict(work_id=work().work_id,
                stage_id=work().stage_id, chunk=manifest()['chunk']))
    return dict(schema=COMBINED_SCHEMA, kind=kind, action_id='action-1', sink_id='sink',
        partitions=[part], total_rows=0, total_bytes=0, columns=None, schema_ref=None,
        non_mapping_values=False, delta_ref=None if kind == 'delta' else
        asdict(replace(ref(128), media_type=MANIFEST_MEDIA)), final=False)


def test_cumulative_and_delta_have_distinct_closed_authority():
    for kind in ('delta', 'cumulative'):
        value = combined(kind)
        validate_combined_manifest(value, action_id='action-1', sink_id='sink', bounds=make_bounds())
        for field, bad in [('final', 1), ('kind', 'history'), ('total_rows', 2**63)]:
            with pytest.raises(DataflowError):
                validate_combined_manifest(dict(value, **{field: bad}), action_id='action-1',
                                          sink_id='sink', bounds=make_bounds())
    for changed in (dict(combined(), final=True), dict(combined(), delta_ref=asdict(ref())),
                    dict(combined('cumulative'), delta_ref=None)):
        with pytest.raises(DataflowError):
            validate_combined_manifest(changed, action_id='action-1', sink_id='sink', bounds=make_bounds())
    value = dict(schema=PUBLICATION_SCHEMA, sink_id='sink', commit_id='commit-1',
                 manifest=combined('cumulative'))
    validate_publication(value, action_id='action-1', sink_id='sink', bounds=make_bounds())
    value['manifest']['commit_id'] = 'another-authority'
    with pytest.raises(DataflowError):
        validate_publication(value, action_id='action-1', sink_id='sink', bounds=make_bounds())


def test_drained_range_detaches_containers_and_allows_filter_expansion_or_early_stop():
    starts = {'a' * 64: chunk().start_cursor}
    value = drained(start_cursors=starts)
    starts.clear()
    assert len(value.start_cursors) == 1
    with pytest.raises(TypeError):
        value.start_cursors['a' * 64] = chunk().end_cursor
    # Source range is two rows; all may be filtered or expanded. DTO construction
    # carries facts, while the coordinator authenticates take/EOF/actual roots.
    for output in (0, 1, 8):
        assert drained(row_count=output).row_count == output
    assert drained(end_cursors=dict(value.start_cursors), completion='terminal_satisfied')


@pytest.mark.parametrize('change', [dict(row_count=True), dict(encoded_bytes=2**63),
    dict(completion='succeeded'), dict(start_cursors={}),
    dict(end_cursors={'b' * 64: chunk().end_cursor}),
    dict(end_cursors={'a' * 64: replace(chunk().end_cursor, split_id='c' * 64)}),
    dict(start_cursors={'a' * 64: chunk(2).start_cursor}), dict(data_ref={})])
def test_drained_binding_rejects_invented_or_backward_cursor_shape(change):
    with pytest.raises(DataflowError):
        drained(**change)


def test_drained_wire_is_only_v6_and_rechecks_full_nested_binding():
    value = drained()
    raw = encode_wire(value, type_name='DrainedDomainOutput', bounds=make_bounds())
    document = json.loads(raw)
    assert document['schema'] == 'demiflow.runtime_wire.v6'
    assert decode_wire_document(document, type_name='DrainedDomainOutput', bounds=make_bounds()) == value
    for version in (3, 4, 5):
        changed = dict(document, schema=f'demiflow.runtime_wire.v{version}')
        with pytest.raises(DataflowError, match='wire schema'):
            decode_wire_document(changed, type_name='DrainedDomainOutput', bounds=make_bounds())
    for bad in (True, 2**63):
        changed = copy.deepcopy(document)
        changed['payload']['end_cursors']['a' * 64]['next_sequence'] = bad
        with pytest.raises(DataflowError):
            decode_wire_document(changed, type_name='DrainedDomainOutput', bounds=make_bounds())
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        encode_wire(value, type_name='DrainedDomainOutput', bounds=make_bounds(max_control_bytes=len(raw)-1))
