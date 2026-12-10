"""Original typed recovery roots protect partial and prior confirmed output."""
from dataclasses import asdict, replace
import hashlib
import json

import pytest

from demiflow.execution.contracts import dataflow as d, dataflow_codec as wire
from demiflow.execution.contracts import chunk_checkpoint as cuts, terminal_prefix as terminal
from demiflow.execution.contracts.local_boundary import LOCAL_BOUNDARY_MEDIA_V3
from test_runtime_v3_c import bounds


def ref(name, media='application/octet-stream'):
    digest = hashlib.sha256(name.encode()).hexdigest()
    return d.ArtifactRef(digest,20,'run',digest,media)


def image(*, end=3, legacy=False):
    start = d.SourceCursor('b'*64,{'index':0},0,False,None,())
    stop = replace(start,offset={'index':5},next_sequence=5)
    chunk = d.WorkChunk('demiflow.work_chunk.v1','a'*64,0,0,ref('input'),start,stop,5,20,False)
    key = wire.compute_chunk_work_id('action',1,'stage','partition',chunk.domain_id,0,0)
    work = d.PartitionWork('demiflow.partition_work.v1',key,'stage','partition',(start.split_id,),(chunk.input_ref,),chunk)
    frontier = d.ChunkFrontier('demiflow.chunk_frontier.v1',chunk.domain_id,0,1,(stop,),(),{},False,
        building_chunks=(),head_output_rows=0,released_position=(0,0),retained_deliveries={})
    completion = ref('completion',d.WORK_COMPLETION_MEDIA)
    cut = d.CutRequest(schema=cuts.CUT_SCHEMA,cut_id='9'*64,sequence=1,plan_revision=1,route_epoch=0,
        final=False,participants=(cuts.participant(work),),work_specs={key:work},
        work_assignments={key:('allocation','boot',1)},chunk_frontiers={chunk.domain_id:frontier},
        handoff_completions={key:completion})
    manifest = ref('current','application/x-demiflow-sink-manifest-v3')
    prior = ref('prior','application/x-demiflow-sink-manifest-v3')
    consumption = dict(schema=terminal.CONSUMPTION_SCHEMA,action_id='action',plan_id='c'*64,plan_revision=1,
        cut_id='9'*64,domain_id=chunk.domain_id,sink_id='sink',terminal_id='take',action_kind='take',
        limit=end,accepted_rows=end,satisfied=True,ranges=[dict(work_id=key,split_ordinal=0,chunk_ordinal=0,
        last_in_split=False,start=1,end=end,total_rows=5,data_ref=asdict(manifest))])
    prefix = terminal.qualify_terminal_prefix(consumption,prior_ack=dict(commit_id='d'*64,cut_id='8'*64,sequence=0),
        confirmed_work={key:asdict(prior)},bounds=bounds())
    output = d.DrainedDomainOutput('demiflow.drained_domain_output.v1' if legacy else 'demiflow.drained_domain_output.v2',
        '9'*64,chunk.domain_id,'sink',{start.split_id:start},{stop.split_id:stop},
        ref('drained','application/x-demiflow-sink-manifest-v4'),end-1,20,'terminal_satisfied',
        terminal_prefix=None if legacy else prefix)
    boundary = ref('boundary',LOCAL_BOUNDARY_MEDIA_V3)
    contribution = d.CutContribution(schema=cuts.CONTRIBUTION_SCHEMA,cut_id='9'*64,participant_id=cuts.participant(work),
        boot_id='boot',sources=(stop,),operator_states={},channels={},buffers=(),effects=(),sinks={},final=False,
        work_id=key,allocation_id='allocation',assignment_epoch=1,chunk=chunk,completion_ref=completion,local_boundary_ref=boundary)
    roots = (chunk.input_ref,boundary,manifest,prior,output.data_ref)
    return d.RecoveryImage(schema=cuts.IMAGE_SCHEMA,commit_id='e'*64,cut=cut,contributions=(contribution,),
        confirmed_sinks={},source_vector=(stop,),completed_work={},chunk_frontiers=cut.chunk_frontiers,
        resume_work_ids=(),material_roots=roots,evidence_refs=(completion,),drained_outputs=(output,)), prior


def test_partial_consumption_survives_typed_and_pure_cold_decode_with_prior_roots():
    value, prior = image()
    raw = wire.encode_wire(value,type_name='RecoveryImage',bounds=bounds())
    decoded = wire.decode_wire(raw,type_name='RecoveryImage',bounds=bounds())
    assert decoded == value
    roots,evidence = wire.recovery_image_roots(decoded,bounds=bounds())
    assert prior in roots and evidence == value.evidence_refs
    assert cuts.consumed_work_ids(value.cut,value.drained_outputs,value.evidence_refs) == frozenset()
    for missing in (prior,next(iter(value.cut.work_specs.values())).chunk.input_ref):
        with pytest.raises(d.DataflowError,match='missing required'):
            replace(value,material_roots=tuple(r for r in value.material_roots if r != missing))
        document = json.loads(raw)
        document['payload']['material_roots'] = [r for r in document['payload']['material_roots'] if r['digest'] != missing.digest]
        with pytest.raises(d.DataflowError,match='missing required'):
            wire.decode_wire_document(document,type_name='RecoveryImage',bounds=bounds())


def test_only_all_terminal_sinks_fully_covering_same_work_allow_input_release():
    full,_ = image(end=5)
    work = next(iter(full.cut.work_specs.values()))
    assert cuts.consumed_work_ids(full.cut,full.drained_outputs,full.evidence_refs) == {work.work_id}
    partial,_ = image()
    mixed = (full.drained_outputs[0],replace(partial.drained_outputs[0],sink_id='other',
        terminal_prefix=dict(partial.drained_outputs[0].terminal_prefix,sink_id='other')))
    assert cuts.consumed_work_ids(full.cut,mixed,full.evidence_refs) == frozenset()


def test_legacy_terminal_output_is_readable_without_becoming_resume_authority():
    value,_ = image(legacy=True)
    # Real historical v1 grammar already allowed releasing completed input and
    # boundary roots. Reading confirmed output must not require recreating them.
    old_roots = (value.drained_outputs[0].data_ref,)
    value = replace(value,material_roots=old_roots)
    decoded = wire.decode_wire(wire.encode_wire(value,type_name='RecoveryImage',bounds=bounds()),type_name='RecoveryImage',bounds=bounds())
    assert decoded.drained_outputs[0].data_ref == value.drained_outputs[0].data_ref
    assert wire.recovery_image_roots(decoded,bounds=bounds())[0] == old_roots
    assert cuts.consumed_work_ids(decoded.cut,decoded.drained_outputs,decoded.evidence_refs) == frozenset()
    with pytest.raises(d.DataflowError,match='ACK-qualified'):
        terminal.require_terminal_prefix_recovery(decoded.drained_outputs[0],bounds=bounds())
    output = replace(decoded.drained_outputs[0],completion='prefix')
    assert terminal.require_terminal_prefix_recovery(output,bounds=bounds()) is None
