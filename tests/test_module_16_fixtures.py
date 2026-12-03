"""Original pure fixtures copied from shared suites; no runtime/test import hooks.

M16 owns this copy so actual-owner validation does not import retired runtime
APIs through unrelated test modules. Original factory values are unchanged.
"""
from copy import deepcopy
from dataclasses import replace
import json
from demiflow.execution.contracts.dataflow import (ArtifactRef, SourceCursor, WorkChunk,
    ChunkPolicy, ChunkFrontier, PartitionWork, WorkCompletion, CutRequest,
    CutContribution, RecoveryImage, StageSpec, ExchangeSpec, WorkerEvent, Bounds)
from demiflow.execution.contracts.dataflow_codec import (compute_chunk_work_id,
    compute_whole_work_id, compute_participant_id, encode_wire)
from demiflow.execution.contracts.chunk_checkpoint import CUT_SCHEMA, CONTRIBUTION_SCHEMA, IMAGE_SCHEMA, participant
from demiflow.execution.contracts.local_boundary import LOCAL_BOUNDARY_MEDIA_V2
from demiflow.execution.contracts import local_boundary as contract
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.resources.contracts import ResourceProfile
from test_runtime_v3_c import make, bounds

# Original test_runtime_v3_x pure factories.
def make_bounds(**overrides):
    values = dict(max_nodes=1024, max_edges=16, max_partitions=8, max_depth=32,
                  max_control_bytes=1 << 20, max_row_bytes=1 << 20, max_batch_bytes=1 << 20,
                  max_resident_bytes=1 << 20, max_spill_bytes=1 << 20, max_state_bytes=1 << 20,
                  max_pending_events=256, max_open_files=64, max_output_rows=1 << 20,
                  timeout_ms=60000)
    values.update(overrides)
    return Bounds(**values)

BOUNDS = make_bounds()
WORK, CUT = 'a'*64, 'b'*64

# Original test_work_completion_contract pure factories.
def completion(**changes):
    values = dict(schema='demiflow.work_completion.v1', run_id='run', action_id='action-1',
                  attempt=1, fence='fence', plan_id='a' * 64, plan_revision=0,
                  stage_id='stage-1', partition_id='partition-1', allocation_id='allocation',
                  boot_id='boot', assignment_epoch=3, sources=(), operator_states={},
                  channels={}, buffers=(), effects=(), sinks={}, completion_reason='source_exhausted',
                  work_id=compute_whole_work_id('action-1', 0, 'stage-1', 'partition-1'),
                  participant_id=compute_participant_id('stage-1', 'partition-1'))
    values.update(changes)
    return WorkCompletion(**values)

def cut_for(value):
    work = PartitionWork('demiflow.partition_work.v1', value.work_id, value.stage_id,
                         value.partition_id, (), ())
    return CutRequest('d' * 64, 1, 0, 0, (value.participant_id,), True,
        schema='demiflow.dataflow_cut_request.v4', work_specs={work.work_id: work},
        work_assignments={work.work_id: (value.allocation_id, value.boot_id, value.assignment_epoch)},
        chunk_frontiers={}, handoff_completions={})


# Original test_chunk_contract pure factories.
def chunk(ordinal=0, **changes):
    start = SourceCursor('b' * 64, {'index': ordinal * 2}, ordinal * 2, False, None, ())
    values = dict(schema='demiflow.work_chunk.v1', domain_id='a' * 64,
                  split_ordinal=0, chunk_ordinal=ordinal,
                  input_ref=ArtifactRef('c' * 64, 20, 'run', 'c' * 64, 'application/octet-stream'),
                  start_cursor=start, end_cursor=replace(start, offset={'index': ordinal * 2 + 2},
                                                        next_sequence=ordinal * 2 + 2),
                  row_count=2, encoded_bytes=20, last_in_split=False)
    return WorkChunk(**dict(values, **changes))

def work(value=None):
    value = chunk() if value is None else value
    return PartitionWork('demiflow.partition_work.v1', compute_chunk_work_id(
        'action-1', 0, 'stage-1', 'partition-1', value.domain_id,
        value.split_ordinal, value.chunk_ordinal), 'stage-1', 'partition-1',
        (value.start_cursor.split_id,), (value.input_ref,), value)

def done(value=None, **changes):
    w = work(value)
    return completion(**dict(dict(work_id=w.work_id, chunk=w.chunk,
        participant_id=compute_participant_id(w.stage_id, w.partition_id, work_id=w.work_id),
        completion_reason='chunk_exhausted', channels={'output': dict(kind='chunk_output',
        root_ref=w.chunk.input_ref, rows=1, encoded_bytes=10, domain_id=w.chunk.domain_id,
        split_ordinal=w.chunk.split_ordinal, chunk_ordinal=w.chunk.chunk_ordinal)}), **changes))

def frontier(**changes):
    values = dict(schema='demiflow.chunk_frontier.v1', domain_id='a' * 64,
        next_split_ordinal=0, next_chunk_ordinal=0, source_cursors=(chunk().end_cursor,),
        ready_work=(), completed={}, finished=False, building_chunks=(),
        head_output_rows=0, released_position=(0, 0), retained_deliveries={})
    return ChunkFrontier(**dict(values, **changes))

def policy(**changes):
    values = dict(schema='demiflow.chunk-policy.v1', domain_id='a' * 64,
        occurrences=('d' * 64,), source_split_ids=('b' * 64,), max_rows=2,
        max_input_bytes=1024, max_pending_chunks=4, handoff_mode='memory_incremental',
        max_chunk_resident_bytes=4096, max_chunk_spill_bytes=0,
        max_chunk_metadata_bytes=2048, source_cursor_metadata_bytes=1024,
        source_record_metadata_bytes=1024)
    return ChunkPolicy(**dict(values, **changes))


# Original test_chunk_cut_contract pure factories.
def cut(*works, **changes):
    values = dict(schema=CUT_SCHEMA, cut_id='d' * 64, sequence=1,
        plan_revision=0, route_epoch=0, final=False,
        participants=tuple(participant(item) for item in works),
        work_specs={item.work_id: item for item in works},
        work_assignments={item.work_id: ('allocation', 'boot', index + 1)
                          for index, item in enumerate(works)},
        chunk_frontiers={}, handoff_completions={})
    return CutRequest(**dict(values, **changes))

def image():
    original = work()
    f = frontier()
    request = cut(original, chunk_frontiers={f.domain_id: f})
    ref = ArtifactRef('e' * 64, 10, 'run', 'e' * 64, LOCAL_BOUNDARY_MEDIA_V2)
    value = CutContribution(cut_id=request.cut_id, participant_id=participant(original),
        boot_id='boot', sources=(original.chunk.start_cursor,), operator_states={},
        channels={}, buffers=(), effects=(), sinks={}, final=False,
        schema=CONTRIBUTION_SCHEMA, work_id=original.work_id, allocation_id='allocation',
        assignment_epoch=1, chunk=original.chunk, completion_ref=None, local_boundary_ref=ref)
    return RecoveryImage(commit_id='f' * 64, cut=request, contributions=(value,),
        confirmed_sinks={}, source_vector=(original.chunk.start_cursor,), schema=IMAGE_SCHEMA,
        completed_work={}, chunk_frontiers=request.chunk_frontiers,
        resume_work_ids=(original.work_id,), material_roots=(original.chunk.input_ref, ref),
        evidence_refs=(), drained_outputs=())


# Original test_chunk_physical_candidate pure factories.
def stage(name, source, *, memory=1024, replicas=1, isolation=None):
    return StageSpec(name, (source,), tuple(f'{name}-{index}' for index in range(replicas)),
        ResourceProfile({'cpu_millis': 100, 'memory_bytes': memory}, requirements=isolation),
        replicas, replicas, replicas, memory, 0, 0, ())

def physical_edge(first, second, **changes):
    values = dict(channel_id='channel', edge_id='e'*64, producer_partitions=first.partitions,
        consumer_partitions=second.partitions, mode='memory_incremental', routing='forward',
        keys=(), scope_id=None, route_epoch=0, credit_rows=1, credit_bytes=1024,
        storage_bytes=0, read_domain='run', reason='original')
    return ExchangeSpec(**dict(values, **changes))


# Original test_chunk_assignment pure factories.
def assignment():
    first = stage('source', 'd' * 64)
    second = stage('map', 'e' * 64)
    p = policy(occurrences=('d' * 64, 'e' * 64))
    boundary = physical_edge(first, second, chunk_domain_id=p.domain_id)
    value = make('WorkerAssignment', schema='demiflow.dataflow_assignment.v9',
        stages=(first,), outputs=(boundary,), chunk_policies={p.domain_id: p}, bounds=bounds(),
        track_input_progress=True, capture_cohort=('source-0',),
        diagnostics=(('callback_timing', .5),), diagnostic_buffer_bytes=65536)
    return value, p


# Original test_local_boundary_contract pure factories.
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

def zero_output(item):
    value = dict(output_id='0' * 64, occurrence_id='filter', partition_id='downstream', output_port='main',
                 start_output=0, end_output=0, rows=0, data_ref=None,
                 input_slices=[dict(input_id=item['input_id'], coverage=deepcopy(item['coverage']))], blocks=[])
    value['output_id'] = contract.checkpoint_output_id(value, work_id=WORK, bounds=BOUNDS)
    return value


# Original test_chunk_control pure factories.
def wire(value, bounds=None):
    return json.loads(encode_wire(value, type_name=type(value).__name__, bounds=bounds or make_bounds()))

def event(kind='chunk_ready', *, value=None, ref=None):
    value = chunk() if value is None else value
    complete = done()
    payload = None if ref is not None else {
        'chunk_wire' if kind == 'chunk_ready' else 'completion_wire': wire(value)}
    return WorkerEvent('demiflow.dataflow_event.v5', kind, 'd'*64,
        complete.run_id, complete.attempt, complete.fence, complete.allocation_id,
        complete.boot_id, complete.plan_revision, 'scope', 1, ref, payload,
        complete.work_id, complete.assignment_epoch)


# Original test_worker_frontier_materials pure factories.
def worker_frontier():
    return dict(schema='demiflow.worker-frontier.v5', nodes=['node'], splits=[], inputs=[],
        finished_ports=[], closed_inputs=[], closed_outputs=[], durable_deliveries={}, emitted_eoi=[],
        metrics={'node': {'rows_input': 1, 'rows_output': 1}}, event_sequence=0,
        consumed_deliveries={}, memory_frontiers={}, transport_tails={}, finite_reads={})
