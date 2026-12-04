"""Fixtures call the current bounded writer, codec and authenticated combiner."""
from dataclasses import replace
from types import SimpleNamespace

from demiflow.execution.contracts.dataflow import PartitionWork
from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
from demiflow.execution.contracts.record_codec import encode_frame
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
from demiflow.execution.outputs.manifests import build_work_manifest, MANIFEST_MEDIA
from demiflow.execution.outputs.combine import combine_prepared_sinks
from demiflow.execution.storage.record_schema import RecordSchemas


def whole_work(action_id, *, partition='p0', stage='stage-0', revision=0, splits=()):
    return PartitionWork('demiflow.partition_work.v1',
        compute_whole_work_id(action_id, revision, stage, partition), stage, partition, tuple(splits), ())


def write_records(records, *, action_id, sink_id, work, store, bounds,
                  columns=None, schema=None, non_mapping=False):
    """No alternate serialization: original frames, forests and closed v4 envelope."""
    schema_ref = RecordSchemas(store=store, bounds=bounds).put(schema)
    services = SimpleNamespace(store=store, bounds=bounds, check_stop=lambda: None)
    blocks = TerminalBlocks(services, work.partition_id, partitioned=False, reconcile_tail=True)
    try:
        for record in records:
            if schema_ref is not None:
                record = replace(record, schema_ref=schema_ref)
            blocks.append(record, encode_frame(record, bounds))
        value = build_work_manifest(action_id=action_id, sink_id=sink_id, work=work,
            partitions=blocks.manifest_partitions(), columns=columns,
            schema_ref=schema_ref, non_mapping_values=non_mapping, bounds=bounds)
        raw = document(value, bounds.max_control_bytes)
        return store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
    finally:
        blocks.close()


def write_rows(values, *, action_id, sink_id, work, store, bounds, schema=None):
    from collections.abc import Mapping
    from test_runtime_v3_d import make_record
    values = list(values)
    non_mapping = any(not isinstance(value, Mapping) for value in values)
    columns = None if non_mapping else (schema.names if schema is not None else
        next((sorted(value) for value in values if isinstance(value, Mapping)), None))
    return write_records((make_record(i, value, bounds) for i, value in enumerate(values)),
        action_id=action_id, sink_id=sink_id, work=work, store=store, bounds=bounds,
        columns=columns, schema=schema, non_mapping=non_mapping)


def combine(refs, works, *, sink_id, store, bounds, previous=None):
    return combine_prepared_sinks(tuple(refs), sink_id=sink_id, store=store, bounds=bounds,
        expected_work={work.work_id: work for work in works}, confirmed_prefix=previous)


def read_rows(manifest, *, store, bounds):
    from demiflow.execution.outputs.replay import PublishedRecordReader
    from demiflow.execution.contracts.record_codec import decode_document
    from demiflow.execution.storage.streams import materialize_row
    reader = PublishedRecordReader({'manifest': manifest}, store=store, bounds=bounds)
    values = []
    try:
        while True:
            try:
                raw, record_id, sequence, _ = reader.pop()
            except StopIteration:
                return values
            record = decode_document(raw, record_id=record_id, sequence=sequence, bounds=bounds)
            values.append(materialize_row(record, store=store, bounds=bounds))
    finally:
        reader.close()


def checkpoint_fixture(run, action, *, with_sources=False, seal=True):
    """Real driver root, original sealed plan, work and completion evidence."""
    from test_runtime_v3_d import make_bounds
    from test_work_completion_contract import make_graph, make_physical
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.storage.staging import DriverArtifactPort
    from demiflow.execution.seal.plan import seal_dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    bounds = make_bounds()
    store = RunArtifactStore(root=run.directory / '.dataflow-store', store_id='test',
        journal=DriverArtifactPort(action, bounds=bounds), bounds=bounds)
    graph = make_graph(action.action_id)
    physical = make_physical(action.action_id, graph, store, with_sources=with_sources)
    if with_sources:
        from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
        source_id = graph.nodes[0].occurrence_id
        physical = replace(physical,
            sources=tuple(replace(source, source_id=source_id) for source in physical.sources),
            splits=tuple(replace(split, source_id=source_id) for split in physical.splits))
        physical = replace(physical, plan_id=compute_physical_digest(physical))
    if seal:
        seal_dataflow(action, graph, physical, store=store)
    works = sealed_whole_works(action.action_id, physical)
    coordinator = DataflowCheckpointCoordinator(action, physical, store=store)
    return SimpleNamespace(run=run, ctx=run, action=action, store=store, graph=graph,
                           physical=physical, works=works, coord=coordinator)


def sealed_whole_works(action_id, physical):
    """Derive whole work from the original stage and per-source split table."""
    by_source = {}
    for split in physical.splits:
        by_source.setdefault(split.source_id, []).append(split)
    return [whole_work(action_id, partition=partition, stage=stage.stage_id,
                      revision=physical.plan_revision,
                      splits=tuple(split.split_id for source in stage.occurrences
                                   for index, split in enumerate(by_source.get(source, ()))
                                   if stage.partitions[index % len(stage.partitions)] == partition))
            for stage in physical.stages for partition in stage.partitions]


def begin(env, *, final=False, works=None):
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id
    works = env.works if works is None else works
    return env.coord.begin(final=final,
        participants=tuple(compute_participant_id(work.stage_id, work.partition_id) for work in works),
        work_specs={w.work_id: w for w in works},
        work_assignments={w.work_id: ('allocation-' + w.partition_id, 'boot', 3) for w in works},
        completed_work={}, chunk_frontiers={}, handoff_completions={})


def completed_output(env, work, rows, *, sources=()):
    from test_work_completion_contract import completion
    from demiflow.execution.contracts.dataflow import WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id, encode_wire
    output = write_rows(rows, action_id=env.action.action_id, sink_id='out', work=work,
                        store=env.store, bounds=env.physical.bounds)
    value = completion(run_id=env.run.ref.run_id, action_id=env.action.action_id,
        attempt=env.run.attempt, fence=env.run.fence, plan_id=env.physical.plan_id,
        plan_revision=env.physical.plan_revision, stage_id=work.stage_id, partition_id=work.partition_id,
        work_id=work.work_id, participant_id=compute_participant_id(work.stage_id, work.partition_id),
        allocation_id='allocation-' + work.partition_id, boot_id='boot', assignment_epoch=3,
        sources=tuple(sources), sinks={'out': output})
    raw = encode_wire(value, type_name='WorkCompletion', bounds=env.physical.bounds)
    ref = env.store.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
    assert env.store.retain_closure(ref, owner='original-producer-' + work.work_id).present is True
    return output, ref
