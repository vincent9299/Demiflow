"""Project typed channel refs authenticated by the last ACK's saved boundaries."""
from types import MappingProxyType

from demiflow.execution.contracts.dataflow import ArtifactRef, PartitionWork
from demiflow.execution.contracts.dataflow_errors import DataflowError
from .recovery_members import Workspace


def project(owner, image, work, *, bounds, deadline):
    """Keep original typed delivery carriers; never manufacture input payloads."""
    from demiflow.execution.exchange.dataflow_channels import validate_whole_input_refs
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id
    if image is None or image is not owner._last_image or type(work) is not PartitionWork or work.chunk is not None:
        raise DataflowError('FENCED', 'Parked inputs require the exact whole-work ACK')
    workspace = Workspace(owner, bounds, deadline, image, work)
    workspace.remaining()
    inputs = tuple(spec for spec in owner._physical.exchanges if work.partition_id in spec.consumer_partitions)
    stages = {stage.stage_id: stage for stage in owner._physical.stages}
    if work.stage_id not in stages or work.partition_id not in stages[work.stage_id].partitions:
        raise DataflowError('FENCED', 'Parked input targets a different sealed partition')
    if not any(spec.mode == 'durable_incremental' for spec in inputs):
        return MappingProxyType({})
    original = next((c for c in image.contributions if c.work_id == work.work_id), None)
    if original is not None:
        members = owner.recovery_members(image, bounds=bounds, deadline=deadline)
        member = next((m for m in members if m['work'].work_id == work.work_id), None)
        if member is None or member['work'] != work:
            raise DataflowError('FENCED', 'Parked work differs from its original saved member')
        facts = validate_whole_input_refs(work, physical=owner._physical, store=owner._store,
            bounds=workspace.remaining(members))
        from demiflow.execution.exchange.local_capture import read_saved_boundary
        boundary, _ = read_saved_boundary(original, work=work,
            graph=owner._boundary_graph(retained=(facts, members)), physical=owner._physical,
            store=owner._store, bounds=workspace.remaining(facts, members))
        owner._validate_whole_input_boundary(work, boundary)
        mapping = {}
        for spec, ref, complete, _ in facts:
            if not complete:
                mapping.setdefault(spec.channel_id, []).append(ref)
        return MappingProxyType({key:tuple(refs) for key, refs in mapping.items()})
    mapping = {}
    for spec in inputs:
        if spec.mode != 'durable_incremental':
            continue
        producer_ids = {compute_participant_id(stage.stage_id, partition)
                        for stage in owner._physical.stages for partition in stage.partitions
                        if partition in spec.producer_partitions}
        refs = []
        for value in image.contributions:
            if value.participant_id not in producer_ids:
                continue
            encoded = value.channels.get(spec.channel_id)
            if encoded is None:
                continue
            ref = encoded if type(encoded) is ArtifactRef else ArtifactRef(**dict(encoded))
            if ref not in image.material_roots:
                raise DataflowError('FENCED', 'Parked channel is absent from its authenticated ACK roots')
            if ref not in refs:
                refs.append(ref)
            workspace.remaining(mapping, refs)
        if refs:
            mapping[spec.channel_id] = tuple(refs)
    # These exact references and their saved sender boundaries already passed
    # the original ACK proof. 11 validates their delivery metadata when binding
    # the current work. Do not require a new finite seal or assemble payloads
    # here: fixed finite input may arrive independently after this ACK.
    workspace.remaining(mapping)
    return MappingProxyType({spec.channel_id: mapping[spec.channel_id] for spec in inputs
                             if spec.mode == 'durable_incremental' and spec.channel_id in mapping})
