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
                if len(refs) >= len(spec.producer_partitions):
                    raise DataflowError('FENCED', 'Parked input exceeds its original producer image membership')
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


def output_frontiers(owner, pending):
    """Read inactive whole producers from the same already authenticated ACK.

    These are historical output ranges, never fresh capture/EOI authority.
    Current participants must supply their own current captured frontier.
    """
    from demiflow.execution.exchange.local_capture import read_saved_boundary
    from demiflow.execution.exchange.boundary_proof import project_output_frontier
    import time
    selected = [value for value in pending.inherited if value.completion_ref is None]
    if not selected:
        return MappingProxyType({})
    image = owner._last_image
    if image is None or any(value not in image.contributions for value in selected):
        raise DataflowError('FENCED', 'Parked frontier lost its original ACK contribution')
    deadline = time.monotonic() + owner._physical.bounds.timeout_ms / 1000
    members = owner.recovery_members(image, bounds=owner._physical.bounds, deadline=deadline)
    works = {member['work'].work_id: member['work'] for member in members}
    workspace = Workspace(owner, owner._physical.bounds, deadline, pending.request, image, members)
    result = {}
    for contribution in selected:
        work = works.get(contribution.work_id)
        if work is None or work.chunk is not None or work.work_id in pending.request.work_specs:
            raise DataflowError('FENCED', 'Parked frontier differs from its inactive original work')
        boundary, _ = read_saved_boundary(contribution, work=work,
            graph=owner._boundary_graph(retained=(members, result)), physical=owner._physical,
            store=owner._store, bounds=workspace.remaining(result))
        frontier = project_output_frontier(boundary, bounds=workspace.remaining(result, boundary))
        result[work.work_id] = MappingProxyType(dict(work=work, output_frontier=frontier))
        workspace.remaining(result)
    return MappingProxyType(result)


def unstarted_partitions(owner, pending):
    """Prove zero execution from the fixed v3 residency and its original ACK.

    Absence of a capture/event is never sufficient. The exact residency was
    built from current assignments plus every inherited contribution; only its
    never-visited sealed partitions have the initial zero output boundary.
    """
    from .residency import WORK_SCHEMA, validate_work_residency, member_partitions
    residency = pending.residency
    if not isinstance(residency, dict) or residency.get('schema') != WORK_SCHEMA:
        return frozenset()
    validate_work_residency(owner._physical, pending.request, residency,
                            confirmed_image=owner._last_image)
    visited = member_partitions(owner._physical, residency, 'visited')
    active = member_partitions(owner._physical, residency, 'active')
    return frozenset(p for stage in owner._physical.stages for p in stage.partitions
                     if p not in visited and p not in active)


def unstarted_output_frontiers(owner, pending):
    """Project initial zero ranges, with no work/worker/completion admission."""
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
    from demiflow.execution.contracts.local_boundary import (
        checkpoint_output_id, normalize_logical_output_frontier)
    import time
    candidates = unstarted_partitions(owner, pending)
    if not candidates:
        return MappingProxyType({})
    bounds = owner._physical.bounds
    workspace = Workspace(owner, bounds, time.monotonic() + bounds.timeout_ms / 1000,
                          pending.request, pending.residency, candidates)
    graph = owner._boundary_graph(retained=(pending.request, pending.residency, candidates))
    active = {work.partition_id for work in pending.request.work_specs.values()}
    result = {}
    for stage in owner._physical.stages:
        for partition in stage.partitions:
            if partition not in candidates:
                continue
            edges = [edge for edge in graph.edges if any(
                spec.edge_id == edge.edge_id and spec.mode == 'durable_incremental'
                and partition in spec.producer_partitions and active.intersection(spec.consumer_partitions)
                for spec in owner._physical.exchanges)]
            if not edges:
                continue
            work_id = compute_whole_work_id(graph.action_id, owner._physical.plan_revision,
                                            stage.stage_id, partition)
            outputs = []
            for occurrence, port in sorted({(edge.producer, edge.output_port) for edge in edges}):
                output = dict(occurrence_id=occurrence, partition_id=partition, output_port=port,
                              start_output=0, end_output=0, rows=0, input_slices=[], blocks=[])
                output['output_id'] = checkpoint_output_id(output, work_id=work_id,
                    bounds=workspace.remaining(result, outputs))
                outputs.append(output)
            frontier = normalize_logical_output_frontier(dict(work_id=work_id, outputs=outputs),
                bounds=workspace.remaining(result, outputs))
            result[work_id] = MappingProxyType(dict(partition_id=partition, output_frontier=frontier))
            workspace.remaining(result)
    return MappingProxyType(result)
