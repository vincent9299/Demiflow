"""Fit inputs implementation."""
from __future__ import annotations

from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.control_memory import owned_control_memory
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import decode_metadata
from demiflow.execution.outputs.manifests import PUBLICATION_MEDIA, validate_publication
from demiflow.execution.outputs.sinks import publication_blocks
from demiflow.execution.storage.reading import read_sealed_chunks


def publish_training_input(occurrence, proof, *, action, image, services, check_stop):
    if image is None or occurrence not in image.confirmed_sinks:
        raise ValueError("Training input requires a confirmed row publication")
    ref = image.confirmed_sinks[occurrence]
    bounds = services.bounds
    held = owned_control_memory((image, proof), maximum=bounds.max_resident_bytes, unique=True)
    if held + 2 * ref.size_bytes + 2 * min(ref.size_bytes, bounds.max_row_bytes) + 512 > bounds.max_resident_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Training publication exceeds its original read workspace')
    raw = bytearray()
    chunks = read_sealed_chunks(services.store, ref, media_type=PUBLICATION_MEDIA,
                               max_bytes=bounds.max_control_bytes)
    try:
        for chunk in chunks:
            raw.extend(chunk)
    finally:
        chunks.close()
    chunk = None
    try:
        publication = decode_metadata(raw, bounds, retained=held)
    except ValueError as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'Training publication is not a valid metadata document') from exc
    del raw
    validate_publication(publication, action_id=action.action_id, sink_id=occurrence, bounds=bounds)
    return _publish_manifest(occurrence, proof, publication['manifest'], action=action,
        services=services, check_stop=check_stop)


def publish_independent_training_input(execution, occurrence, proof):
    """Publish one completed row dependency through its original Lance scope.

    Read immutable final heads only for this input's row ancestors. They need
    no matching version or capture time. Their existing material roots remain
    held; neither P nor another consumer's retention is released here.
    """
    from .operator_workspace import OperatorVerificationWorkspace
    from .operator_publication import validate_final_inputs, terminal_heads
    from ..outputs.combine import combine_prepared_sinks
    from ..contracts.dataflow import ArtifactRef
    graph, ledger = execution._graph, execution._operator_checkpoint
    node = next((node for node in graph.nodes if node.occurrence_id == occurrence), None)
    if node is None or node.kind != 'terminal' or node.kernel.kind != 'fixed_dataset':
        raise DataflowError('FENCED', 'Training input is not its original fixed dataset terminal')
    ancestors, pending = {occurrence}, [occurrence]
    while pending:
        consumer = pending.pop()
        for edge in graph.edges:
            if edge.consumer == consumer and edge.producer not in ancestors:
                ancestors.add(edge.producer)
                pending.append(edge.producer)
    size = execution._physical.operator_checkpoint['driver_workspace_bytes']
    hold = execution._control_residency.acquire(size, lane='operation')
    if hold is None:
        raise DataflowError('CAPACITY_PENDING', 'Training input awaits its original publication workspace', retryable=True)
    try:
        with OperatorVerificationWorkspace(capacity=size, bounds=execution._bounds,
                deadline=execution._fit.deadline).scope() as memory:
            heads = ledger.final_heads(occurrences=ancestors, workspace=memory)
            if heads is None:
                raise DataflowError('CAPACITY_PENDING', 'Training input awaits its original final row versions', retryable=True)
            with memory.holding(heads):
                validate_final_inputs(heads, graph=graph, bounds=execution._bounds, partial=True)
                selected = terminal_heads(heads, graph=graph, sink_id=occurrence)
                works = {head['candidate']['origin']['work_id']: execution._works[head['candidate']['origin']['work_id']]
                         for head in selected}
                refs = tuple(ArtifactRef(**head['state_refs']['terminal']) for head in selected)
                manifest = combine_prepared_sinks(refs, sink_id=occurrence, store=execution._store,
                    bounds=execution._bounds, expected_work=works, confirmed_prefix=None)
                with memory.holding(manifest):
                    return _publish_manifest(occurrence, proof, manifest, action=execution._action,
                        services=execution._services, check_stop=execution._check_stop)
    finally:
        hold.release()


def _publish_manifest(occurrence, proof, manifest, *, action, services, check_stop):
    """Reuse one exact input identity and the existing reliable target commit."""
    root = action.context.directory / 'materializations' / 'fixed-datasets'
    root.mkdir(parents=True, exist_ok=True)
    destination = root / occurrence
    from demiflow.execution.checkpoint.commit import CommitCoordinator
    from demiflow.execution.contracts.recovery_contract import SourcePosition
    from demiflow.execution.pipeline.run_context import RunAction
    from demiflow.execution.outputs.lance_sink import LanceSink
    from demiflow.lance.model import LanceWriteSpec
    scope = identity(['training_input', action.action_id, occurrence])
    # The row receipt can be carried into later cuts. Its ordered partition
    # contents and source versions identify the original publication.
    position = SourcePosition(identity([proof, manifest['partitions']]), 1)
    declaration = {'kind': 'fixed_dataset', 'input': occurrence, 'target': str(destination),
                   'source': position.source_id}
    run = action.context
    run.journal.bind_commit_scope(run.fence, scope, action.action_id, declaration)
    child = RunAction(run, scope, declaration)
    sink = LanceSink(child, LanceWriteSpec(str(destination), mode='create'))
    coordinator = CommitCoordinator(child)
    fact = run.journal.latest_execution_commit(scope)
    if fact and fact['status'] != 'pending':
        coordinator.recover({'lance': sink})
    else:
        def blocks():
            for block in publication_blocks(manifest, store=services.store,
                        bounds=services.bounds, batch_rows=1, publication_workspace=True,
                        publication_metadata=True):
                check_stop()
                yield block
        coordinator.commit(1, outputs={'lance': (sink, blocks())}, position=position)
    fact = run.journal.latest_execution_commit(scope, include_pending=False)
    if fact is None or fact['status'] != 'acked' or fact['intent']['position'] != position.to_dict():
        raise ValueError("Fixed training input lacks its original commit receipt")
    receipt = fact['receipts']['lance']['data']
    if receipt['uri'] != str(destination):
        raise ValueError("Fixed training input receipt belongs to another table")
    return str(destination), receipt['committed_version']
