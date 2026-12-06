"""Authenticate final target receipts against independently completed units."""
import time

from ..contracts.dataflow import ArtifactRef
from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_checkpoint import operator_candidate_id
from ..contracts.recovery_contract import SourcePosition, identity


def final_position(action_id, heads, *, bounds):
    """Identify final publication membership without making a capture sequence."""
    return SourcePosition(identity(['operator-final-publication-v1', action_id,
        sorted(operator_candidate_id(head['candidate'], bounds=bounds) for head in heads)]), 1)


def terminal_heads(heads, *, graph, sink_id):
    """Select original terminal work manifests in sealed graph membership."""
    occurrences = {node.occurrence_id for node in graph.nodes if node.kind == 'terminal'
                   and node.kernel.configuration.get('sink_id', node.kernel.kind) == sink_id}
    return tuple(head for head in heads if head['candidate']['unit']['occurrence_id'] in occurrences)


def confirmed_publication(action, *, physical, graph, store, sinks, sink_id, bounds, deadline):
    """Read an already ACKed final result without starting or granting work."""
    from ..journal.operator_checkpoints import OperatorCheckpointJournal
    from ..outputs.object_sink import row_preparation
    from ..outputs.manifests import PUBLICATION_MEDIA, validate_publication
    from ..storage.reading import read_sink_json
    from .commit import CommitCoordinator
    if physical.operator_checkpoint is None:
        return None
    if time.monotonic() >= deadline:
        raise DataflowError('DEADLINE_EXCEEDED', 'Independent final-result verification expired')
    ledger = OperatorCheckpointJournal(action.context.journal, action.context.fence, action.action_id)
    heads = ledger.final_heads(read_only=True, bounds=bounds)
    if heads is None:
        return None
    fact = action.context.journal.execution_commit(identity([action.context.ref.run_id, action.action_id, 1]))
    if fact is None or fact['status'] != 'acked':
        return None
    if (fact['intent']['position'] != final_position(action.action_id, heads, bounds=bounds).to_dict()
            or fact['intent']['states'] or set(fact['intent']['sinks']) != set(sinks)):
        raise DataflowError('CORRUPT_ARTIFACT', 'Final publication differs from its independently confirmed units')
    CommitCoordinator(action).inspect_completed(fact, sinks)
    prepared = row_preparation(sinks[sink_id], fact['prepared']['sinks'][sink_id])
    reference = ArtifactRef(**prepared['ref'])
    publication = read_sink_json(store, reference, max_bytes=bounds.max_control_bytes, media_type=PUBLICATION_MEDIA)
    validate_publication(publication, action_id=action.action_id, sink_id=sink_id, bounds=bounds)
    if not publication['manifest']['final']:
        raise DataflowError('CORRUPT_ARTIFACT', 'Independent final receipt lost its original completion fact')
    if physical.chunk_policies:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Independent chunk results require their original consumption adapter')
    if time.monotonic() >= deadline:
        raise DataflowError('DEADLINE_EXCEEDED', 'Independent final-result verification expired')
    # Whole completed output uses the existing cumulative reader. Only a
    # chunk's still-unconsumed work window supplies 12's three-member facts;
    # a work-to-ref map cannot replace that separate consumption contract.
    return reference, publication, ()
