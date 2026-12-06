"""13's local save verification on the existing bounded journal service.

The physical saver has exited before ``saved`` arrives. This adapter retains
the exact new roots, then asks 15 to record the candidate. A dependency wait is
a small response; no thread waits for another operator to save.
"""
from dataclasses import asdict
import math
import time

from demiflow.execution.contracts.dataflow import ArtifactRef, thaw_json
from demiflow.execution.contracts.dataflow_codec import decode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint import operator_candidate_id, operator_unit_id
from demiflow.execution.contracts.operator_checkpoint_control import (
    decode_operator_checkpoint_control, operator_checkpoint_reply,
)
from demiflow.execution.contracts.recovery_contract import document, identity

from .operator_validation import validate_saved_operator_manifest, validate_saved_operator_runtime_transition


class OperatorCheckpointControl:
    """Verify and retain one candidate under the original driver's workspace.

    ``ledger`` is 15's already activated action view; ``store`` is the original
    14 store. ``workspace_bytes`` must come from the sealed driver operation
    proof. The adapter creates no thread, queue, ledger or publication round.
    """

    def __init__(self, action, *, ledger, store, workspace_bytes, deadline):
        if (ledger.journal is not action.context.journal or ledger.action_id != action.action_id
                or ledger.fence != action.context.fence
                or type(workspace_bytes) is not int or not 0 < workspace_bytes <= ledger.bounds.max_resident_bytes
                or type(deadline) not in (int, float) or not math.isfinite(deadline)
                or deadline <= time.monotonic()):
            raise DataflowError('FENCED', 'Operator control requires its original action, workspace and deadline')
        self.action, self.ledger, self.store = action, ledger, store
        self.bounds = ledger.bounds
        self.workspace_bytes, self.deadline = workspace_bytes, deadline

    def dispatch(self, request, *, workspace):
        """Handle one authenticated request; confirm only its direct inputs."""
        if time.monotonic() >= self.deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Operator control reached its original action deadline')
        request = decode_operator_checkpoint_control(request, bounds=self.bounds)
        candidate = request['candidate']
        if candidate['unit']['action_id'] != self.action.action_id:
            raise DataflowError('FENCED', 'Operator control belongs to another action')
        candidate_id = operator_candidate_id(candidate, bounds=self.bounds)
        with workspace(self.workspace_bytes):
            if request['phase'] == 'register':
                work = decode_wire(request['work_wire'].encode(), type_name='PartitionWork', bounds=self.bounds)
                self.ledger.register(candidate, work=work)
                status = 'registered'
            elif request['phase'] == 'saved':
                self._saved(candidate, candidate_id, ArtifactRef(**request['manifest_ref']))
                status = 'saved'
            else:
                confirmed = self.ledger.confirm(candidate_id)
                if confirmed:
                    self.ledger.finish(candidate_id)
                status = 'confirmed' if confirmed else 'waiting'
        return operator_checkpoint_reply(request, status, bounds=self.bounds)

    def _saved(self, candidate, candidate_id, reference):
        specification = self.ledger.physical.operator_checkpoint
        occurrence = candidate['unit']['occurrence_id']
        value = validate_saved_operator_manifest(reference, store=self.store, bounds=self.bounds,
            unit_spec=None if specification is None else specification['units'][occurrence],
            node=self.ledger.nodes[occurrence])
        if value['candidate'] != candidate:
            raise DataflowError('FENCED', 'Saved operator material changed its original candidate')
        previous = self.ledger.head(operator_unit_id(candidate['unit'], bounds=self.bounds))
        validate_saved_operator_runtime_transition(previous, value, store=self.store, bounds=self.bounds)
        # The head owns state, while these independent roots own only the new
        # output deltas. Do not pin the cumulative output history under a head.
        roots = {document(asdict(reference)).decode(): reference}
        for output in value['outputs']:
            for part in output['segments']:
                raw = document(thaw_json(part['material'])).decode()
                roots[raw] = ArtifactRef(**part['material'])
        closures = {}
        for raw, root in roots.items():
            operation = identity(['operator-save-root-v1', candidate_id, raw])
            self.ledger.journal.retain_artifact_closure(self.ledger.fence, root, owner=candidate_id,
                operation_id=operation, bounds=self.bounds)
            closures[raw] = operation
        self.ledger.saved(value, reference=reference, closures=closures)
