"""13's local save verification on the existing bounded journal service.

The physical saver has exited before ``saved`` arrives. This adapter retains
the exact new roots, then asks 15 to record the candidate. A dependency wait is
a small response; no thread waits for another operator to save.
"""
from dataclasses import asdict
import math
import time

from demiflow.execution.contracts.dataflow import ArtifactRef, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint import operator_candidate_id, operator_unit_id
from demiflow.execution.contracts.operator_checkpoint_control import (
    DecodedCheckpointRequest, operator_checkpoint_receipt,
)
from demiflow.execution.contracts.recovery_contract import document, identity

from .operator_validation import (
    saved_source_window_usage, validate_saved_operator_manifest,
)


class OperatorCheckpointControl:
    """Verify and retain one candidate under the original driver's workspace.

    ``ledger`` is 15's already activated action view; ``store`` is the original
    14 store. ``workspace_bytes`` must come from the sealed driver operation
    proof. The adapter creates no thread, queue, ledger or publication round.
    """

    def __init__(self, action, *, ledger, store, workspace_bytes, deadline, source_windows=None, authorize_demand=None):
        if (ledger.journal is not action.context.journal or ledger.action_id != action.action_id
                or ledger.fence != action.context.fence
                or type(workspace_bytes) is not int or not 0 < workspace_bytes <= ledger.bounds.max_resident_bytes
                or deadline is not None and (type(deadline) not in (int, float) or not math.isfinite(deadline)
                    or deadline <= time.monotonic())):
            raise DataflowError('FENCED', 'Operator control requires its original action, workspace and deadline')
        self.action, self.ledger, self.store = action, ledger, store
        self.bounds = ledger.bounds
        self.workspace_bytes, self.deadline = workspace_bytes, deadline
        self.source_windows = source_windows
        self.authorize_demand = authorize_demand
        self._gc_cursor = ('', '')
        self.last_gc_result = None
        specification = ledger.physical.operator_checkpoint
        if (specification is not None and any(unit['state_adapter'] == 'source' for unit in specification['units'].values())
                and source_windows is None):
            raise DataflowError('FENCED', 'Operator control requires the original run source authority')

    def dispatch(self, decoded: DecodedCheckpointRequest, *, workspace):
        """Handle one authenticated request; confirm only its direct inputs."""
        deadline = time.monotonic() + self.bounds.timeout_ms / 1000
        if self.deadline is not None:
            deadline = min(deadline, self.deadline)
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Operator control reached its original action deadline')
        if type(decoded) is not DecodedCheckpointRequest:
            raise DataflowError('INVALID_CONTRACT', 'Checkpoint dispatch requires a decoded journal request')
        request, work = decoded
        candidate = request['candidate']
        if candidate['unit']['action_id'] != self.action.action_id:
            raise DataflowError('FENCED', 'Operator control belongs to another action')
        # This private immutable candidate just passed complete request and
        # nested admission. Hash that value without copying/validating it again.
        candidate_id = identity(thaw_json(candidate))
        from .operator_workspace import OperatorVerificationWorkspace
        with workspace(self.workspace_bytes), self.store.access_scope(), OperatorVerificationWorkspace(capacity=self.workspace_bytes,
                bounds=self.bounds, deadline=deadline).scope() as verification:
            if request['phase'] == 'register':
                self.ledger.register(candidate, work=work)
                status = 'registered'
            elif request['phase'] == 'captured':
                from ..contracts.execution_shares import decode_source_window_usage
                self.ledger.require_current_candidate(candidate)
                uses = decode_source_window_usage(thaw_json(request['source_window_usage']), bounds=self.bounds)
                self._seal_source_usage(candidate, uses, confirmed=False, source_done=request['source_done'])
                status = 'captured'
            else:
                confirmed = None
                if request['phase'] == 'saved':
                    confirmed = self._saved(candidate, candidate_id, ArtifactRef(**request['manifest_ref']), workspace=verification)
                # Verifying already saved bytes and confirming ready direct
                # dependencies share this original operation lane. Only an
                # actual dependency gap needs another asynchronous request.
                if confirmed is None:
                    confirmed = self.ledger.confirm(candidate_id, retirement_deadline=deadline)
                if confirmed:
                    if candidate['unit']['scope_kind'] == 'source':
                        head = self.ledger.head(operator_unit_id(candidate['unit'], bounds=self.bounds))
                        if head is None or head['candidate'] != candidate:
                            raise DataflowError('FENCED', 'Operator confirmation changed its original source coverage')
                        with verification.holding(head):
                            self._source_usage(head, confirmed=True, workspace=verification)
                    # Confirmation already transferred the same candidate's
                    # retired custody in its original commit. Physical bytes
                    # stay charged until this existing collector deletes them.
                    from ..storage.operator_gc import collect_retired_operator_material
                    self.last_gc_result = collect_retired_operator_material(self.action,
                        bounds=self.bounds, cursor=self._gc_cursor, deadline=deadline, store=self.store,
                        metadata_holding=verification.holding)
                    self._gc_cursor = self.last_gc_result['next_cursor']
                    self.ledger.compact_retired_metadata(deadline=deadline)
                status = 'confirmed' if confirmed else 'waiting'
        return operator_checkpoint_receipt(operation_id=request['operation_id'],
            candidate_id=candidate_id, phase=request['phase'], status=status)

    def _saved(self, candidate, candidate_id, reference, *, workspace):
        if self.ledger.saved_receipt(candidate, reference=reference):
            return
        specification = self.ledger.physical.operator_checkpoint
        occurrence = candidate['unit']['occurrence_id']
        previous = self.ledger.head(operator_unit_id(candidate['unit'], bounds=self.bounds))
        with workspace.holding(previous):
            value = validate_saved_operator_manifest(reference, store=self.store, bounds=self.bounds,
                unit_spec=None if specification is None else specification['units'][occurrence],
                node=self.ledger.nodes[occurrence], workspace=workspace,
                graph=self.ledger.graph, physical=self.ledger.physical,
                authorize_demand=self.authorize_demand, previous=previous)
        if value['candidate'] != candidate:
            raise DataflowError('FENCED', 'Saved operator material changed its original candidate')
        if ('demand' in value['state_refs'] or value['completion'] is not None
                and value['completion']['reason'] == 'demand_satisfied') and self.authorize_demand is None:
            raise DataflowError('FENCED', 'Live demand confirmation lacks its original driver authority')
        with workspace.holding(value):
            return self._accept_saved(value, candidate_id, reference, workspace=workspace)

    def _accept_saved(self, value, candidate_id, reference, *, workspace):
        self._retain_terminal_roots(value, candidate_id, workspace=workspace)
        # The head owns state, while these independent roots own only the new
        # output deltas. Do not pin the cumulative output history under a head.
        roots = {document(asdict(reference)).decode(): reference}
        for output in value['outputs']:
            for part in output['segments']:
                raw = document(thaw_json(part['material'])).decode()
                roots[raw] = ArtifactRef(**part['material'])
        closures = {}
        with workspace.holding(roots):
            for raw, root in roots.items():
                operation = identity(['operator-save-root-v1', candidate_id, raw])
                self.ledger.journal.retain_artifact_closure(self.ledger.fence, root, owner=candidate_id,
                    operation_id=operation, bounds=self.bounds,
                    workspace_bytes=workspace.capacity - workspace.retained)
                closures[raw] = operation
            with workspace.holding(closures):
                self._source_usage(value, confirmed=False, workspace=workspace)
                return self.ledger.saved(value, reference=reference, closures=closures, confirm=True,
                    retirement_deadline=workspace.deadline)

    def _retain_terminal_roots(self, value, candidate_id, *, workspace):
        """Let the existing typed trace reuse immutable terminal subtrees.

        A fixed suffix of immediate roots bounds registrations across retries.
        Every proof uses the original checksum, physical version and dependency
        checks. Confirmation releases temporary owners in its existing commit;
        interrupted candidates use the original physical-exit retirement.
        """
        if (value['completion'] is not None or 'terminal' not in value['state_refs']
                or self.ledger.nodes[value['candidate']['unit']['occurrence_id']].kind != 'terminal'):
            # A final head has no later local prefix to benefit from a new
            # subroot proof. Its ordinary trace still reuses prior proofs.
            return
        from .operator_validation import _terminal
        from ..contracts.operator_checkpoint import TERMINAL_PROOF_ROOTS
        from ..storage.segments import SEGMENTS_MEDIA, _read
        terminal = _terminal(value, store=self.store, bounds=self.bounds, workspace=workspace)
        remaining = TERMINAL_PROOF_ROOTS
        journal = self.ledger.journal
        with workspace.holding(terminal):
            for part in reversed(terminal['partitions']):
                reference = ArtifactRef(**part['data_ref'])
                node = (_read(self.store, reference, self.bounds, frame_call=workspace.frame_call)
                        if reference.media_type == SEGMENTS_MEDIA else None)
                with workspace.holding(node):
                    roots = (reversed(node['children']) if node is not None else
                             (dict(ref=part['data_ref']),))
                    for entry in roots:
                        root = ArtifactRef(**entry['ref'])
                        if not journal.has_reusable_artifact_closure(root, role='material'):
                            raw = document(asdict(root)).decode()
                            journal.retain_artifact_closure(self.ledger.fence, root, owner=candidate_id,
                                operation_id=identity(['operator-terminal-root-v1', candidate_id, raw]),
                                bounds=self.bounds, workspace_bytes=workspace.capacity - workspace.retained)
                        remaining -= 1
                        if not remaining:
                            return

    def _source_usage(self, manifest, *, confirmed, workspace):
        uses = saved_source_window_usage(manifest, store=self.store, bounds=self.bounds, workspace=workspace)
        if uses is None:
            return
        self._seal_source_usage(manifest['candidate'], uses, confirmed=confirmed,
                                source_done=manifest['completion'] is not None)

    def _seal_source_usage(self, candidate, uses, *, confirmed, source_done):
        authority = self.source_windows
        unit, origin = candidate['unit'], candidate['origin']
        if (authority is None or (authority.run_id, authority.quota_epoch, authority.fence)
                != (unit['run_id'], origin['attempt'], origin['fence'])):
            raise DataflowError('FENCED', 'Source coverage lost its original run authority')
        binding = (unit['action_id'], origin['allocation_id'], origin['boot_id'], origin['work_id'],
                   origin['assignment_epoch'], unit['occurrence_id'], unit['scope_id'])
        candidate_id = operator_candidate_id(candidate, bounds=self.bounds)
        if confirmed:
            for usage in uses:
                authority.acknowledge_source_window(binding, grant_id=usage.grant.grant_id, commit_id=candidate_id)
        else:
            authority.seal_source_unit(binding, uses, reading_finished=source_done)
