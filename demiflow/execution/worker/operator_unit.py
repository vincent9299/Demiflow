"""Bind original runner state to one independently captured logical unit."""
from ..contracts.dataflow_errors import DataflowError


class OperatorUnitBinding:
    """The runner's existing kernel, exact input progress and output owners.

    These objects share only this unit's mutation lock. Construction grants no
    memory or execution permission; 09 supplies its admitted original owners
    before starting the kernel. An active Python input continuation remains
    unsafe even when it temporarily releases the lock to hand off an output.
    """

    def __init__(self, *, slot, inputs, outputs, kernel, source_window=None, state_workspace_bytes=None):
        if (inputs.unit != slot.unit or inputs.bounds != slot.bounds
                or outputs.unit_id != slot.unit_id or outputs.bounds != slot.bounds
                or slot.current is not None or slot.dirty
                or source_window is not None and slot.unit['scope_kind'] != 'source'):
            raise DataflowError('FENCED', 'Operator binding differs from its original admitted unit')
        if kernel is not None:
            if state_workspace_bytes is None:
                kernel.bind_operator_inputs()
            else:
                kernel.bind_operator_inputs(state_workspace_bytes=state_workspace_bytes)
        self.slot, self.inputs, self.outputs, self.kernel = slot, inputs, outputs, kernel
        self.source_window = source_window
        self.active = None
        self.stopped_inputs = None
        self._original_safe = slot.safe
        slot.safe = self.safe
        slot.flush_pressure = self.flush_pressure

    def flush_pressure(self):
        """Flush a full original buffer or exhausted source grant, locally.

        The caller holds this unit's mutation lock. No neighbor, storage or
        resource authority is consulted, and no capacity is granted here.
        """
        return (self.outputs.needs_save
            or self.source_window is not None and not self.source_window.can_read()
            or self.slot.output_saver is not None and bool(self.slot.output_saver.outputs))

    def safe(self):
        """Require this unit's semantic boundary, never a neighbor's lock."""
        return (self.active is None and self.inputs.safe
                and (self.stopped_inputs is None or self.slot.final)
                and (self.kernel is None or self.kernel.checkpoint_ready)
                and self._original_safe())

    def begin_activity(self, owner):
        """Retain an original poll/finish owner until its iterator really closes."""
        if self.active is not None or owner is None:
            raise DataflowError('FENCED', 'Operator already owns an active poll or finish')
        self.active = owner

    def ready_for_input(self, *, stream=None):
        """Preserve a legal capture boundary when this unit's output is full.

        Called under the unit lock before starting new input. An already
        active expansion may still drain through its finite output spool.
        Starting another input must not repeatedly hide a safe boundary until
        that candidate exhausts its segment descriptors.
        """
        group = self.slot.group
        if (group is not None and group.waiting and stream is not None
                and stream['producer_unit_id'] not in group.unit_ids):
            # Let the existing local handoffs and calls drain. Only new input
            # entering this shared owner waits for its short capture boundary.
            return False
        if not self.safe():
            spool = self.slot.output_saver
            task = self.slot.current
            if (self.kernel is not None and self.kernel.pending_calls
                    and not self.kernel.can_snapshot_pending
                    and (self.outputs.rows or spool is not None and spool.outputs
                         or task is not None and task.state in ('output_saving', 'output_saved'))):
                # Drain this owner's existing calls before adding another.
                # Include already spooled results: their memory buffer may
                # already be empty. Poll/cleanup and other units still run.
                return False
            return True
        if self.outputs.needs_save:
            return False
        spool = self.slot.output_saver
        limits = self.outputs.limits
        if spool is None or limits is None or not limits['output_segments']:
            return True
        task = self.slot.current
        # The control pump installs a completed output-only result without a
        # business lock. Include its maximum descriptors before that atomic
        # transfer, so a safe new input cannot race the last available slot.
        pending = (limits['output_streams'] if task is not None
                   and task.state in ('output_saving', 'output_saved') else 0)
        complete_continuation = (limits.get('output_payload_bytes')
            or self.kernel is not None and self.kernel.spec.kind == 'StreamGroupBatchesOp')
        if complete_continuation and (spool.outputs or pending):
            # Normally preserve the prior invocation's capture boundary. A
            # funded fused consumer must keep draining when that capture would
            # wait for its own still-expanding producer; its append index bounds
            # the additional windows without retaining their row payloads.
            if self.slot.capture_ready is None or self.slot.capture_ready():
                return False
        # A widest next result can require a fresh segment even when the
        # current buffer is only partly full. Both that live partial window
        # and already saved/in-flight windows belong to this same candidate.
        # Reserve the next handoff before starting its original continuation.
        return (sum(len(value['segments']) for value in spool.outputs) + pending
            + len(self.outputs.streams) + limits['output_streams'] <= limits['output_segments'])

    def finish_activity(self, owner, *, completed):
        """Retire only the same physical continuation; cancellation confirms nothing."""
        if self.active is not owner or owner is None:
            raise DataflowError('FENCED', 'Operator activity lost its original continuation')
        if not completed:
            self.slot.failed = True
        self.active = None

    def capture_inputs(self):
        """Read exact pending kernel membership under the caller's unit lock."""
        if not self.safe():
            raise DataflowError('CAPACITY_PENDING', 'Original unit still has an active continuation', retryable=True)
        pending = (self.stopped_inputs if self.stopped_inputs is not None else
                   () if self.kernel is None else self.kernel.pending_input_tokens())
        return self.inputs.capture(pending)

    def stop_inputs(self, *, admission=None):
        """Keep unfinished membership before the original calls release it.

        Called under this unit's mutation lock. No nonfinal image may be
        captured during cancellation: only a final, authenticated demand head
        can retain pending input without an executable pending invocation.
        An explicitly supplied synchronous admission has physically closed
        under authenticated demand. Retain that unfinished position too.
        Tokens use the original progress window; no business payload is copied.
        """
        if self.active is not None or (not self.inputs.safe and admission is not self.inputs.active):
            return False
        if admission is not None and (admission is not self.inputs.active or self.stopped_inputs is not None):
            raise DataflowError('FENCED', 'Stopped input differs from its original active continuation')
        if self.stopped_inputs is None:
            tokens = () if self.kernel is None else self.kernel.pending_input_tokens()
            if admission is not None:
                if admission.token not in tokens:
                    tokens = (*tokens, admission.token)
                self.inputs.absorbed(admission)
            self.inputs.capture(tokens)  # Validate the original bounded membership.
            self.stopped_inputs = tokens
        return True

    def close(self):
        """Drop local holders after original business and physical saving exit.

        Kernel/source lifecycles remain with the executor. No abandoned input
        is absorbed or checkpoint confirmed while releasing these references.
        """
        self.outputs.close()
        self.inputs.close()
        self.active = None
        self.stopped_inputs = None
        self.slot.failed = True
        self.slot.current = self.slot.last_confirmed = None
        self.slot.capture = self.slot.persist = self.slot.close_capture = None
        self.slot.accept_capture = self.slot.on_confirm = self.slot.output_saver = None
        self.slot.capture_ready = None
        self.slot.safe = self.slot._wake = None
        self.slot.flush_pressure = None
        self.slot.group = None
        self.kernel = None
        self.source_window = None
