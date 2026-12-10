"""Optional samples inside the original Worker's already admitted memory.

Only a stateless kernel's proven elastic window can lend bytes. Its sealed
configuration and every business minimum stay unchanged. Opaque/stateful
windows are never guessed; if no donor fits, diagnostics remain unavailable.
"""
from dataclasses import dataclass, replace
from types import MappingProxyType

from demiflow.execution.journal.diagnostic_buffer import DiagnosticBuffer, FIXED_BYTES, SAMPLE


@dataclass(frozen=True)
class WorkerDiagnostics:
    buffer: DiagnosticBuffer
    occurrences: object
    windows: object
    capacity_bytes: int


def make_worker_diagnostics(assignment, plan):
    """Return a bounded optional binding, without changing a sealed identity."""
    if not assignment.diagnostics or plan is None:
        return None
    occurrences, kernels = plan
    metadata = 8192 + sum(256 + 4 * len(occ) for occ in occurrences) + 512 * len(kernels)
    donors = []
    for occurrence, spec, window in kernels:
        minimum = spec.configuration.get('codec_min_bytes')
        if (spec.state == 'none' and minimum is not None
                and not spec.configuration.get('shared_actor')
                and not spec.configuration.get('task_load_bytes')
                and not spec.configuration.get('terminal_memory') and window > minimum):
            donors.append((occurrence, window, minimum))
    capacity = min(assignment.diagnostic_buffer_bytes, sum(window - minimum for _, window, minimum in donors))
    # Ring/scratch/one raw frame use the buffer's own three-way accounting.
    # The other two thirds cover base64 bytes/string and control encoding,
    # including their simultaneous coexistence with that raw frame.
    ring_bytes = (capacity - metadata) // 3
    if ring_bytes < FIXED_BYTES + 3 * SAMPLE.size:
        return None
    remaining, windows = capacity, {}
    for occurrence, window, minimum in donors:
        take = min(remaining, window - minimum)
        if take:
            windows[occurrence] = window - take
            remaining -= take
    buffer = DiagnosticBuffer(probabilities=assignment.diagnostics, capacity_bytes=ring_bytes,
        assignment_epoch=None, occurrence_count=len(occurrences))
    return WorkerDiagnostics(buffer, MappingProxyType({occ: index for index, occ in enumerate(occurrences)}),
                             MappingProxyType(windows), capacity)


def diagnostic_kernel_window(spec, occurrence, diagnostics):
    """Narrow only a runtime profile; never rewrite kernel configuration."""
    if diagnostics is None or occurrence not in diagnostics.windows:
        return spec
    memory = diagnostics.windows[occurrence]
    from demiflow.execution.contracts.dataflow import thaw_json
    return replace(spec, configuration=thaw_json(spec.configuration), profile=replace(spec.profile,
        requests={**spec.profile.requests, 'memory_bytes': memory}))


def attach_samples(event, *, diagnostics, bounds):
    """Use spare bytes of an already required progress frame, or drop samples."""
    from base64 import b64encode
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES

    # Invalid business control remains fatal. Only optional attachment work is
    # inside the catch; a diagnostic failure cannot conceal this validation.
    required_bytes = len(encode_wire(event, type_name='WorkerEvent', bounds=bounds))
    remaining = min(bounds.max_control_bytes, MAX_DOCUMENT_BYTES) - required_bytes - 256
    if remaining < 64 or event.assignment_epoch is None:
        return event
    try:
        raw = diagnostics.buffer.drain(max_bytes=remaining * 3 // 4,
                                      assignment_epoch=event.assignment_epoch)
        if not raw:
            return event
        sampled = replace(event, payload={**thaw_json(event.payload),
            'diagnostic_samples': b64encode(raw).decode('ascii')})
        if len(encode_wire(sampled, type_name='WorkerEvent', bounds=bounds)) <= min(
                bounds.max_control_bytes, MAX_DOCUMENT_BYTES):
            return sampled
    except Exception:
        pass
    return event
