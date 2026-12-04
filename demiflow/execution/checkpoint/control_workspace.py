"""Original driver metadata shares one bounded codec window."""
from dataclasses import replace
from demiflow.execution.contracts.dataflow_errors import DataflowError

def remaining(coordinator, *values):
    """Give providers only the unused part of the original control window."""
    from demiflow.execution.contracts.control_memory import owned_control_memory
    bounds = coordinator._physical.bounds
    pending = (coordinator._pending_control_values()
               if hasattr(coordinator, '_pending_control_values') else ())
    retained = (coordinator._physical, coordinator._last_image, pending, values)
    held = owned_control_memory(retained, maximum=bounds.max_resident_bytes, unique=True)
    if held >= bounds.max_resident_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Terminal proof has no remaining workspace')
    return replace(bounds, max_resident_bytes=bounds.max_resident_bytes - held)


def decode_document(coordinator, frame, *, type_name, retained=()):
    """Use 16's complete parse/validation/freeze proof before DTO construction."""
    from demiflow.execution.contracts.control_json import control_document_format_bound
    from demiflow.execution.contracts.dataflow_codec import decode_wire_document
    from demiflow.execution.contracts.record_codec import admit_workspace
    available = remaining(coordinator, frame, retained)
    proof = control_document_format_bound(frame, bounds=available)
    admit_workspace(proof['load_peak_bytes'], available)
    return decode_wire_document(frame, type_name=type_name, bounds=available)
