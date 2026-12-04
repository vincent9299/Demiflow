"""One original loading window and deadline, before programs can reach work."""
import time
from ..contracts.dataflow_errors import DataflowError


def check_loading_deadline(deadline, check_stop):
    check_stop()
    if time.monotonic() >= deadline:
        raise DataflowError('DEADLINE_EXCEEDED', 'Original Worker program loading deadline expired')


def load_bound_programs(assignment, *, store, bounds, grant, deadline, cache, check_stop):
    return _load_bound(assignment, store=store, bounds=bounds, grant=grant,
        deadline=deadline, cache=cache, check_stop=check_stop, include_constants=False)


def load_bound_programs_and_constants(assignment, *, store, bounds, grant, deadline, cache, check_stop):
    """Load both retained owners inside the same original physical window."""
    return _load_bound(assignment, store=store, bounds=bounds, grant=grant,
        deadline=deadline, cache=cache, check_stop=check_stop, include_constants=True)


def _load_bound(assignment, *, store, bounds, grant, deadline, cache, check_stop, include_constants):
    from ..seal.plan import load_sealed_dataflow
    from .runtime import load_worker_programs
    from ..contracts.physical_composition import validate_assignment_physical_binding
    from .physical_composition import validate_physical_instance
    check_loading_deadline(deadline, check_stop)
    if assignment.physical_binding is None:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Worker assembly requires its original actual physical binding')
    validate_assignment_physical_binding(assignment.physical_binding, assignment=assignment, bounds=bounds)
    graph, physical, pin = load_sealed_dataflow(assignment.sealed,
        action_id=assignment.action_id, store=store, bounds=bounds, deadline=deadline)
    _, loading_bytes = validate_physical_instance(assignment, graph=graph,
        physical=physical, grant=grant, with_loading=True)
    retained_programs = 0
    if include_constants:
        from ..seal.loading import program_retained_bound
        owned = {occ for stage in assignment.stages for occ in stage.occurrences}
        seen = set()
        for occurrence, fact in graph.program_loads.items():
            owner = fact.shared_owner or occurrence
            if occurrence in owned and owner not in seen:
                retained_programs += program_retained_bound(fact)
                seen.add(owner)
    # These temporary metadata roots are covered separately in the sealed inventory.
    # The program loader receives its proved window, excluding metadata room.
    del graph, physical, pin
    check_loading_deadline(deadline, check_stop)
    programs = load_worker_programs(assignment, store=store, bounds=bounds,
        loading_bytes=loading_bytes, deadline=deadline, cache=cache)
    check_loading_deadline(deadline, check_stop)
    if not include_constants:
        return programs
    from ..seal.plan import read_execution_constants
    constants = read_execution_constants(assignment.sealed.constants_ref,
        store=store, bounds=bounds, loading_bytes=loading_bytes - retained_programs,
        deadline=deadline)
    check_loading_deadline(deadline, check_stop)
    return programs, constants


def release_program_roots(executor):
    """Called only after every business/child/capture/store owner really exits."""
    from copy import copy
    from types import MappingProxyType
    executor._frame_workspace.release_business_roots()
    # Do not mutate a borrowed RuntimeServices value or its immutable mappings.
    # The closed executor keeps only metadata ports for its final receipt.
    services = copy(executor._instance_services)
    object.__setattr__(services, 'programs', MappingProxyType({}))
    object.__setattr__(services, 'constants', MappingProxyType({}))
    executor._instance_services = executor._services = services
    executor._programs = {}
    executor._finite_services = executor._source_run = None
    executor._runner = None
