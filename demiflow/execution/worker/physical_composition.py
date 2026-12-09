"""Consume the sealed physical composition before any program or business IO."""
from types import MappingProxyType
from contextlib import contextmanager
from contextvars import ContextVar
from demiflow.execution.contracts.dataflow_errors import DataflowError


_compilation_inventory = ContextVar('demiflow_compilation_inventory', default=None)


@contextmanager
def compilation_inventory_proofs():
    """Reuse exact immutable inventories only during one pure compilation."""
    cache = {}
    token = _compilation_inventory.set(cache)
    try:
        yield
    finally:
        cache.clear()
        _compilation_inventory.reset(token)


def _instance_inventory(graph, stages, *, bounds, constants_ref):
    """Pure original control/loading inventory; no work or model bytes.

    The graph/stage DTOs remain pinned by the physical executor. Its indexes
    retain pointers into those DTOs. Fixed controller shells are counted apart
    from the dynamic records/commands already admitted to FrameWorkspace.
    """
    from demiflow.execution.seal import plan
    from demiflow.execution.hosts import configuration
    from demiflow.execution.contracts.control_memory import owned_control_memory
    stages = tuple(stages)
    nodes = {node.occurrence_id: node for node in graph.nodes}
    occurrences = tuple(occ for stage in stages for occ in stage.occurrences)
    if (not stages or len(stages) > bounds.max_nodes
            or len({stage.stage_id for stage in stages}) != len(stages)
            or len(set(occurrences)) != len(occurrences) or not set(occurrences) <= nodes.keys()):
        raise DataflowError('INVALID_CONTRACT', 'Physical inventory needs original distinct sealed stages')
    loading_query = getattr(plan, 'program_loading_bound', None)
    control_query = getattr(configuration, 'instance_control_requirements', None)
    if not callable(loading_query) or not callable(control_query):
        return None
    cache = _compilation_inventory.get()
    key = tuple(stage.stage_id for stage in stages)
    if cache is not None:
        basis = (graph, bounds, constants_ref, loading_query, control_query)
        if cache.get('basis') != basis:
            cache.clear()
            cache.update(basis=basis, stages={}, members=0)
        previous = cache['stages'].get(key)
        if previous is not None and previous[0] == stages:
            return previous[1]
    loading = loading_query(graph, stages, constants_ref=constants_ref, bounds=bounds)
    control = control_query(graph, stages, bounds=bounds)
    if loading is None or control is None:
        return None
    for value, field in ((loading, 'loading_bytes'), (control, 'control_bytes')):
        if set(value) != {field} or type(value[field]) is not int or not 0 <= value[field] < 2**63:
            raise DataflowError('INVALID_CONTRACT', 'Physical provider returned an invalid original inventory')
    try:
        # One retained graph and selected stage DTOs, plus their parse/freeze
        # temporary copies. Program/code payload copies belong solely to 06.
        metadata = owned_control_memory((graph, stages), maximum=bounds.max_resident_bytes)
        # Fixed original executor/journal/transport/service containers and
        # synchronization shells. Dynamic entries are work/capture holdings.
        shells = 256 * (128 + 16 * len(stages) + 12 * len(occurrences)
                        + 8 * len(graph.edges))
        control_bytes = control['control_bytes'] + metadata + shells
        loading_bytes = loading['loading_bytes'] + 2 * metadata
        if max(control_bytes, loading_bytes, control_bytes + loading_bytes) >= 2**63:
            return None
        result = MappingProxyType(dict(control_bytes=control_bytes, loading_bytes=loading_bytes,
                                       program_loading_bytes=loading['loading_bytes']))
        if cache is not None:
            if key not in cache['stages']:
                if cache['members'] + len(stages) > bounds.max_nodes:
                    cache['stages'].clear()
                    cache['members'] = 0
                cache['members'] += len(stages)
            cache['stages'][key] = (stages, result)
        return result
    except DataflowError as error:
        if error.code not in ('BUDGET_EXCEEDED', 'UNSUPPORTED_CAPABILITY'):
            raise
        return None


def physical_instance_overhead(graph, stages, *, bounds, constants_ref):
    """Public09 inventory stays the closed control/loading pair."""
    value = _instance_inventory(graph, stages, bounds=bounds, constants_ref=constants_ref)
    return None if value is None else MappingProxyType({key: value[key]
        for key in ('control_bytes', 'loading_bytes')})


def validate_physical_instance(assignment, *, graph, physical, grant, with_loading=False):
    from demiflow.execution.contracts.physical_composition import validate_physical_assignment
    proof = _instance_inventory(graph, assignment.stages,
        bounds=assignment.bounds, constants_ref=assignment.sealed.constants_ref)
    if proof is None:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Physical Worker lacks a complete original fixed inventory')
    composition = validate_physical_assignment(assignment, physical=physical, grant=grant,
        bounds=assignment.bounds, **{key: proof[key] for key in ('control_bytes', 'loading_bytes')})
    return (composition, proof['program_loading_bytes']) if with_loading else composition


def original_work_stage(assignment, work):
    """The physical lease names its birth stage; the binding proves reuse."""
    stage = next((stage for stage in assignment.stages if stage.stage_id == work.stage_id), None)
    if stage is None or work.partition_id not in stage.partitions:
        raise DataflowError('FENCED', 'Work is outside the original physical composition partitions')
    return stage


def work_window(assignment, composition, *, stage_id=None):
    resident = sum(group['resident_bytes'] for group in composition['resident_groups'])
    actual = assignment.physical_binding['effective_resources']['memory_bytes']
    available = min(actual, assignment.bounds.max_resident_bytes) - resident - composition['fixed_bytes']
    windows = composition['work_window_bytes']
    selected = max(windows.values()) if stage_id is None else windows[stage_id]
    if selected > available or selected <= 0:
        raise DataflowError('RESOURCE_INFEASIBLE', 'Actual physical binding cannot contain the original work window')
    return selected
