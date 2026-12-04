"""Pure physical child-controller inventory shared with the real lifecycle."""
from types import MappingProxyType
from collections.abc import Mapping
from ..contracts.dataflow_errors import DataflowError

OWNER_BYTES = 4096
MEMBER_BYTES = 8192


def worker_carrier_bytes():
    """Raw control coexistence for the actual local/Native/Ray Worker carriers.

    This is physical Worker memory, separate from the driver's carrier window.
    Decoded executor/mailbox DTOs are09's inventory; child pipes are below.
    Two maximum raw frames cover detached receive plus encode/reply, with the
    local reader's fixed read-ahead and header. These are the transport's own
    hard limits, not a second grant or a copy of another module's coefficients.
    """
    from .worker_bootstrap import _MAX_CONTROL_BYTES, _CONTROL_READ_CHUNK
    from ..contracts.recovery_contract import MAX_DOCUMENT_BYTES
    return 4096 + 2 * max(_MAX_CONTROL_BYTES, MAX_DOCUMENT_BYTES) + _CONTROL_READ_CHUNK + 4


def lifecycle_limits(graph, stages, *, bounds):
    """Read10's sealed lifecycle facts without constructing an operator.

    None means unknown; empty declarations prove no managed child. Domain
    bodies and09's executor/mailbox remain with their accounting owners.
    """
    from ..operator_bindings import operator_residency
    query = getattr(operator_residency, 'process_lifecycle_requirements', None)
    if query is None:
        return None
    from ..contracts.dataflow import DataflowGraph, StageSpec, Bounds
    if type(graph) is not DataflowGraph or type(bounds) is not Bounds or type(stages) is not tuple:
        raise DataflowError('INVALID_CONTRACT', 'Instance control needs original sealed graph and stages')
    nodes = {node.occurrence_id: node for node in graph.nodes}
    found = {}
    for stage in stages:
        if type(stage) is not StageSpec:
            raise DataflowError('INVALID_CONTRACT', 'Instance control stage is not sealed')
        for occurrence in stage.occurrences:
            if occurrence in found or occurrence not in nodes:
                raise DataflowError('INVALID_CONTRACT', 'Instance control occurrence is repeated or missing')
            value = query(nodes[occurrence].kernel, bounds=bounds)
            if value is None:
                return None
            if type(value) is not tuple or len(value) > bounds.max_pending_events:
                raise DataflowError('INVALID_CONTRACT', 'Child lifecycle declaration must be a bounded tuple')
            checked = []
            for item in value:
                if (not isinstance(item, Mapping) or set(item) != {'count', 'ipc_limit', 'inherited_files'}
                        or any(type(v) is not int or not 0 <= v < 2**63 for v in item.values())
                        or not item['count'] or not item['ipc_limit']
                        or item['inherited_files'] > bounds.max_open_files):
                    raise DataflowError('INVALID_CONTRACT', 'Unknown sealed child lifecycle declaration')
                checked.append(MappingProxyType(dict(item)))
            found[occurrence] = tuple(checked)
    if sum(item['count'] for declarations in found.values() for item in declarations) > bounds.max_pending_events:
        return None
    return MappingProxyType(found)


def instance_control_requirements(graph, stages, *, bounds):
    """Return immutable08 Worker-side child control bytes, or unknown.

    Every child retains its controller and the same GuardedCommand IPC,
    bootstrap and evidence peak. Sequential works reuse those instance
    members. Driver endpoints/C, code and domain resident groups are separate.
    No host probing, IO or user construction occurs here.
    """
    from .guarded_process import requirements
    limits = lifecycle_limits(graph, stages, bounds=bounds)
    if limits is None:
        return None
    total = OWNER_BYTES + worker_carrier_bytes()
    for declarations in limits.values():
        for item in declarations:
            try:
                cost = requirements(item['ipc_limit']).resident_bytes
            except DataflowError as error:
                if error.code == 'INVALID_CONTRACT':
                    return None  # Valid int63 declaration has no representable IO bound.
                raise
            total += item['count'] * (MEMBER_BYTES + cost)
            if total >= 2**63:
                return None
    return MappingProxyType(dict(control_bytes=total))
