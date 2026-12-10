"""New-plan driver publication memory inside the original residency envelope.

The reservation coexists with live workers through final ACK. It is not another
allocator; the original scheduler subtracts it through control_reserved_bytes.
Old sealed kernels without this declaration keep their original budget behavior.
"""
from collections.abc import Mapping

from demiflow.execution.contracts.dataflow_errors import DataflowError
from .driver_control import control_base_capacity

FIELD = 'publication_workspace'
SCHEMA = 'demiflow.native_publication_workspace.v1'
PHASE_SCHEMA = 'demiflow.native_publication_workspace.v2'


def workspace_bytes(configuration):
    """Validate one closed publication declaration and return its target bytes."""
    if FIELD not in configuration:
        if 'publication_min_bytes' in configuration:
            raise DataflowError('INVALID_CONTRACT', 'Publication minimum requires its workspace declaration')
        return 0
    value = configuration[FIELD]
    if (not isinstance(value, Mapping) or set(value) != {'schema', 'resident_bytes'}
            or value['schema'] not in (SCHEMA, PHASE_SCHEMA) or type(value['resident_bytes']) is not int
            or not 0 < value['resident_bytes'] < 2**63):
        raise DataflowError('INVALID_CONTRACT', 'invalid native publication workspace')
    minimum = configuration.get('publication_min_bytes', value['resident_bytes'])
    if type(minimum) is not int or not 0 < minimum <= value['resident_bytes']:
        raise DataflowError('INVALID_CONTRACT', 'Publication minimum must fit its original target')
    return value['resident_bytes']


def with_publication_workspace(kernel, publication_bytes):
    """Select this occurrence's sealed workspace within the shared serial grant."""
    from dataclasses import replace
    maximum = workspace_bytes(kernel.configuration)
    if FIELD not in kernel.configuration:
        return kernel
    from demiflow.execution.contracts.dataflow import thaw_json
    config = thaw_json(kernel.configuration)
    if type(publication_bytes) is not int or not 0 < publication_bytes < 2**63:
        raise DataflowError('INVALID_CONTRACT', 'publication grant must be positive integer bytes')
    publication_bytes = min(publication_bytes, maximum)
    if not config.get('publication_min_bytes', maximum) <= publication_bytes:
        raise DataflowError('INVALID_CONTRACT', 'physical publication workspace exceeds declared range')
    config[FIELD]['resident_bytes'] = publication_bytes
    return replace(kernel, configuration=config)


def phased(configuration):
    workspace_bytes(configuration)
    return configuration.get(FIELD, {}).get('schema') == PHASE_SCHEMA


def driver_workspace_bytes(graph):
    """Interpret the sealed peak of serial driver operations, without domain dispatch.

    This grant always coexists with workers and publication. The original run
    account serializes its borrowers; no phase may reuse these bytes.
    """
    maximum = 0
    for node in graph.nodes:
        size = node.kernel.configuration.get('driver_workspace_bytes', 0)
        if type(size) is not int or not 0 <= size < 2**63:
            raise DataflowError('INVALID_CONTRACT', 'Driver workspace must be finite sealed bytes')
        maximum = max(maximum, size)
    return maximum


class PublicationReservation:
    """Pure interpretation of one sealed reservation; owns no allocation.

    v2 reserves native conversion beside stages owning that workspace. Other
    stages may use that space only while no publication stage is resident.
    The scheduler retains those stages until its original physical-exit proof.
    """
    def __init__(self, graph, stages, bounds, *, declared=None, checkpoint_workspace_bytes=None,
                 operator_workspace_bytes=0):
        # None denotes the legacy format, never evidence of a new zero grant.
        # The physical-plan owner rejects ambiguous old chunk plans before
        # invoking this graph-only projection. Pure compilation has no H yet.
        if (checkpoint_workspace_bytes is not None and
                (type(checkpoint_workspace_bytes) is not int
                 or not 0 <= checkpoint_workspace_bytes < 2**63)):
            raise DataflowError('INVALID_CONTRACT', 'Checkpoint workspace must be finite nonnegative bytes')
        if declared is not None and (type(declared) is not int or not 0 <= declared < 2**63):
            raise DataflowError('INVALID_CONTRACT', 'Declared control reservation must be finite bytes')
        if declared is None and checkpoint_workspace_bytes not in (None, 0):
            raise DataflowError('INVALID_CONTRACT', 'Compilation reserves checkpoint RAM in the original solver')
        self.checkpoint_workspace_bytes = checkpoint_workspace_bytes
        checkpoint = checkpoint_workspace_bytes or 0
        for node in graph.nodes:
            workspace_bytes(node.kernel.configuration)
        # Only occurrences holding this publication workspace govern its phase.
        # An independent collect terminal has no S and cannot turn a v2 grant
        # into an always-resident v1 reservation.
        terminals = [n for n in graph.nodes if FIELD in n.kernel.configuration]
        self.bytes = max((workspace_bytes(n.kernel.configuration) for n in terminals), default=0)
        self.scoped = bool(self.bytes) and all(phased(n.kernel.configuration) for n in terminals)
        occurrences = {n.occurrence_id for n in terminals}
        self.stages = frozenset(s.stage_id for s in stages if occurrences.intersection(s.occurrences))
        if type(operator_workspace_bytes) is not int or not 0 <= operator_workspace_bytes < 2**63:
            raise DataflowError('INVALID_CONTRACT', 'Operator verification requires finite serial workspace bytes')
        # Both borrowers use the original exclusive operation lane. Business,
        # retained heads and publication S still coexist with this one peak.
        self.operation_bytes = max(driver_workspace_bytes(graph), operator_workspace_bytes)
        base = control_base_capacity(bounds, operation_bytes=self.operation_bytes)
        if declared is not None and self.bytes:
            # The selected layout seals its driver grant inside control_reserved_bytes.
            selected = declared - base - checkpoint
            if not 0 < selected <= self.bytes:
                raise DataflowError('INVALID_CONTRACT', 'publication reservation exceeds original graph range')
            self.bytes = selected
            for node in terminals:
                with_publication_workspace(node.kernel, self.bytes)
        self.maximum = base + self.bytes + checkpoint if declared is None else declared
        if self.maximum != base + self.bytes + checkpoint:
            raise DataflowError('INVALID_CONTRACT', 'Control reservation differs from its sealed C/O/S/H composition')
        self.base = base

    @classmethod
    def from_physical(cls, graph, physical):
        """Interpret every operation owner from the same original sealed plan."""
        return cls(graph, physical.stages, physical.bounds,
            declared=physical.residency.control_reserved_bytes,
            checkpoint_workspace_bytes=physical.residency.checkpoint_workspace_bytes,
            operator_workspace_bytes=(getattr(physical, 'operator_checkpoint', None) or {}).get('driver_workspace_bytes', 0))

    def reserved(self, active, *, publishing=False):
        return self.base + (self.checkpoint_workspace_bytes or 0) + (self.bytes if publishing or not self.scoped
                            or self.stages.intersection(active) else 0)

    def admit(self, active, resident, maximum, *, publishing=False):
        if resident + self.reserved(active, publishing=publishing) > maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'publication and physically resident workers exceed the original memory budget')


def graph_workspace_bytes(graph):
    values = [workspace_bytes(node.kernel.configuration) for node in graph.nodes
              if FIELD in node.kernel.configuration]
    # The original CommitCoordinator prepares native sinks serially. No new
    # parallel publication executor may multiply this one reservation.
    return max(values, default=0)
