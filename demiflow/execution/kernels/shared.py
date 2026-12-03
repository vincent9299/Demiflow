"""Worker-local shared actor ownership authenticated by the original graph."""
from demiflow.execution.contracts.dataflow import PartitionWork, shared_binding
from demiflow.execution.operator_bindings.dataflow_model_factory import operator_owner_facts, shared_operator_state


from collections.abc import Mapping
from demiflow.execution.contracts.dataflow_errors import DataflowError


class _SharedResources:
    """Resource lifecycles on the already authenticated shared actor base.

    Each occurrence retains its own explicit graph and work-bound authorization;
    no resource is promoted to semantic actor state or shared across work.
    """
    def __init__(self):
        self.members = []
        self.closed = set()
        self.started = 0
        self.create_task = None

    def add(self, resources):
        self.members.append(resources)
        if self.create_task is not None:
            resources.bind_tasks(create_task=self.create_task)

    def bind_tasks(self, *, create_task):
        self.create_task = create_task
        for resources in self.members:
            resources.bind_tasks(create_task=create_task)

    async def astart(self):
        while self.started < len(self.members):
            resources = self.members[self.started]
            self.started += 1
            await resources.astart()

    async def aclose(self):
        failures = []
        for resources in reversed(self.members):
            if id(resources) in self.closed:
                continue
            try:
                await resources.aclose()
            except BaseException as error:
                failures.append(error)
            else:
                self.closed.add(id(resources))
        if failures:
            raise BaseExceptionGroup('Shared actor resources have not physically closed', failures)


class SharedActor:
    """One real lifecycle/event loop, distinct per-occurrence call adapters."""
    def __init__(self, binding, owner, state_adapter=None):
        self.binding, self.owner = binding, owner
        self.state_adapter = state_adapter
        self.base = None
        self.active = set()
        self.restored = set()
        self._resources = None

    def acquire(self, occurrence, target, services, *, timeout, await_calls, lifecycle, resources=None, retain=None):
        from demiflow.execution.kernels.async_instance import AsyncInstance
        if occurrence not in self.binding['members'] or occurrence in self.active:
            raise DataflowError('INVALID_CONTRACT', 'Shared actor occurrence is absent or acquired twice')
        if self.base is not None:
            original = self.base.services
            if (original.work != services.work or original.assignment_epoch != services.assignment_epoch
                    or original.assignment != services.assignment):
                raise DataflowError('FENCED', 'Shared actor resource binding crossed its original work')
            self.base.check_lifecycle()
            if self.base._closed or self.base._stopping.is_set():
                raise DataflowError('FENCED', 'Shared actor original owner has already exited')
        if self.base is None:
            self.base = AsyncInstance(self.owner, services, owner=self.owner, lifecycle=lifecycle)
        view = AsyncInstance(target, services, owner=self.owner, timeout=timeout, await_calls=await_calls)
        view._shared = self
        view._shared_occurrence = occurrence
        view._stopping = self.base._stopping
        self.active.add(occurrence)
        if retain is not None:
            retain(view)
        if resources is not None:
            if self._resources is None:
                self._resources = _SharedResources()
                self.base.bind_resources(self._resources)
            # The base and the occurrence's retained view both exist before
            # any resource hook runs. A failed member cannot strand a resource
            # or close another active occurrence's semantic owner.
            self._resources.add(resources)
        return view

    def start(self):
        if self.base._started:
            if self._resources is not None:
                self.base.resolve(self._resources.astart())
            return
        self.base.start()

    def release(self, occurrence, *, deadline=None):
        self.active.discard(occurrence)
        if not self.active and self.base is not None:
            self.base.close(deadline=deadline)

    def validate_restore(self, occurrence, state):
        """Check membership before hooks; a failed hook retains retry ownership."""
        if occurrence in self.restored or not isinstance(state, Mapping):
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Shared actor restore membership is missing or duplicated')
        if occurrence == self.binding['state_owner']:
            if state.get('mode') == 'shared_owner':
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Shared actor authority image is absent')
        elif state != {'mode': 'shared_owner', 'owner': self.binding['state_owner']}:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Shared actor alias differs from its sealed authority')
        return occurrence == self.binding['state_owner']

    def restoring(self, occurrence, state):
        owner = self.validate_restore(occurrence, state)
        self.restored.add(occurrence)
        return owner


def shared_actors(specs, programs, assignment, *, graph=None, work: PartitionWork):
    """Bind only the explicit current work's sealed shared actor group."""
    allowed = assignment.lease.partition_ids
    if (type(work) is not PartitionWork or work.partition_id not in allowed
            or work.stage_id != assignment.lease.stage_id):
        raise DataflowError('INVALID_CONTRACT', 'Shared actors require their original work and lease')
    stage = next((stage for stage in assignment.stages if stage.stage_id == work.stage_id), None)
    if (stage is None or work.partition_id not in stage.partitions
            or not set(specs) <= set(stage.occurrences)):
        raise DataflowError('INVALID_CONTRACT', 'Shared actor specs differ from their sealed work stage')
    groups = {}
    for occ, spec in specs.items():
        binding = shared_binding(spec.configuration, occ)
        if binding is None:
            continue
        if not set(binding['members']) <= set(specs):
            raise DataflowError('INVALID_CONTRACT', 'Shared actor group is split between worker owners')
        owner, auxiliary = operator_owner_facts(programs[occ].value)
        if spec.configuration.get('shared_auxiliary_state', False) != auxiliary:
            raise DataflowError('CORRUPT_ARTIFACT', 'Shared auxiliary state differs from its trusted adapter')
        group = groups.get(binding['owner'])
        if group is None:
            group = SharedActor(binding, owner, shared_operator_state(binding, programs))
            groups[binding['owner']] = group
        if group.binding != binding or owner is None or group.owner is not owner:
            raise DataflowError('CORRUPT_ARTIFACT', 'Shared program lost its actual actor identity')
    for group in groups.values():
        selected = set(group.binding['members'])
        if graph is not None:
            forward, backward = set(selected), set(selected)
            for seen, reverse in ((forward, False), (backward, True)):
                changed = True
                while changed:
                    changed = False
                    for edge in graph.edges:
                        left, right = (edge.consumer, edge.producer) if reverse else (edge.producer, edge.consumer)
                        if left in seen and right not in seen:
                            seen.add(right); changed = True
            selected = forward & backward
        group.live_members = frozenset(selected)
    return {occ: group for group in groups.values() for occ in group.binding['members']}
