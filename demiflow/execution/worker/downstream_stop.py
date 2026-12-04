"""Recheck authenticated R4 provenance against the Worker's original sealed graph.

The command channel owns authentication; this pure checker cannot grant a
closure. In particular it never treats an output-stop boolean as evidence.
"""
from ..contracts.dataflow_errors import DataflowError
from ..exchange.streams import exchange_stream_targets

class SealedDemand:
    """Check all branches against the sealed graph, including intermediate works."""
    def __init__(self, ex, evidence):
        from ..contracts.work_satisfaction import freeze_work_satisfaction
        self.ex, self.evidence = ex, evidence
        self.stages = {s.stage_id: s for s in ex._physical.stages}
        self.nodes = {n.occurrence_id: n for n in ex._graph.nodes}
        self.edges = {e.edge_id: e for e in ex._graph.edges}
        self.specs = {s.edge_id: s for s in ex._physical.exchanges}
        self.origins, self.rows = {}, {}
        self._coverage = {}
        if set(evidence) != {'origins', 'demand_edges'}:
            raise DataflowError('INVALID_CONTRACT', 'Demand evidence must have its frozen closed fields')
        bound = max(1, len(self.nodes)) * ex.assignment.bounds.max_partitions
        if len(evidence['origins']) > bound or len(evidence['demand_edges']) > max(1,len(self.edges)) * ex.assignment.bounds.max_partitions**2:
            raise DataflowError('BUDGET_EXCEEDED', 'Demand exceeds its original graph membership')
        for origin in evidence['origins']:
            if set(origin) != {'run_id','allocation_id','boot_id','work','satisfaction'}:
                raise DataflowError('INVALID_CONTRACT', 'Demand origin changed its closed fields')
            value = freeze_work_satisfaction(origin['satisfaction'], bounds=ex.assignment.bounds)
            work = origin['work']; stage = self.stage(work)
            node = self.nodes.get(value.get('occurrence_id'))
            if (value['schema'] != 'demiflow.work_satisfaction.v2' or value['kind'] != 'local_limit'
                    or origin['run_id'] != ex.assignment.run_id or not origin['allocation_id'] or not origin['boot_id']
                    or value['work_id'] != work['work_id'] or value['action_id'] != ex._graph.action_id
                    or value['plan_id'] != ex._physical.plan_id or value['plan_revision'] != ex._physical.plan_revision
                    or node is None or node.occurrence_id not in stage.occurrences
                    or node.kernel.kind != 'LimitOp' or node.kernel.configuration['limit'] != value['limit']
                    or value['accepted_rows'] != value['limit']):
                raise DataflowError('FENCED', 'Demand lacks its original declared Limit source')
            ports = {(e.consumer,e.input_port) for e in self.edges.values() if e.consumer == node.occurrence_id}
            if {(p['occurrence_id'],p['input_port']) for p in value['satisfied_ports']} != ports or not ports:
                raise DataflowError('FENCED', 'Demand origin changed its logical Limit inputs')
            key = value['satisfaction_id']
            if key in self.origins:
                raise DataflowError('FENCED', 'Demand repeats an original Limit')
            self.origins[key] = origin
        for row in evidence['demand_edges']:
            if set(row) != {'stream','consumer_work','consumer_assignment_epoch','origin_ids'}:
                raise DataflowError('INVALID_CONTRACT', 'Demand edge changed its closed fields')
            stream, work = row['stream'], row['consumer_work']
            spec, edge = self.specs.get(stream['edge_id']), self.edges.get(stream['edge_id'])
            stage = self.stage(work)
            ids = tuple(row['origin_ids'])
            if (spec is None or edge is None or stream['kind'] != 'edge'
                    or stream['route_epoch'] != spec.route_epoch or work['partition_id'] != stream['target_partition']
                    or stream['target_partition'] not in exchange_stream_targets(spec,stream['producer_partition'])
                    or edge.consumer not in stage.occurrences or not ids or ids != tuple(sorted(set(ids)))
                    or not set(ids) <= self.origins.keys() or type(row['consumer_assignment_epoch']) is not int
                    or row['consumer_assignment_epoch'] <= 0):
                raise DataflowError('FENCED', 'Demand changed its original route, epoch or source set')
            key = (stream['edge_id'],stream['producer_partition'],stream['target_partition'])
            if key in self.rows:
                raise DataflowError('FENCED', 'Demand repeats or replaces an original consumer')
            self.rows[key] = row
        # Validate the table itself, not only whichever target is considered first.
        for row in self.rows.values():
            edge = self.edges[row['stream']['edge_id']]
            actual = self.cover(row['consumer_work'],row['consumer_assignment_epoch'],
                                (edge.consumer,edge.input_port),set(row['origin_ids']),set())
            if actual != set(row['origin_ids']):
                raise DataflowError('FENCED', 'Demand does not completely cover its original consumer')

    def stage(self, work):
        stage = self.stages.get(work['stage_id'])
        if stage is None or work['partition_id'] not in stage.partitions:
            raise DataflowError('FENCED', 'Demand work is outside its sealed stage')
        return stage

    def cover(self, work, epoch, port, allowed, active):
        """Memoized finite graph walk: shared paths are checked once per proof.

        Use an explicit stack so a legal long sealed graph cannot exhaust the
        Python call stack. Every cross-work child retains its exact origin set.
        """
        def key(state):
            work, epoch, port, allowed = state
            return work['work_id'], epoch, port, frozenset(allowed)
        def expand(state):
            work, epoch, port, allowed = state
            for sid in sorted(allowed):
                origin = self.origins[sid]; value = origin['satisfaction']
                if (origin['work'] == work and value['assignment_epoch'] == epoch
                        and port in {(p['occurrence_id'],p['input_port']) for p in value['satisfied_ports']}):
                    return {sid}, None
            outgoing = [edge for edge in self.edges.values() if edge.producer == port[0]]
            if port[0] in self.ex._graph.terminals or not outgoing:
                return None, None
            stage = self.stage(work); children = []
            for edge in outgoing:
                if edge.consumer in stage.occurrences:
                    children.append(((work, epoch, (edge.consumer,edge.input_port), allowed), None))
                    continue
                spec = self.specs.get(edge.edge_id)
                if spec is None:
                    return None, None
                for target in exchange_stream_targets(spec, work['partition_id']):
                    row = self.rows.get((edge.edge_id, work['partition_id'], target))
                    if row is None or not set(row['origin_ids']) <= allowed:
                        return None, None
                    expected = set(row['origin_ids'])
                    children.append(((row['consumer_work'], row['consumer_assignment_epoch'],
                        (edge.consumer,edge.input_port), expected), expected))
            return None, children
        start = work, epoch, port, allowed
        visiting, stack = set(), [(start, None)]
        while stack:
            state, children = stack.pop(); identity = key(state)
            if identity in self._coverage:
                continue
            if children is not None:
                values = [(self._coverage[key(child)], expected) for child, expected in children]
                self._coverage[identity] = (None if any(value is None or expected is not None and value != expected
                    for value, expected in values) else set().union(*(value for value, _ in values)))
                visiting.remove(identity)
                continue
            if identity in visiting:
                raise DataflowError('FENCED', 'Demand contains a circular source chain')
            value, children = expand(state)
            if children is None:
                self._coverage[identity] = value
                continue
            visiting.add(identity); stack.append((state, children))
            stack.extend((child, None) for child, _ in reversed(children) if key(child) not in self._coverage)
        return self._coverage[key(start)]

    def output(self, edge_id, producer, allowed=None, active=None):
        spec = self.specs.get(edge_id)
        if spec is None:
            return None
        result = set(); edge = self.edges[edge_id]
        for target in exchange_stream_targets(spec,producer):
            row = self.rows.get((edge_id,producer,target))
            if row is None or allowed is not None and not set(row['origin_ids']) <= allowed:
                return None
            found = self.cover(row['consumer_work'],row['consumer_assignment_epoch'],
                (edge.consumer,edge.input_port),set(row['origin_ids']),active or set())
            if found != set(row['origin_ids']):
                return None
            result.update(found)
        return result


def validate_downstream_stop(runner, value):
    """No target-side fabricated Limit counters; origins retain their own counts."""
    from ..contracts.dataflow_codec import _project_payload
    proof = SealedDemand(runner.e, dict(origins=value['origins'], demand_edges=value['demand_edges']))
    work, epoch = runner._work_binding
    fields = _project_payload(work, 'PartitionWork', bounds=runner.bounds)
    local = set(next(stage for stage in runner.e._physical.stages if stage.stage_id == work.stage_id).occurrences)
    used = set()
    for port in value['affected_inputs']:
        key = (port['occurrence_id'], port['input_port'])
        node = proof.nodes.get(key[0])
        if (node is None or key[0] not in local or (key[1] is None and node.kind != 'source')
                or key[1] is not None and not any((edge.consumer, edge.input_port) == key for edge in proof.edges.values())):
            raise DataflowError('FENCED', 'Downstream stop targets an undeclared original input')
        found = proof.cover(fields, epoch, key, set(proof.origins), set())
        if not found:
            raise DataflowError('FENCED', 'Downstream stop omits a live shared consumer branch')
        used.update(found)
    if used != set(proof.origins):
        raise DataflowError('FENCED', 'Downstream stop carries an unrelated original Limit')
    # 03 can authorize only an actual fixed frontier returned by this original
    # work. A forged current-looking cursor is not a substitute for its reply.
    if not any(event is not None and event.payload['boundary_frontier'] == value['boundary_frontier']
               for _, event, _ in getattr(runner, '_frontier_requests', {}).values()):
        raise DataflowError('FENCED', "Downstream stop lacks the work's actual reported frontier")


def close_authorized_ports(runner, ports):
    """Run only at the existing common boundary, after original calls exit."""
    from .work_frontier import at_common_boundary, capture_frontier
    from .terminal_stop import validate_satisfaction_boundary
    if not at_common_boundary(runner):
        return False
    current = capture_frontier(runner)
    validate_satisfaction_boundary(runner, current['inputs'])
    for occurrence, port in sorted(ports, key=lambda item: (item[0], item[1] or '')):
        if port is None:
            # Full branch coverage was checked before installing this source
            # permission. Closing each actual output still flushes its real
            # FIFO and preserves the existing drain/physical cleanup protocol.
            for edge in runner._outgoing.get(occurrence, ()):
                runner._close_output(edge.edge_id)
        else:
            runner._close_inputs(occurrence, ports={port})
    return True
