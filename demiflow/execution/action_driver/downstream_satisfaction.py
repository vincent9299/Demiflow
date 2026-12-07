"""R4: join original Limit facts and 11's closed demand projection.

No new evidence authority lives here. Local origins were authenticated at the
09 event boundary; retired origins remain in 11's versioned original demand
state. The driver proves graph coverage before asking for an actual frontier.
"""
from types import MappingProxyType
from ..contracts.dataflow import PartitionWork, thaw_json
from ..contracts.dataflow_errors import DataflowError
from ..exchange.streams import exchange_stream_targets, exchange_stream_producers


def frozen(value):
    """Freeze already bounded driver-owned metadata before public handoff."""
    if isinstance(value, dict) or isinstance(value, MappingProxyType):
        return MappingProxyType({k:frozen(v) for k,v in value.items()})
    if isinstance(value, (tuple,list)):
        return tuple(frozen(v) for v in value)
    return value


def typed_evidence(ex, evidence):
    """Reconstruct original works through16's public codec, without rebinding."""
    from ..exchange.demand_evidence import freeze_evidence
    return freeze_evidence({key: evidence[key] for key in ('origins', 'demand_edges')},
                           bounds=ex._bounds)


def wire_evidence(ex, evidence):
    """Use the original closed PartitionWork payload in16's JSON authority."""
    import json
    from ..contracts.dataflow_codec import encode_wire
    def work(value):
        return json.loads(encode_wire(value, type_name='PartitionWork', bounds=ex._bounds))['payload']
    return dict(origins=[dict(o, work=work(o['work'])) for o in evidence['origins']],
        demand_edges=[dict(row, consumer_work=work(row['consumer_work']))
                      for row in evidence['demand_edges']])


def port_key(port):
    return port['occurrence_id'], port['input_port'] or ''



def merge(*values):
    origins, edges = {}, {}
    for value in values:
        for origin in value['origins']:
            key = origin['satisfaction']['satisfaction_id']
            if key in origins and origins[key] != origin:
                raise DataflowError('FENCED', 'Demand changed an authenticated original Limit')
            origins[key] = origin
        for edge in value['demand_edges']:
            stream = edge['stream']
            key = (stream['edge_id'], stream['producer_partition'], stream['target_partition'],
                   stream['route_epoch'], edge['consumer_work'].work_id, edge['consumer_assignment_epoch'])
            if key in edges and edges[key] != edge:
                raise DataflowError('FENCED', 'Demand changed an original consumer closure')
            edges[key] = edge
    return dict(origins=[origins[k] for k in sorted(origins)],
                demand_edges=[edges[k] for k in sorted(edges)])


def walk(start, key, expand, combine):
    """Finite DAG evaluation without recursion or exponential shared paths."""
    memo, active, stack = {}, set(), [(start,None)]
    while stack:
        state,children=stack.pop();identity=key(state)
        if identity in memo:continue
        if children is not None:
            memo[identity]=combine([memo[key(child)] for child in children])
            active.remove(identity)
            continue
        if identity in active:
            raise DataflowError('FENCED','Demand contains a circular source chain')
        value,children=expand(state)
        if children is None:
            memo[identity]=value
            continue
        active.add(identity);stack.append((state,children))
        stack.extend((child,None) for child in reversed(children) if key(child) not in memo)
    return memo[key(start)]


class DemandProof:
    """Check all branches against the sealed graph, including intermediate works."""
    def __init__(self, ex, evidence):
        from ..contracts.work_satisfaction import freeze_work_satisfaction
        self.ex, self.evidence = ex, evidence
        self.stages = {s.stage_id: s for s in ex._physical.stages}
        self.nodes = {n.occurrence_id: n for n in ex._graph.nodes}
        self.edges = {e.edge_id: e for e in ex._graph.edges}
        self.specs = {s.edge_id: s for s in ex._physical.exchanges}
        self.origins, self.rows = {}, {}
        if set(evidence) != {'origins', 'demand_edges'}:
            raise DataflowError('INVALID_CONTRACT', 'Demand evidence must have its frozen closed fields')
        bound = max(1, len(self.nodes)) * ex._bounds.max_partitions
        if len(evidence['origins']) > bound or len(evidence['demand_edges']) > max(1,len(self.edges)) * ex._bounds.max_partitions**2:
            raise DataflowError('BUDGET_EXCEEDED', 'Demand exceeds its original graph membership')
        for origin in evidence['origins']:
            if set(origin) != {'run_id','allocation_id','boot_id','work','satisfaction'}:
                raise DataflowError('INVALID_CONTRACT', 'Demand origin changed its closed fields')
            value = freeze_work_satisfaction(origin['satisfaction'], bounds=ex._bounds)
            work = origin['work']; stage = self.stage(work)
            node = self.nodes.get(value.get('occurrence_id'))
            if (value['schema'] != 'demiflow.work_satisfaction.v2' or value['kind'] != 'local_limit'
                    or origin['run_id'] != ex._run_id() or not origin['allocation_id'] or not origin['boot_id']
                    or value['work_id'] != work.work_id or value['action_id'] != ex._graph.action_id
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
                    or stream['route_epoch'] != spec.route_epoch or work.partition_id != stream['target_partition']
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
        if type(work) is not PartitionWork:
            raise DataflowError('FENCED', 'Demand must retain its original typed work')
        stage = self.stages.get(work.stage_id)
        if stage is None or work.partition_id not in stage.partitions:
            raise DataflowError('FENCED', 'Demand work is outside its sealed stage')
        return stage

    def cover(self, work, epoch, port, allowed, active, *, used_rows=None):
        def key(state):
            work, epoch, port, allowed = state
            return work.work_id,epoch,port,tuple(sorted(allowed))
        def expand(state):
            work, epoch, port, allowed = state
            for sid in sorted(allowed):
                origin=self.origins[sid];value=origin['satisfaction']
                if (origin['work']==work and value['assignment_epoch']==epoch and port in
                        {(p['occurrence_id'],p['input_port']) for p in value['satisfied_ports']}):
                    return {sid},None
            outgoing=[e for e in self.edges.values() if e.producer==port[0]]
            if port[0] in self.ex._graph.terminals or not outgoing:
                return None,None
            stage=self.stage(work);children=[]
            for edge in outgoing:
                if edge.consumer in stage.occurrences:
                    children.append((work,epoch,(edge.consumer,edge.input_port),allowed))
                else:
                    spec=self.specs.get(edge.edge_id)
                    if spec is None:return None,None
                    for target in exchange_stream_targets(spec,work.partition_id):
                        row=self.rows.get((edge.edge_id,work.partition_id,target))
                        if row is None or not set(row['origin_ids'])<=allowed:return None,None
                        if used_rows is not None:
                            used_rows.add((edge.edge_id,work.partition_id,target))
                        children.append((row['consumer_work'],row['consumer_assignment_epoch'],
                                         (edge.consumer,edge.input_port),set(row['origin_ids'])))
            return None,children
        def combine(values):
            return None if any(v is None for v in values) else set().union(*values)
        return walk((work,epoch,port,allowed),key,expand,combine)

    def output(self, edge_id, producer, allowed=None, active=None, *, used_rows=None):
        spec = self.specs.get(edge_id)
        if spec is None:
            return None
        result = set(); edge = self.edges[edge_id]
        for target in exchange_stream_targets(spec,producer):
            row = self.rows.get((edge_id,producer,target))
            if row is None or allowed is not None and not set(row['origin_ids']) <= allowed:
                return None
            if used_rows is not None:
                used_rows.add((edge_id,producer,target))
            found = self.cover(row['consumer_work'],row['consumer_assignment_epoch'],
                (edge.consumer,edge.input_port),set(row['origin_ids']),active or set(),used_rows=used_rows)
            if found != set(row['origin_ids']):
                return None
            result.update(found)
        return result


def input_evidence(ex, work, port, values, *, original_owner=None):
    """Collect current local origins and only complete 11 output projections."""
    ex._control_residency.reserve_retained((work, values), copies=4)
    stage = next(s for s in ex._physical.stages if s.stage_id == work.stage_id)
    owner = ex._phase_work_assignments[work.work_id] if original_owner is None else original_owner
    edges = tuple(ex._graph.edges)
    specs = {s.edge_id:s for s in ex._physical.exchanges}
    def key(state):
        return state if isinstance(state,tuple) else port_key(state)
    def expand(state):
        if isinstance(state,tuple):
            spec=specs.get(state[1])
            evidence=None if spec is None else ex._exchange.output_demand_evidence(spec,work.partition_id)
            if evidence is not None:
                ex._control_residency.reserve_retained(evidence,copies=4)
                evidence=typed_evidence(ex,evidence)
                # 11 retains every upstream of a closed consumer. Carry only
                # this producer's real downstream paths into its stop proof.
                proof, used_rows = DemandProof(ex,evidence), set()
                origins = proof.output(state[1],work.partition_id,used_rows=used_rows)
                if origins is None:
                    raise DataflowError('FENCED','Output demand omits a sealed consumer branch')
                evidence = dict(origins=[proof.origins[sid] for sid in sorted(origins)],
                    demand_edges=[proof.rows[row] for row in sorted(used_rows)])
            return evidence,None
        k=port_key(state)
        for value in values:
            if value['kind']=='local_limit' and k in {port_key(p) for p in value['satisfied_ports']}:
                return dict(origins=[dict(run_id=ex._run_id(),allocation_id=owner[0],boot_id=owner[1],
                    work=work,satisfaction=value)],demand_edges=[]),None
            if value['kind']=='downstream_satisfied' and k in {port_key(p) for p in value['affected_inputs']}:
                return typed_evidence(ex,value),None
        outgoing=[e for e in edges if e.producer==state['occurrence_id']]
        if state['occurrence_id'] in ex._graph.terminals or not outgoing:return None,None
        children=[dict(occurrence_id=e.consumer,input_port=e.input_port) if e.consumer in stage.occurrences
                  else ('output',e.edge_id) for e in outgoing]
        return None,children
    def combine(parts):
        return None if any(v is None for v in parts) else merge(*parts)
    return walk(port,key,expand,combine)


def publish_inputs(ex, work, value):
    """Hand 11 exact original closure facts before upstream authorization."""
    values = tuple(ex._work_satisfactions[work.work_id].values())
    ports = {port_key(p):p for p in (*value.get('satisfied_ports',()),*value['affected_inputs'])}
    for port in ports.values():
        for edge in ex._graph.edges:
            if (edge.consumer,edge.input_port) != (port['occurrence_id'],port['input_port']):
                continue
            spec = next((s for s in ex._physical.exchanges if s.edge_id==edge.edge_id),None)
            if spec is None:
                continue
            original = getattr(ex, '_restored_input_demands', {}).get((edge.edge_id, work.partition_id))
            if original is None and getattr(ex._physical, 'operator_checkpoint', None) is not None:
                # Phase rotation may obtain a new local report before its
                # final head settles. The original 11 closure keeps the birth
                # already used by its upstream; a retry cannot replace it.
                for producer in exchange_stream_producers(spec, work.partition_id):
                    saved = ex._exchange.output_demand_evidence(spec, producer)
                    if saved is not None:
                        typed = typed_evidence(ex, saved)
                        original = next((row['consumer_work'] for row in typed['demand_edges']
                            if row['stream']['edge_id'] == edge.edge_id
                            and row['stream']['target_partition'] == work.partition_id), None)
                        break
            if original is not None:
                if original != work:
                    raise DataflowError('FENCED', 'Recovered demand changed its original consumer work')
                # The ACKed closure already belongs to 11. A fresh local
                # report authorizes this physical assignment's completion;
                # it cannot replace the old proof used to stop its producer.
                for target, command in ex._exchange.close_satisfied_outputs(spec, ex._by_partition):
                    target.send_business(command)
                    ex._idle.discard(target.worker_identity[0])
                continue
            evidence = input_evidence(ex,work,port,values)
            if evidence is None:
                continue  # A shared live branch still owns this physical input.
            epoch = ex._phase_work_assignments[work.work_id][2]
            rows = [dict(stream=dict(kind='edge',edge_id=edge.edge_id,producer_partition=p,
                        target_partition=work.partition_id,route_epoch=spec.route_epoch),
                    consumer_work=work,consumer_assignment_epoch=epoch,
                    origin_ids=sorted(o['satisfaction']['satisfaction_id'] for o in evidence['origins']))
                    for p in exchange_stream_producers(spec,work.partition_id)]
            evidence = merge(evidence,dict(origins=[],demand_edges=rows))
            DemandProof(ex,evidence)
            ex._exchange.record_input_satisfied(edge.edge_id,work.partition_id,evidence=frozen(evidence))
            for target, command in ex._exchange.close_satisfied_outputs(spec,ex._by_partition):
                target.send_business(command)
                ex._idle.discard(target.worker_identity[0])


def advance(ex):
    """Request each newly closed port set once; actual poll replies grant nothing."""
    from .work_satisfaction import request_terminal_frontier
    if not any(n.kernel.kind == 'LimitOp' for n in ex._graph.nodes):
        return
    for work_id in tuple(getattr(ex,'_started_works',())):
        if work_id in ex._pending_completions:
            continue
        work = ex._works[work_id]; owner = ex._phase_work_assignments.get(work_id)
        endpoint = None if owner is None else ex._endpoints.get(owner[0])
        if endpoint is None or endpoint.logical_worker_identity[1] != (work_id,owner[2]):
            continue
        stage = next(s for s in ex._physical.stages if s.stage_id==work.stage_id)
        values = tuple(ex._work_satisfactions.get(work_id,{}).values())
        closed = {port_key(p) for value in values for p in value['affected_inputs']}
        for (key,_),item in ex._demand_frontier_requests.items():
            if key==work_id:closed.update(port_key(p) for p in item['ports'])
        ports = {port_key(dict(occurrence_id=s,input_port=None)):dict(occurrence_id=s,input_port=None)
                 for s in stage.occurrences if s in ex._graph.sources}
        for edge in ex._graph.edges:
            if edge.consumer in stage.occurrences and edge.producer not in stage.occurrences:
                port=dict(occurrence_id=edge.consumer,input_port=edge.input_port);ports[port_key(port)]=port
        selected, evidence = [], []
        for key,port in sorted(ports.items()):
            if key in closed:continue
            proof = input_evidence(ex,work,port,values)
            if proof is not None and proof['origins']:
                selected.append(port);evidence.append(proof)
        if selected:
            request_terminal_frontier(ex,endpoint,work,owner[2],
                demand=dict(ports=selected,evidence=merge(*evidence)))
    for item in tuple(ex._demand_frontier_requests.values()):
        if item['command']['work_id'] in ex._pending_completions:
            continue  # Natural completion won before this request was admitted.
        if item.get('authorized') is None:
            if item.get('event') is None:
                if not item.get('sent'):
                    endpoint=ex._endpoints[item['command']['allocation_id']]
                    try:
                        endpoint.request_work_frontier(work_id=item['command']['work_id'],
                            assignment_epoch=item['command']['assignment_epoch'],request_id=item['command']['request_id'])
                    except DataflowError as error:
                        if error.code != 'CAPACITY_PENDING' or not error.retryable:
                            raise
                    else:
                        item['sent']=True
            else:
                authorize(ex,item)


def authorize(ex, item):
    from ..contracts.work_satisfaction import (make_work_satisfaction,validate_work_satisfaction_owner,
        validate_work_satisfaction_replay,work_satisfied_command)
    event = item['event'];work=ex._works[event.work_id];owner=ex._phase_work_assignments.get(work.work_id)
    if owner != (event.allocation_id,event.boot_id,event.assignment_epoch):
        raise DataflowError('FENCED','Downstream frontier lost its dispatched original owner')
    endpoint=ex._endpoints[event.allocation_id]
    prior=item.get('value')
    if prior is None:
        # Recheck the original closed demand before consuming this real reply.
        proof=DemandProof(ex,item['evidence'])
        fields=work
        for port in item['ports']:
            if proof.cover(fields,owner[2],(port['occurrence_id'],port['input_port']),set(proof.origins),set()) is None:
                raise DataflowError('FENCED','Downstream authorization lost a shared branch')
        raw=dict(schema='demiflow.work_satisfaction.v3',kind='downstream_satisfied',
            action_id=ex._graph.action_id,plan_id=ex._physical.plan_id,plan_revision=ex._physical.plan_revision,
            work_id=work.work_id,assignment_epoch=owner[2],affected_inputs=item['ports'],
            boundary_frontier=item['reply']['boundary_frontier'],**wire_evidence(ex,item['evidence']))
        value=make_work_satisfaction(raw,bounds=ex._bounds)
        value=validate_work_satisfaction_owner(value,assignment=endpoint.execution_view().assignment,
            work=work,assignment_epoch=owner[2],bounds=ex._bounds)
        previous=ex._work_satisfactions.get(work.work_id,{}).get(value['satisfaction_id'])
        value=validate_work_satisfaction_replay(previous,value,bounds=ex._bounds)
        ex._control_residency.reserve_retained(value,copies=4)
        ex._work_satisfactions.setdefault(work.work_id,{})[value['satisfaction_id']]=value
        item['value']=value
    else:value=prior
    command=work_satisfied_command(value,run_id=ex._run_id(),allocation_id=owner[0],boot_id=owner[1],
        work=work,assignment_epoch=owner[2],bounds=ex._bounds)
    endpoint.send_business(command);endpoint.flush_business()
    publish_inputs(ex,work,value)
    item['authorized']=value
    return value


def restore_demands(ex):
    """Restore only 11's typed projection of 13's current authenticated cut."""
    image=ex._restore_image
    if image is None or not any(n.kernel.kind=='LimitOp' for n in ex._graph.nodes):
        return
    if not ex._checkpoint.is_latest_image(image):
        raise DataflowError('FENCED','Demand recovery requires the original current ACK')
    from ..exchange.dataflow_channels import read_cut_demand_evidence
    projections=[]
    for contribution in image.contributions:
        evidence=read_cut_demand_evidence(contribution,physical=ex._physical,store=ex._store,
            bounds=ex._bounds,material_roots=image.material_roots)
        if evidence is not None:
            ex._control_residency.reserve_retained(evidence,copies=4)
            projections.append(typed_evidence(ex,evidence))
    if not projections:
        return  # Old boolean closure cannot produce a cross-work origin.
    # Match11's whole original-cut merge, including when DurableResidency has
    # already restored that ledger. Per-contribution subsets must not replace
    # a previously authenticated shared-consumer proof under the same key.
    evidence=merge(*projections)
    DemandProof(ex,evidence)
    inputs={(row['stream']['edge_id'],row['stream']['target_partition']) for row in evidence['demand_edges']}
    for edge,consumer in sorted(inputs):
        ex._exchange.record_input_satisfied(edge,consumer,evidence=frozen(evidence))
    # This is an index of the exact authenticated input facts just installed
    # through 11, not a second source of stop permission or completed work.
    restored = {(row['stream']['edge_id'], row['stream']['target_partition']): row['consumer_work']
                for row in evidence['demand_edges']}
    ex._control_residency.reserve_retained(restored)
    ex._restored_input_demands = restored


def restore_operator_demands(ex, work, projections):
    """Restore 11 closures from 13's pinned, validated independent heads.

    These facts keep their historical work birth. They are never resent as
    authority for a new Worker, and neither assert input consumption nor EOF.
    """
    restored = getattr(ex, '_restored_input_demands', {})
    specs = {spec.edge_id: spec for spec in ex._physical.exchanges}
    edges = {edge.edge_id: edge for edge in ex._graph.edges}

    def record(edge_id, consumer, original_work, evidence):
        key = edge_id, consumer
        if key in restored:
            if restored[key] != original_work:
                raise DataflowError('FENCED', 'Selected demand changed its original consumer work')
            return
        ex._control_residency.reserve_retained((key, original_work, evidence), copies=4)
        ex._exchange.record_input_satisfied(edge_id, consumer, evidence=evidence)
        restored[key] = original_work

    for item in projections:
        proof = item['proof']
        for fact in proof['satisfactions']:
            if fact['kind'] == 'consumer_close':
                rows = fact['accepted_rows']
                prior = getattr(ex, '_terminal_close_rows', None)
                if prior is not None and prior != rows:
                    raise DataflowError('FENCED', 'Selected heads disagree on original consumer close')
                ex._terminal_close_rows = rows
        if proof['outputs'] is not None:
            evidence = typed_evidence(ex, proof['outputs'])
            DemandProof(ex, evidence)
            for row in evidence['demand_edges']:
                stream = row['stream']
                record(stream['edge_id'], stream['target_partition'], row['consumer_work'], evidence)
        origin = proof['candidate']['origin']
        owner = origin['allocation_id'], origin['boot_id'], origin['assignment_epoch']
        for edge_id in item['closed_inputs']:
            spec = specs.get(edge_id)
            if spec is None:
                continue  # Fused logical inputs have no 11 transport owner.
            if (edge_id, work.partition_id) in restored:
                continue
            edge = edges[edge_id]
            port = dict(occurrence_id=edge.consumer, input_port=edge.input_port)
            evidence = input_evidence(ex, work, port, proof['satisfactions'], original_owner=owner)
            if evidence is not None:
                rows = [dict(stream=dict(kind='edge', edge_id=edge_id, producer_partition=p,
                    target_partition=work.partition_id, route_epoch=spec.route_epoch), consumer_work=work,
                    consumer_assignment_epoch=owner[2],
                    origin_ids=sorted(o['satisfaction']['satisfaction_id'] for o in evidence['origins']))
                    for p in exchange_stream_producers(spec, work.partition_id)]
                evidence = merge(evidence, dict(origins=[], demand_edges=rows))
                DemandProof(ex, evidence)
            elif not any(fact['kind'] in ('action_take', 'consumer_close') for fact in proof['satisfactions']):
                raise DataflowError('FENCED', 'Selected closed input lost its original demand proof')
            record(edge_id, work.partition_id, work, None if evidence is None else frozen(evidence))
    ex._restored_input_demands = restored
