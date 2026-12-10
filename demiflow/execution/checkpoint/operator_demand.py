"""Bind original directed stop authority to one independently final unit."""
from ..contracts.dataflow import ArtifactRef
from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_demand import MEDIA, decode_operator_demand


def validate_demand(manifest, runtime, *, graph, physical, store, bounds, workspace, authorize=None):
    """Read retained original authority; never request another capture round.

    Live saves additionally compare the immutable facts with 03's existing
    authorization table. Selected heads have already passed that check under
    their original fence. This projection grants neither EOF nor consumption.
    """
    completion = manifest['completion']
    demand = completion is not None and completion['reason'] == 'demand_satisfied'
    closed = runtime['closed_inputs'] or runtime['closed_outputs']
    proof = manifest['state_refs'].get('demand')
    if not demand and not closed and proof is None:
        return None
    if completion is not None and not demand or not closed:
        raise DataflowError('FENCED', 'Stop evidence changed its original closed runtime')
    if graph is None or physical is None or demand and len(completion['evidence_refs']) != 1:
        raise DataflowError('FENCED', 'Independent demand requires its original sealed graph and evidence')
    if demand:
        final_proof = completion['evidence_refs'][0]
        if proof is not None and proof != final_proof:
            raise DataflowError('FENCED', 'Final demand changed its original local evidence')
        proof = final_proof
    if proof is None:
        raise DataflowError('FENCED', 'Closed operator lacks confirmed demand evidence')
    reference = ArtifactRef(**proof)
    if reference.media_type != MEDIA:
        raise DataflowError('FENCED', 'Independent demand changed its original typed evidence')
    from .operator_validation import _read_value, _hold
    value = _read_value(reference, store=store, bounds=bounds, decoder=decode_operator_demand, workspace=workspace)
    if value['candidate'] != manifest['candidate']:
        raise DataflowError('FENCED', 'Demand evidence changed its exact local candidate')
    with _hold(workspace, value):
        facts = value['satisfactions']
        output_evidence = value.get('outputs')
        if authorize is not None:
            authorize(manifest['candidate'], facts, output_evidence)
        unit = manifest['candidate']['unit']
        occurrence = unit['occurrence_id']
        stage = next(stage for stage in physical.stages if occurrence in stage.occurrences)
        local = set(stage.occurrences)
        permitted = set()
        for fact in facts:
            if fact['plan_id'] != physical.plan_id:
                raise DataflowError('FENCED', 'Demand evidence changed its sealed plan')
            permitted.update((p['occurrence_id'], p['input_port']) for p in fact['affected_inputs'])
            permitted.update((p['occurrence_id'], p['input_port']) for p in fact.get('satisfied_ports', ()))
        edges = {edge.edge_id: edge for edge in graph.edges}
        closed_edges = set()
        if output_evidence is not None:
            from ..exchange.demand_graph import SealedDemand
            directed = SealedDemand(output_evidence, physical=physical, graph=graph,
                bounds=bounds, run_id=unit['run_id'])
            closed_edges = {edge.edge_id for edge in graph.edges if edge.producer in local
                            and directed.output(edge.edge_id, unit['partition_id'])}
        outgoing = {node: [] for node in local}
        for edge in graph.edges:
            if edge.producer in outgoing:
                outgoing[edge.producer].append(edge)
        # Resolve each local edge once; a shared DAG or a long legal chain
        # must not multiply recursive walks or consume the Python call stack.
        from collections import deque
        waiting, predecessors = {}, {}
        for node, branches in outgoing.items():
            waiting[node] = sum(edge.edge_id not in closed_edges and
                               (edge.consumer, edge.input_port) not in permitted for edge in branches)
            for edge in branches:
                if edge.edge_id not in closed_edges and (edge.consumer, edge.input_port) not in permitted:
                    predecessors.setdefault(edge.consumer, []).append(node)
        ready = deque(node for node in local if outgoing[node] and waiting[node] == 0)
        closed_nodes = set()
        while ready:
            node = ready.popleft()
            closed_nodes.add(node)
            for parent in predecessors.get(node, ()):
                waiting[parent] -= 1
                if waiting[parent] == 0:
                    ready.append(parent)

        def withdrawn(node, port):
            return (node, port) in permitted or node in closed_nodes

        if any(edge not in edges or edges[edge].consumer != occurrence
                or not withdrawn(occurrence, edges[edge].input_port) for edge in runtime['closed_inputs']):
            raise DataflowError('FENCED', 'Local completion closes an input outside its original demand authority')
        # Directed authority for all inputs of this unit also authorizes its
        # outgoing computation to cease. Otherwise every closed branch must
        # lead to an explicitly satisfied input in this same original work.
        inputs = [edge for edge in graph.edges if edge.consumer == occurrence]
        stopped = ((occurrence, None) in permitted if unit['scope_kind'] == 'source' else
            bool(inputs) and all(withdrawn(occurrence, edge.input_port) for edge in inputs))
        if any(edge not in edges or edges[edge].producer != occurrence
                or not (edge in closed_edges or stopped or withdrawn(edges[edge].consumer, edges[edge].input_port))
                for edge in runtime['closed_outputs']):
            raise DataflowError('FENCED', 'Local completion closes an output outside its original demand authority')
        if demand and unit['scope_kind'] == 'source' and not manifest['source_cursor']['end_of_input'] and not stopped:
            raise DataflowError('FENCED', 'Source demand cannot manufacture an exhausted input')
        if not closed and not stopped:
            raise DataflowError('FENCED', 'Demand completion has no affected original unit')
        if not demand:
            return value  # A shared live branch retains its own state and progress.
        if any(item['pending'] and item['stream']['edge_id'] not in runtime['closed_inputs']
               for item in manifest['inputs']):
            raise DataflowError('FENCED', 'Unfinished original input lacks directed demand closure')
        # Canceled calls remain pending, never completed. Their closed input
        # authority prevents reexecution. Other ports need their actual EOI.
        finished = {tuple(item) for item in runtime['input_eoi']}
        exchanges = {spec.edge_id: spec for spec in physical.exchanges}
        for edge in inputs:
            if edge.edge_id in runtime['closed_inputs']:
                continue
            spec = exchanges.get(edge.edge_id)
            producers = (unit['partition_id'],) if spec is None else spec.producer_partitions
            if any((edge.edge_id, producer) not in finished for producer in producers):
                raise DataflowError('FENCED', 'Demand completion hides an open original input')
    return value
