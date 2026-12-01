"""Side-effect-free facts extracted from actual native plan objects.

No expected report, candidate callback, property or repr participates in these
descriptions. Unknown operation subclasses do not inherit checked authority.
"""
from demiflow.data.runtime_contract import RuntimeContractError


def execution_instances(nodes, edges, actions, *, maximum=1024, value_edges=()):
    """Bounded preorder occurrences, retaining repeated inputs and action reuse."""
    by_id = {node['id']: node for node in nodes}
    parents = {identity: [] for identity in by_id}
    for edge in sorted(edges, key=lambda item: item['port']):
        parents[edge['to']].append(edge['from'])
    for edge in value_edges:
        if by_id[edge['from']].get('kind') == 'fit':
            parents[edge['to']].append(edge['from'])
    instances = []
    for action in actions:
        counts, pending = {}, [(action, 0)]
        while pending:
            identity, depth = pending.pop()
            if depth > 128 or len(instances) >= maximum:
                raise ValueError('Execution observation reservation exceeds depth/count/byte budget')
            occurrence = counts.get(identity, 0)
            if by_id[identity].get('kind') == 'fit' and occurrence:
                continue
            counts[identity] = occurrence + 1
            reuse = identity != action and by_id[identity]['role'] == 'bridge'
            instances.append({'action_id': action, 'node_id': identity, 'occurrence': occurrence,
                              'mode': 'reuse' if reuse else 'execute'})
            if not reuse:
                pending.extend((child, depth + 1) for child in reversed(parents[identity]))
    return instances


def source_facts(source):
    from demiflow.data.sources import DatasourceSource, KeyedSource, LanceSource, MaterializedSource, UnionSource
    from demiflow.lance.model import LanceScanSpec

    if type(source) is LanceSource:
        query = source.query
        if type(query) is not LanceScanSpec or source.native_options is not None:
            raise RuntimeContractError('Unknown native scan contract')
        if query.storage_options:
            raise RuntimeContractError('External storage options have no managed binding')
        names = ('uri', 'version', 'filter', 'limit', 'batch_size', 'batch_readahead', 'fragment_readahead')
        arguments = {name: getattr(query, name) for name in names}
        arguments.update(columns=list(query.columns), projection=dict(query.projection))
        return {'kind': 'read_table', 'arguments': arguments, 'inputs': 0}
    if type(source) is KeyedSource and source.kind == 'join':
        arguments = {name: getattr(source, name) for name in ('how', 'suffix', 'chunk_bytes')}
        arguments.update(on=list(source.on), right_on=list(source.right_on))
        return {'kind': 'join', 'arguments': arguments, 'inputs': 2}
    if type(source) is KeyedSource and source.kind == 'groups':
        return {'kind':'group_batches','arguments':dict(on=list(source.on),max_rows=source.max_rows,
                output=source.output,chunk_bytes=source.chunk_bytes),'inputs':1}
    if type(source) is KeyedSource and source.kind == 'reduce':
        return {'kind': 'reduce', 'arguments': {'on': list(source.on), 'initial': source.initial,
                'chunk_bytes': source.chunk_bytes, 'fn_kwargs': dict(source.reducer_kwargs or {})}, 'inputs': 1}
    if type(source) is UnionSource:
        return {'kind': 'union', 'arguments': {'ordered': source.ordered}, 'inputs': len(source.inputs)}
    if type(source) is MaterializedSource:
        return {'kind': 'materialize', 'arguments': {}, 'inputs': 0}
    raise RuntimeContractError('Unknown actual source contract: ' + type(source).__name__)


def operation_capability(operation):
    """Read the operator's neutral category without validating its full identity."""
    from demiflow.execution.compiler_support.dataflow_native import describe_operator
    return describe_operator(operation, projection='capability')


def operation_facts(operation):
    """Seal the exact operator-owned passive identity through its single entry."""
    from demiflow.execution.compiler_support.dataflow_native import describe_operator
    from demiflow.execution.seal.program_identity import describe
    return describe_operator(operation, projection='operation_identity', describe_value=describe)
