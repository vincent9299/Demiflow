"""Pure native contracts for fixed-version Lance resources."""
def normalize_lookup(arguments):
    values = dict(arguments)
    source, on, output = values['source'], values['on'], values['output']
    if not isinstance(source, dict) or set(source) != {'uri', 'version'} or type(source['version']) is not int or source['version'] < 1:
        raise ValueError('Lookup requires a fixed uri/version')
    from demiflow.operators.lookup_contract import lookup_fields
    keys, _ = lookup_fields(on, None, output, values['max_matches'], values['max_bytes'])
    # The internal Lance connector still accepts its native projections. The
    # public map_lookup declaration independently admits only Sequence[str].
    columns = values.get('columns')
    values.update(on=list(keys), columns=list(columns) if isinstance(columns, (tuple, list)) else columns)
    return values


def lookup_resources(arguments):
    return [{'kind': 'table', 'parameter': 'source', 'value': arguments['source']}]


def analyze_lookup(arguments, *, inputs, callables, resources):
    from ..data.flow_contract import scalar, field, require_fields, compatible
    schema, table = inputs[0], resources['source']['fields']
    if arguments['columns'] is not None and (type(arguments['columns']) is not list or not arguments['columns'] or any(type(c) is not str or not c for c in arguments['columns'])):
        raise ValueError('Managed lookup columns require a nonempty list of fields')
    keys = arguments['on']
    require_fields(schema, keys)
    require_fields(table, keys)
    if any(schema[key]['type']['kind'] not in {'str', 'int', 'bool'} or schema[key]['type'].get('nullable')
           or not compatible(schema[key]['type'], table[key]['type']) for key in keys):
        raise ValueError('Lookup requires non-null scalar keys compatible with the fixed table')
    if arguments['output'] in schema:
        raise ValueError('Lookup output would overwrite an input field')
    columns = arguments['columns'] or list(table)
    require_fields(table, columns)
    result = {**schema, arguments['output']: field({**scalar('list'), 'item': {**scalar('record'), 'fields': {c: table[c] for c in columns}}},
                                                 required=arguments.get('when') is None)}
    return {'fields': result, 'cardinality': 'one', 'order': 'preserved', 'driver': 'stream',
            'kind': 'async_map', 'callable_form': 'awaitable', 'placement': 'inline', 'scope': 'stage',
            'native': {'contract': 'demiflow.lookup_lance', 'arguments': arguments},
            'resources': [{'kind': 'table', 'access': 'read', 'value': arguments['source']}],
            'reserved_bytes': 8 * 1024**2 + 2 * arguments['max_bytes'],
            'stream_arguments': {'concurrency': arguments.get('concurrency', 1), 'queue_depth': arguments.get('queue_depth', 1), 'catch': [], 'label': 'lookup_' + arguments['output'], 'execution': 'inline', 'hard_timeout': None}}


def lookup_facts(actor):
    from demiflow.execution.seal.program_identity import describe
    arguments = normalize_lookup({name: getattr(actor, name)
        for name in ('source', 'on', 'columns', 'output', 'max_matches', 'max_bytes')})
    return {'contract': 'demiflow.lookup_lance', 'arguments': dict(arguments, when=describe(actor.when))}








def lookup_declaration(actor, target):
    from demiflow.operators.lookup import LanceLookup
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    declaration = normalize_lookup({name: getattr(actor, name)
        for name in ('source', 'on', 'columns', 'output', 'max_matches', 'max_bytes')})
    if target is not actor and getattr(target, '__func__', None) is not LanceLookup.__call__:
        raise DataflowError('INVALID_CONTRACT', 'Lookup must bind the native lookup callable')
    if actor.table is not None:
        raise DataflowError('INVALID_CONTRACT', 'Lookup requires an unstarted fixed-version declaration')
    return dict(declaration, when=actor.when)


def vector_search_declaration(actor):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    if (actor._dataset is not None or actor._vector_type is not None or actor._version is not None
            or actor._queries or actor._hits):
        raise DataflowError('INVALID_CONTRACT', 'Vector search requires an unstarted declaration')
    return {**actor.spec, 'query': actor.query, 'output': actor.output, 'label': actor.label}


def vector_search_facts(operation):
    from demiflow.data.runtime_contract import RuntimeContractError
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.lance.search import VectorSearch
    target = operation.callable.target
    actor = getattr(target, '__self__', None)
    if (type(actor) is not VectorSearch or getattr(target, '__func__', None) is not VectorSearch.__call__
            or actor.spec != operation.search_spec or actor.query != operation.query
            or actor.output != operation.output or actor.options != operation.search_spec.get('options')
            or actor.filter_column != operation.search_spec.get('filter_column')):
        raise RuntimeContractError('VectorSearch actor differs from its declared plan')
    spec = dict(operation.search_spec)
    storage = spec.get("storage_options") or {}
    # Reference storage options by bounded identity; never copy credential
    # material into the permanent plan fact.
    spec["storage_options"] = {"sha256": identity(sorted(storage.items())),
                               "keys": sorted(storage)}
    return {'contract': 'demiflow.search_vectors',
            'arguments': dict(spec, query=operation.query, output=operation.output)}
