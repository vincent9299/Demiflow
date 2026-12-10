"""Pure native contracts for fixed-version Lance resources."""
def normalize_write_spec(arguments):
    """Validate a passive target with its original constructor; never open it."""
    from .model import LanceWriteSpec
    from .schema import build_schema
    values = dict(arguments)
    schema = values.get('schema')
    if schema is not None:
        if type(schema) is not dict or set(schema) != {'schema_declaration'}:
            raise ValueError('Write schema requires the native schema declaration')
        values['schema'] = build_schema(schema['schema_declaration'])
    spec = LanceWriteSpec(**values)
    value = {name: (list(item) if type(item) is tuple else item)
             for name, item in vars(spec).items() if name != 'schema'}
    value['schema'] = schema
    return {'native_declaration': 'lance_write_spec', 'value': value}


def analyze_write_spec(arguments, *, inputs, callables, resources):
    from ..data.flow_contract import scalar
    return dict(fields={}, driver='pull', cardinality='none', order='preserved',
                value=arguments, value_type=scalar('lance_write_spec'))


def declare_write_spec(target):
    """Attach passive composition facts to the existing target value class."""
    from ..data.flow_contract import flow_api
    return flow_api('declare_lance_write_spec', role='value',
                    normalize=normalize_write_spec, analyze=analyze_write_spec)(target)


def normalize_dataset_write(arguments):
    """Describe a graph write without preparing or authorizing its target."""
    result = dict(arguments)
    if 'target' not in result:
        if 'uri' not in result:
            raise ValueError('Managed graph write requires a declared Lance target')
        # The professional entry is the same passive target constructor plus
        # WriteOp options. It does not introduce another action or write policy.
        declaration = normalize_write_spec({name: result[name] for name in (
            'uri', 'expected_version', 'storage_options', 'mode', 'schema',
            'on', 'update_columns', 'when_not_matched', 'commit_scope') if name in result})
        fields = declaration['value']
        result = dict(target=declaration, mode=fields['mode'],
            on=fields['on'] if fields['mode'] == 'merge' else [],
            when_not_matched=fields['when_not_matched'] or 'error',
            request_policy=None, **{name: result[name] for name in (
                'backend_options', 'when', 'output_ref') if name in result})
    target = result['target']
    if (type(target) is not dict or set(target) != {'native_declaration', 'value'}
            or target['native_declaration'] != 'lance_write_spec'):
        raise ValueError('Passive graph write requires a declared LanceWriteSpec')
    result['target'] = normalize_write_spec(target['value'])
    if result['mode'] not in {'create', 'append', 'overwrite', 'merge'}:
        raise ValueError('Unsupported native graph write mode')
    from .model import LanceWriteSpec
    from .schema import build_schema
    from demiflow.execution.outputs.sinks import check_write_declaration
    fields = dict(result['target']['value'])
    if fields['schema'] is not None:
        fields['schema'] = build_schema(fields['schema']['schema_declaration'])
    target_spec = LanceWriteSpec(**fields)
    on = result.get('on')
    unmatched = result.get('when_not_matched')
    if result['mode'] == 'merge':
        if on is None:
            on = target_spec.on
        if unmatched is None:
            unmatched = target_spec.when_not_matched
    if unmatched is None:
        unmatched = 'error'
    keys = (on,) if type(on) is str else tuple(on or ())
    check_write_declaration(target_spec, mode=result['mode'], on=keys,
                            when_not_matched=unmatched)
    if result['request_policy'] is not None:
        raise ValueError('Lance graph write cannot control each native request attempt')
    result['on'] = list(keys)
    result['when_not_matched'] = unmatched
    return result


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
            'kind': 'map', 'callable_form': 'awaitable', 'placement': 'inline', 'scope': 'stage',
            'native': {'contract': 'demiflow.lookup_lance', 'arguments': {name: arguments.get(name) for name in
                ('source', 'on', 'columns', 'output', 'max_matches', 'max_bytes', 'when')}},
            'resources': [{'kind': 'table', 'access': 'read', 'value': arguments['source']}],
            'reserved_bytes': 8 * 1024**2 + 2 * arguments['max_bytes'],
            'stream_arguments': dict(inputs=None, output=None, outputs=None,
                concurrency=arguments.get('concurrency', 1), queue_depth=arguments.get('queue_depth', 1),
                catch=[], label='lookup_' + arguments['output'], execution='inline', hard_timeout=None,
                callable_scope='stage', row_result='mapping', node_concurrency=arguments.get('node_concurrency'),
                concurrency_group=arguments.get('concurrency_group'))}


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


def vector_search_parameters(arguments):
    """Resolve a cold connector into the original vector actor's parameters."""
    from .model import LanceVectorSource
    from .search import positive_int
    from demiflow.inference import request_policy_reference
    source = arguments['source']
    if type(source) is not LanceVectorSource:
        raise TypeError('map_search_vectors requires a passive LanceVectorSource connector')
    if request_policy_reference(arguments.get('request_policy')) is not None:
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Vector connector cannot control its internal request attempts')
    positive_int(arguments.get('concurrency', 4), 'concurrency')
    if arguments.get('queue_depth') is not None:
        positive_int(arguments['queue_depth'], 'queue_depth')
    return dict(uri=source.uri, version=source.version, vector_column=source.vector_column,
        columns=source.columns, storage_options=source.storage_options,
        query=arguments['query'], output=arguments['output'], top_k=arguments.get('top_k', 20),
        metric=arguments.get('metric'), filter=arguments.get('filter'),
        filter_column=arguments.get('filter_column'), options=arguments.get('options'),
        label=arguments.get('label', 'map_search_vectors'))


def normalize_vector_search(arguments):
    """Use the same pure query validation as the original runtime connector."""
    from .search import search_declaration
    search_declaration(**vector_search_parameters(arguments))
    return dict(arguments)


def vector_search_resources(arguments):
    """Expose only the connector's original table reference for static inspection."""
    source = arguments['source']
    return [{'kind': 'table', 'parameter': 'source',
             'value': {'uri': source.uri, 'version': source.version}}]


def analyze_vector_search(arguments, *, inputs, callables, resources):
    """Infer row-preserving candidates from supplied metadata, never table reads."""
    from demiflow.data.flow_contract import scalar, field, require_fields
    arguments = normalize_vector_search(arguments)
    source, schema = arguments['source'], inputs[0]
    table = resources['source']['fields']
    require_fields(schema, [arguments['query']])
    query = schema[arguments['query']]['type']
    if query['kind'] not in ('list', 'tuple') or query.get('nullable') or query['item']['kind'] not in ('float', 'int'):
        raise ValueError('Vector query requires a non-null numeric list')
    require_fields(table, [source.vector_column])
    vector = table[source.vector_column]['type']
    if vector['kind'] != 'list' or vector['item']['kind'] != 'float':
        raise ValueError('Vector source requires a floating vector column')
    if arguments['output'] in schema or '_distance' in table:
        raise ValueError('Vector output or reserved distance would overwrite a field')
    if arguments.get('filter_column') is not None:
        require_fields(schema, [arguments['filter_column']])
        if schema[arguments['filter_column']]['type']['kind'] != 'str':
            raise ValueError('Vector filter column must contain strings')
    columns = source.columns if source.columns is not None else tuple(table)
    require_fields(table, columns)
    hits = {**{name: table[name] for name in columns}, '_distance': field(scalar('float'))}
    result = {**schema, arguments['output']: field({**scalar('list'),
              'item': {**scalar('record'), 'fields': hits}})}
    return {'fields': result, 'cardinality': 'one', 'order': 'preserved',
            'driver': 'stream', 'kind': 'map', 'callable_form': 'sync',
            'placement': 'thread', 'scope': 'stage'}


def vector_search_facts(operation):
    from demiflow.data.runtime_contract import RuntimeContractError
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.lance.search import VectorSearch
    target = operation.callable.target
    actor = getattr(target, '__self__', target)
    if (type(actor) is not VectorSearch or target is not actor and getattr(target, '__func__', None) is not VectorSearch.__call__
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
