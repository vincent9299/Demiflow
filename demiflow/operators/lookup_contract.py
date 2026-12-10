"""Passive lookup declarations shared by the public API and domain adapters."""
from collections.abc import Mapping, Sequence
import inspect


def lookup_fields(on, columns, output, max_matches, max_bytes):
    """Normalize exact keys and result bounds without opening a connector."""
    keys = (on,) if isinstance(on, str) else tuple(on) if isinstance(on, Sequence) else ()
    if (not keys or any(type(key) is not str or not key for key in keys)
            or len(set(keys)) != len(keys) or type(output) is not str or not output
            or output in keys):
        raise ValueError('Lookup requires distinct key and output fields')
    if columns is not None:
        if (isinstance(columns, str) or not isinstance(columns, Sequence) or not columns
                or any(type(name) is not str or not name for name in columns)
                or len(set(columns)) != len(columns)):
            raise ValueError('Lookup columns require unique nonempty field names')
        columns = list(columns)
    if (type(max_matches) is not int or not 1 <= max_matches <= 64
            or type(max_bytes) is not int or not 1 <= max_bytes <= 16 * 1024**2):
        raise ValueError('Invalid lookup bounds')
    return keys, columns


def lookup_backend(source):
    """Identify an existing cold table declaration or the original KV get port."""
    if isinstance(source, Mapping):
        if (set(source) != {'uri', 'version'} or type(source['uri']) is not str
                or not source['uri'] or type(source['version']) is not int or source['version'] < 1):
            raise ValueError('Lance lookup requires a fixed uri/version')
        return 'lance'
    get = inspect.getattr_static(type(source), 'get', None)
    if isinstance(get, (classmethod, staticmethod)):
        get = get.__func__
    if not callable(get):
        raise TypeError('Lookup source must declare get(key) -> {hit,value}')
    return 'kv'


def normalize_lookup(arguments):
    """Normalize both existing lookup backends to the same row contract."""
    values = dict(arguments)
    keys, columns = lookup_fields(values['on'], values.get('columns'), values['output'],
                                  values['max_matches'], values['max_bytes'])
    backend = lookup_backend(values['source'])
    if backend == 'kv':
        from demiflow.kv import SQLiteKV
        if type(values['source']) is SQLiteKV and len(keys) != 1:
            raise ValueError('SQLiteKV lookup requires one original string key; composite keys are not encoded implicitly')
    when = values.get('when')
    if when is not None and not callable(when):
        raise TypeError('Lookup when must be callable')
    from demiflow.inference import request_policy_reference
    if request_policy_reference(values.get('request_policy')) is not None:
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        raise DataflowError('UNSUPPORTED_CAPABILITY',
            'Lookup connector cannot control its internal request attempts')
    values.update(on=list(keys), columns=columns)
    return values


def lookup_resources(arguments):
    return ([{'kind': 'table', 'parameter': 'source', 'value': arguments['source']}]
            if lookup_backend(arguments['source']) == 'lance' else [])


def analyze_lookup(arguments, *, inputs, callables, resources):
    if lookup_backend(arguments['source']) == 'lance':
        from demiflow.lance.flow_contract import analyze_lookup as analyze_lance
        return analyze_lance(arguments, inputs=inputs, callables=callables, resources=resources)
    from demiflow.data.flow_contract import scalar, field, require_fields
    schema = inputs[0]
    require_fields(schema, arguments['on'])
    if arguments['output'] in schema:
        raise ValueError('Lookup output would overwrite an input field')
    # An arbitrary existing KV connector has no passive value schema. Do not
    # sample it or pretend its JSON value is a record with known fields.
    result = {**schema, arguments['output']: field({**scalar('list'), 'item': scalar('unknown')},
                                                  required=arguments.get('when') is None)}
    return {'fields': result, 'cardinality': 'one', 'order': 'preserved',
            'driver': 'stream', 'kind': 'map', 'callable_form': 'sync',
            'placement': 'thread', 'scope': 'stage'}


def selected(predicate, row):
    """Evaluate the original synchronous selection without treating errors as misses."""
    if predicate is None:
        return True
    result = predicate(row)
    if inspect.isawaitable(result):
        if inspect.iscoroutine(result):
            result.close()
        raise TypeError('Lookup when must return a boolean synchronously')
    if type(result) is not bool:
        raise TypeError('Lookup when must return a boolean synchronously')
    return result
