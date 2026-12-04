"""Pure structural facts for native raw acquisition and its declarations."""
from functools import partial
from ..data.flow_contract import flow_api,field,scalar,require_fields,literal_type


def _decode(value):
    if type(value) is list:return [_decode(item) for item in value]
    if type(value) is dict:
        if set(value)=={'native_declaration','value'}:
            kind=value['native_declaration'];data=value['value']
            from ..secrets import Secret
            from ..objects import LocalObjectStore
            from .raw_contract import HttpSource,CosSource,FetchPolicy,LocalSource
            if kind=='secret':return Secret(data['secret_env'])
            if kind=='local_store':return LocalObjectStore(**{k:v for k,v in data.items() if k!='layout'})
            if kind=='http_source':return HttpSource(**_decode(data))
            if kind=='cos_source':return CosSource(**_decode(data))
            if kind=='fetch_policy':return FetchPolicy(**_decode(data))
            if kind=='local_source':return LocalSource(**_decode(data))
            raise ValueError('Unknown native fetch declaration')
        if set(value)=={'secret_env'}:
            from ..secrets import Secret
            return Secret(value['secret_env'])
        return {key:_decode(item) for key,item in value.items()}
    return value


def normalize_declaration(kind,arguments):
    from ..secrets import Secret,public
    from ..objects import LocalObjectStore
    from .raw_contract import HttpSource,CosSource,FetchPolicy,LocalSource
    target={'secret':Secret,'local_store':LocalObjectStore,'http_source':HttpSource,
            'cos_source':CosSource,'fetch_policy':FetchPolicy,'local_source':LocalSource}[kind]
    obj=target(**_decode(arguments))
    value=(obj.recovery_identity() if kind=='local_store' else public(obj) if kind=='secret' else obj.declaration())
    return {'native_declaration':kind,'value':value}


def analyze_declaration(a,*,inputs,callables,resources):
    return dict(fields={},driver='pull',cardinality='none',order='preserved',value=a,value_type=literal_type(a))


def declare_value(target,kind):
    return flow_api('declare_'+kind,role='value',normalize=partial(normalize_declaration,kind),
                    analyze=analyze_declaration)(target)


def fetch_facts(declaration):
    """Original passive download identity; no target, grant or live client."""
    return {'contract': 'demiflow.collect.ordinary_fetch.v2', 'arguments': {
        'request': declaration.request_field, 'output': declaration.output,
        'policy': declaration.policy.declaration(), 'concurrency': declaration.concurrency,
        'request_policy': declaration.request_policy_ref,
        'layout': declaration.layout, 'max_bytes': declaration.max_bytes,
        'result_protocol': declaration.result_protocol}}


def _fetch_declaration(arguments):
    from .fetch_declaration import declare_fetch
    from .raw_contract import CosSource
    values = _decode(arguments)
    if type(values['policy']) is dict:
        policy = dict(values['policy'])
        policy['cos'] = [CosSource(**row) if type(row) is dict else row for row in policy.get('cos', ())]
        values['policy'] = policy
    declaration, depth = declare_fetch(**values)
    return values, declaration, depth


def normalize_fetch(arguments):
    values, declaration, depth = _fetch_declaration(arguments)
    return {**values, 'policy': declaration.policy.declaration(), 'queue_depth': depth}


def analyze_fetch(arguments, *, inputs, callables, resources):
    _, declaration, depth = _fetch_declaration(arguments)
    schema = inputs[0]
    require_fields(schema, [declaration.request_field])
    reference = {**scalar('record'), 'fields': {
        'uri': field(scalar('str')), 'sha256': field(scalar('str'))}, 'nullable': True}
    receipt = {'status': field(scalar('str')), 'terminal': field(scalar('bool')),
               'raw_ref': field(reference), 'retrieved_at': field(scalar('str')),
               'size_bytes': field(scalar('int', nullable=True)),
               'source': field(scalar('record')), 'checks': field(scalar('record')),
               'storage_domain': field(scalar('record', nullable=True))}
    for name in ('attempts', 'http_requests', 'partial_bytes'):
        receipt[name] = field(scalar('int'))
    for name in ('reason', 'detail'):
        receipt[name] = field(scalar('str', nullable=True))
    if declaration.layout == 'bytes':
        receipt['body'] = field(scalar('bytes', nullable=True))
    result = {**schema, declaration.output: field({**scalar('record'),
        'fields': receipt, 'nullable': True})}
    return dict(fields=result, kind='map', driver='stream', cardinality='one', order='unspecified',
        native=fetch_facts(declaration),
        stream_arguments=dict(inputs=None, output=None, outputs=None,
            concurrency=declaration.concurrency, queue_depth=depth, catch=[],
            label=arguments['label'], hard_timeout=None, execution='inline',
            callable_scope='stage', row_result='mapping',
            node_concurrency=arguments['node_concurrency'], concurrency_group=arguments['concurrency_group']),
        resources=[{'kind': 'network', 'source': 'download_request'}],
        reserved_bytes=declaration.reserved_bytes(declaration.concurrency))



def fetch_resources(arguments):
    local = arguments['policy'].get('local')
    if local is None:
        return []
    return [{'kind': 'objects', 'parameter': 'fetch_local', 'root': local['root'],
             'relocations': local['relocations'], 'layout': local['path_layout']}]


def declare_fetch_api(target):
    return flow_api('map_fetch', datasets=('self',), execution='stream', effects=('network',),
                    normalize=normalize_fetch, resource_references=fetch_resources, analyze=analyze_fetch)(target)


def callable_fetch_facts(spec):
    # Program-source sealing may project the original CallableSpec inside a
    # neutral MapOp without controls. Full operation controls remain checked by
    # describe_operator(execution) before lowering; this is identity only.
    from sys import modules
    fetch = modules.get('demiflow.collect.fetch_declaration')
    if fetch is None or spec is None or spec.target is not fetch.FetchFactory:
        return None
    FetchDeclaration = fetch.FetchDeclaration
    if (len(spec.constructor_args) != 1 or type(spec.constructor_args[0]) is not FetchDeclaration
            or spec.constructor_kwargs or spec.call_args or spec.call_kwargs):
        raise ValueError('Download requires its original passive constructor declaration')
    declaration = spec.constructor_args[0]
    return {'native': fetch_facts(declaration),
            'reserved_bytes': declaration.reserved_bytes(declaration.concurrency)}
