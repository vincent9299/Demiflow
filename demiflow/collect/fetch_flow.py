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
