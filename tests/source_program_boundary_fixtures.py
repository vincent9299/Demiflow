"""Stable declaration-only fixtures captured before the source owner migration."""
from passive_source_fixtures import cases as original_cases
from demiflow.data.sources import RangeSource, FileSource, SqlSource, IterableSource

def forbidden_factory():
    raise AssertionError("passive source inspection executed the connection or row factory")

def cases():
    return {**original_cases(),
        'range': lambda: RangeSource(9),
        'file-options': lambda: FileSource('csv', ('/tmp/never-open-source-boundary.csv',),
                                         {'columns': ['id'], 'batch_size': 3}),
        'sql': lambda: SqlSource('select id from entries', forbidden_factory,
                                {'batch_size': 3}),
        'iterable': lambda: IterableSource(forbidden_factory)}

def capture():
    import hashlib
    from demiflow.planning.dataflow_compile import _source_kind, _source_semantic_facts
    from demiflow.execution.seal.program_identity import source_identity
    from demiflow.execution.contracts.recovery_contract import document
    result = {}
    for name, factory in cases().items():
        result[name] = {}
        for operation, call in [('kind', _source_kind), ('semantics', _source_semantic_facts),
                                ('identity', source_identity)]:
            try:
                raw = document(call(factory()))
                value = {'canonical': raw.decode(), 'sha256': hashlib.sha256(raw).hexdigest()}
            except Exception as error:
                value = {'error': type(error).__module__ + '.' + type(error).__qualname__,
                         'message': str(error)}
            result[name][operation] = value
    return result
