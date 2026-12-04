"""The compiler consumes operator-owned facts and keeps exact class identity.

M04 owns neutral lowering; M10 owns the domain projections. Subclasses and
same-path lookalikes must not acquire the original native capabilities.
"""
import subprocess
import sys
from pathlib import Path
from dataclasses import replace

import pytest

from demiflow.data.plan import CallableSpec, MapOp
from demiflow.execution.compiler_support import dataflow_native as native
from demiflow.execution.operator_bindings.passive_facts import operator_declaration_facts

ROOT = Path(__file__).resolve().parents[1]


def _lookalike(cls):
    """A different class object with the same module path and qualified name."""
    twin = type(cls.__name__, (), {'__call__': lambda self, *args, **kwargs: None})
    twin.__module__, twin.__qualname__ = cls.__module__, cls.__qualname__
    return twin


def _subclass(cls):
    return type('Sub' + cls.__name__, (cls,), {})


def _facts(operation, *, bounds=None):
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    return operator_declaration_facts(operation,
        bounds=bounds or resolve_runtime_policy({}, {}, provider='local')[1], concurrency=1)


def test_model_factories_are_recognised_by_identity_only(tmp_path):
    from compile_contract_corpus import Context, CASES
    from demiflow.execution.operator_bindings.dataflow_model_factory import native_model_declaration
    assert _facts(None)['model'] is None
    context = Context(tmp_path)
    for case, expected in (('map_prompt_routed', 'routed_prompt'), ('map_prompt', 'prompt'),
                           ('map_cached', 'cache'), ('map_embeddings', 'embedding')):
        operation = CASES[case](context)['dataset']._plan.operations[-1]
        declaration = native_model_declaration(operation)
        assert _facts(operation)['model'] == expected
        # Embedding is recognized by its owner; its existing registered model
        # compiler remains authoritative, without a second declaration lowering.
        if expected == 'embedding':
            assert native.declaration_lowering(expected) is None
        for cls in (_subclass(declaration.target), _lookalike(declaration.target)):
            changed = MapOp(replace(declaration, target=cls))
            assert _facts(changed)['model'] is None


def test_native_prompt_admission_uses_only_the_actual_actor_class():
    from demiflow.operator_llm.native_actor import is_native_prompt_actor
    from demiflow.operator_llm.runtime import PromptActor

    actor = object.__new__(PromptActor)
    assert is_native_prompt_actor(actor)
    assert not is_native_prompt_actor(object.__new__(_subclass(PromptActor)))
    assert not is_native_prompt_actor(_lookalike(PromptActor)())
    assert not is_native_prompt_actor(actor.__call__)
    assert not is_native_prompt_actor(lambda row: row)


def test_service_declarations_and_the_configuration_they_add(tmp_path):
    from demiflow import data
    from compile_contract_corpus import Context, bounds
    from demiflow.execution.operator_bindings.dataflow_search import NativeSearchCall
    from demiflow.execution.operator_bindings.dataflow_model_factory import native_model_declaration
    assert _facts(None)['variant'] is None
    operation=data.from_items([]).map_search_web(requests='queries',output='found',session=Context(tmp_path).web())._plan.operations[-1]
    declaration=native_model_declaration(operation)
    assert declaration.target is NativeSearchCall
    found=_facts(operation,bounds=bounds())['variant']
    assert found.name=='resource_effect' and found.state=='none'
    assert set(found.configuration) == {'resource_budget', 'process_lifecycle'}
    from demiflow.execution.operator_bindings.process_lifecycle import declaration_requirements
    assert tuple(found.configuration['process_lifecycle']) == declaration_requirements(declaration, bounds=bounds())
    assert found.configuration['resource_budget']['max_object_bytes']==0
    assert found.configuration['resource_budget']['max_transfer_bytes']>0
    assert _facts(MapOp(CallableSpec.create(len)))['variant'] is None
    for cls in (_subclass(NativeSearchCall),_lookalike(NativeSearchCall)):
        assert _facts(MapOp(replace(declaration, target=cls)),bounds=bounds())['variant'] is None



def test_fetch_takes_budget_from_the_original_passive_declaration(tmp_path):
    from demiflow import data
    from compile_contract_corpus import bounds
    from demiflow.execution.operator_bindings.dataflow_model_factory import native_model_declaration
    operation=data.from_items([]).map_fetch(max_bytes=4096,concurrency=1)._plan.operations[-1]
    variant=_facts(operation,bounds=bounds())['variant']
    declaration=operation.callable.constructor_args[0]
    assert variant.name == 'resource_material_output' and variant.state is None
    assert variant.configuration == {'resource_budget':declaration.budget_projection(bounds()),'material_output':True}



def test_trait_replacement_is_keyed_by_generic_capability_names():
    from demiflow.planning.dataflow_compile import _VARIANT_TRAITS
    assert _VARIANT_TRAITS == {
        'resource_effect': ('none', 'journaled', 'io', False),
        'resource_material_output': ('none', 'journaled', 'io', False),
        'verified_read': ('adapter', 'journaled', 'io', False),
    }



def test_datasources_have_no_domain_dispatch():
    class CustomSource: pass
    assert native.datasource_kind(CustomSource())=='datasource'
    assert native.datasource_kind(object())=='datasource'



def test_key_only_source_and_common_publication_contract():
    from demiflow.execution.sources.lance_key_source import LanceKeySource
    def instance(cls):return object.__new__(cls)
    assert native.is_key_only(instance(LanceKeySource)) and native.is_key_only(instance(_subclass(LanceKeySource)))
    assert not native.is_key_only(instance(_lookalike(LanceKeySource))) and not native.is_key_only(object())
    assert native.publishes_natively(object()) and native.publishes_natively(None)



def test_narrowing_builds_the_key_only_source(tmp_path):
    import lance
    import pyarrow as pa
    from demiflow import data
    from demiflow.execution.sources.lance_key_source import LanceKeySource
    uri = str(tmp_path / 't.lance')
    lance.write_dataset(pa.table({'k': ['a'], 'x': [1]}), uri)
    source = data.read_lance(uri)._source
    narrowed = native.narrow_to_keys(source, ['k'])
    assert type(narrowed) is LanceKeySource and narrowed.query.columns == ('k',)
    assert narrowed.query.uri == source.query.uri and source.query.columns != ('k',)


def test_cache_state_is_asked_of_the_owner_of_the_bound_callable():
    from demiflow.execution.operator_bindings.declaration_facts import cache_runtime_state
    class Owner:
        def __init__(self, answer):
            self.answer, self.asked = answer, 0

        def validate_runtime_state(self):
            self.asked += 1
            return self.answer

        def __call__(self, row):
            return row
    for answer in (None, 'aliased state'):
        owner = Owner(answer)
        assert cache_runtime_state(CallableSpec.create(owner.__call__)) is answer and owner.asked == 1


def test_importing_the_module_initialises_no_native_service():
    script = (
        "import sys\n"
        "import demiflow.execution.compiler_support.dataflow_native as native\n"
        "from demiflow.execution.operator_bindings.passive_facts import operator_declaration_facts\n"
        "from demiflow.planning.dataflow_policy import resolve_runtime_policy\n"
        "operator_declaration_facts(None, bounds=resolve_runtime_policy({}, {}, provider='local')[1], concurrency=1)\n"
        "from demiflow.operator_llm.native_actor import is_native_prompt_actor\n"
        "assert not is_native_prompt_actor(lambda row: row)\n"
        "heavy = [name for name in ('demiflow.execution.native_queue.dataflow_acquisition_call', 'demiflow.execution.native_queue.dataflow_queue',\n"
        "    'demiflow.execution.operator_bindings.dataflow_search', 'demiflow.execution.native_queue.dataflow_stream_lance', 'demiflow.execution.native_queue.dataflow_fetch',\n"
        "    'demiflow.execution.native_queue.stream_lance', 'demiflow.execution.native_queue.queue_source', 'demiflow.execution.sources.queue_history', 'demiflow.execution.native_queue.queue_sinks',\n"
        "    'demiflow.execution.sources.lance_key_source', 'demiflow.operator_llm.runtime', 'demiflow.lance.search', 'lance', 'pyarrow')\n"
        "    if name in sys.modules]\n"
        "assert not heavy, heavy\n")
    done = subprocess.run([sys.executable, '-P', '-B', '-c', script], cwd=ROOT, capture_output=True, text=True, timeout=60,
                          env={'PYTHONPATH': str(ROOT), 'PATH': '/usr/bin:/bin'})
    assert done.returncode == 0, done.stdout + done.stderr


@pytest.mark.parametrize('name', [
    'AcquisitionCall', 'ProducerCall', 'NativeSearchCall', 'StreamLanceFactory', 'PromptFactory', 'RoutedPromptFactory',
    'CacheFactory', 'QueueDatasource', 'QueueHistoryDatasource', 'LanceKeySource', 'QueueResultSink'])
def test_the_compiler_no_longer_names_the_class(name):
    source = (ROOT / 'demiflow' / 'planning' / 'dataflow_compile.py').read_text(encoding='utf-8')
    assert name not in source


def test_every_registered_lowering_symbol_resolves_to_a_function_with_the_agreed_signature():
    """A symbol is a string an import scan cannot see; each one is resolved here for real."""
    import inspect
    from demiflow.execution.contracts.dataflow_kinds import kind_records
    from demiflow.planning import dataflow_compile
    from demiflow.planning.dataflow_compile import _GENERIC_LOWERING, _lowering, compile_kernel_spec
    compiler_symbols = {record.operator[0] for record in kind_records().values() if record.operator is not None}
    assert compiler_symbols == {_GENERIC_LOWERING, 'demiflow.planning.dataflow_models:build_model_factory',
        'demiflow.planning.dataflow_compile:compile_aggregate', 'demiflow.planning.dataflow_compile:compile_write'}
    assert _lowering(_GENERIC_LOWERING) is compile_kernel_spec is dataflow_compile.compile_kernel_spec
    for symbol in compiler_symbols:                      # lower(operation, *, program_ref, bounds)
        parameters = inspect.signature(_lowering(symbol)).parameters
        assert list(parameters) == ['operation', 'program_ref', 'bounds'], symbol
        assert all(parameters[name].kind is inspect.Parameter.KEYWORD_ONLY for name in ('program_ref', 'bounds'))
    assert set(native.DECLARATION_LOWERINGS) == {native.ROUTED_PROMPT, native.PROMPT}
    assert native.declaration_lowering(native.CACHE) is None and native.declaration_lowering(None) is None
    for variant, symbol in native.DECLARATION_LOWERINGS.items():   # lower(operation, declaration, *, program_ref, bounds)
        assert native.declaration_lowering(variant) == symbol
        parameters = inspect.signature(_lowering(symbol)).parameters
        assert list(parameters) == ['operation', 'declaration', 'program_ref', 'bounds'], symbol
        assert all(parameters[name].kind is inspect.Parameter.KEYWORD_ONLY for name in ('program_ref', 'bounds'))


def test_only_engine_symbols_are_resolved():
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.planning.dataflow_compile import _lowering
    for symbol in ('os:system', 'json.decoder:JSONDecoder', 'demiflow.execution.operator_bindings.dataflow_models', 'build_model_factory',
                   'demiflow.execution.operator_bindings.dataflow_models:not_a_function', 'demiflow.execution.operator_bindings.dataflow_models:__doc__'):
        with pytest.raises(DataflowError) as refused:
            _lowering(symbol)
        assert refused.value.code == 'INVALID_CONTRACT', symbol


def test_kernel_symbols_name_real_functions_or_are_listed_as_not_resolvable():
    """Kernel symbols are registered but nothing resolves them today. This records which ones exist."""
    import importlib
    from demiflow.execution.contracts.dataflow_kinds import kind_records
    symbols = sorted({record.operator[1] for record in kind_records().values() if record.operator is not None})
    missing = []
    for symbol in symbols:
        module_name, _, name = symbol.partition(':')
        try:
            found = callable(getattr(importlib.import_module(module_name), name, None))
        except ImportError:
            found = False
        if not found:
            missing.append(symbol)
    assert len(symbols) == 7
    assert missing == KERNEL_SYMBOLS_WITHOUT_A_FUNCTION


KERNEL_SYMBOLS_WITHOUT_A_FUNCTION = []


@pytest.mark.parametrize('name', ['dataflow_models', 'dataflow_routed_prompt', 'dataflow_prompt_service',
                                  'build_model_factory', 'compile_routed_prompt', 'service_kernel', 'AgentMapOp'])
def test_the_generic_lowering_names_no_model_module(name):
    source = (ROOT / 'demiflow' / 'planning' / 'dataflow_compile.py').read_text(encoding='utf-8')
    assert name not in source
