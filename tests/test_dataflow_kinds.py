"""The kind table: one row per kernel kind, and every older table is a view of it."""
from demiflow.execution.contracts.dataflow_kinds import NATIVE_BATCH_KINDS, TASK_KINDS
import subprocess
import sys
from pathlib import Path

import pytest

from demiflow.execution.contracts import dataflow_kinds as kinds
from demiflow.execution.contracts.dataflow_kinds import FAMILIES, NATIVE, ROLES, TYPED, kind_records, kinds_with

import compile_contract_matrix

ROOT = Path(__file__).resolve().parents[1]

# The registered names, in order. Sealing admits a node without a user program by
# membership in these registries, so a change here changes what a sealed plan may omit.
OPERATORS = (
    'MapOp', 'FlatMapOp', 'PredictOp', 'MapBatchesOp', 'BoundMapOp', 'FilterOp', 'DeduplicateOp',
    'AgentMapOp', 'EmbeddingMapOp', 'StreamGroupBatchesOp', 'LimitOp',
    'SelectColumnsOp', 'DropColumnsOp', 'RenameColumnsOp', 'RandomSampleOp', 'SortOp', 'RepartitionOp',
    'RandomShuffleOp', 'RandomizeBlockOrderOp', 'VectorSearchOp', 'SearchWebOp', 'AggregateOp', 'WriteOp',
    'prompt', 'embedding', 'agent', 'lance_lookup', 'search_vectors',
    'map_search_web', 'deduplicate', 'group_batches')
SOURCES = ('items', 'range', 'file', 'lance', 'sql', 'materialized', 'iterable', 'datasource', 'join', 'exclude_keys', 'reduce', 'groups', 'union')
TERMINALS = ('take', 'take_all', 'iter_rows', 'iter_batches', 'materialize', 'run')


def test_registry_keys_and_their_order_are_unchanged():
    from demiflow.planning.dataflow_registry import operator_registry, source_registry, terminal_registry
    assert tuple(operator_registry()) == OPERATORS and len(OPERATORS) == 31
    assert tuple(source_registry()) == SOURCES and tuple(terminal_registry()) == TERMINALS
    assert tuple(name for name, record in kind_records().items() if record.operator is not None) == OPERATORS


def test_rows_are_well_formed():
    records = kind_records()
    assert len(records) == 37
    for name, record in records.items():
        assert record.name == name and record.roles <= set(ROLES)
        assert (record.entry is None) == (record.operator is None) == (record.traits is None), name
        if record.operator is not None:
            compiler, kernel, ports = record.operator
            assert ':' in compiler and ':' in kernel and ports and ports[0] == 'main', name
            state, effect, role, mergeable = record.traits
            assert state in {'none', 'auto_json', 'adapter'} and effect in {'pure', 'journaled'}, name
            assert role in {'cpu', 'io', 'remote_api'} and type(mergeable) is bool, name
    typed = [name for name, record in records.items() if record.entry == TYPED]
    native = [name for name, record in records.items() if record.entry == NATIVE]
    assert tuple(typed + native) == OPERATORS and len(typed) == 23 and len(native) == 8
    assert all(name[:1].isupper() for name in typed) and all(name[:1].islower() for name in native)


def test_roles_agree_with_each_other():
    family = {name: kinds_with(name) for name in FAMILIES}
    admitted = frozenset().union(*family.values())
    # A kind called through an instance, by batch, by task, or journaled by batch is an admitted kernel kind.
    for role in ('instance', 'batch_instance', 'task', 'batch_membership'):
        assert kinds_with(role) <= admitted, role
    assert kinds_with('batch_instance') <= kinds_with('instance')
    assert kinds_with('task') <= family['unary'] and kinds_with('batch_membership') <= kinds_with('batch_instance')
    assert family['unary'] | family['batch'] <= kinds_with('keeps_layout')
    assert kinds_with('global_ordering') <= kinds_with('finite_complete')
    assert kinds_with('global_ordering') <= family['ordering'] | {'AggregateOp', 'WriteOp'}
    # Families overlap only where a batch kind is also a model kind.
    overlap = {name for name in admitted if sum(name in members for members in family.values()) > 1}
    assert overlap == {'EmbeddingMapOp'} == family['batch'] & family['model']
    # The role expressions the kernel modules used to spell out.
    assert kinds_with('instance') == kinds_with('task') | family['batch'] | family['model']
    assert kinds_with('batch_instance') == family['batch'] | {'embedding'}
    assert kinds_with('keeps_layout') == family['unary'] | family['batch'] | {
        'RepartitionOp', 'RandomShuffleOp', 'RandomizeBlockOrderOp'}


def test_what_the_table_makes_visible():
    records = kind_records()
    from demiflow.planning.dataflow_registry import source_registry, terminal_registry
    without_kernel = [name for name, record in records.items() if record.operator is not None and not record.roles]
    native_declarations = OPERATORS[OPERATORS.index('lance_lookup'):]
    assert len(native_declarations) == 5
    assert without_kernel == ['PredictOp', *native_declarations]
    not_registered = [name for name, record in records.items() if record.operator is None]
    assert not_registered == ['fetch', 'join', 'exclude_keys', 'reduce', 'groups', 'union']
    assert kinds_with('relational') <= set(source_registry())
    assert kinds_with('aggregate') == {'AggregateOp'}
    assert 'aggregate' not in records  # retired partial/terminal kernel has no frontend
    assert 'AggregateOp' in OPERATORS and 'aggregate' not in terminal_registry()
    assert not {'fetch', 'document'} & (set(OPERATORS) | set(source_registry()) | set(terminal_registry()))


def test_a_native_declaration_is_refused_by_name_not_by_accident(tmp_path):
    """All 8 native names are declaration names. Placed in a plan directly, each is refused, and told why."""
    import compile_contract_corpus as corpus
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    native = tuple(name for name, record in kind_records().items() if record.entry == NATIVE)
    assert native == OPERATORS[OPERATORS.index('prompt'):] and len(native) == 8
    context = corpus.Context(tmp_path)
    for name in native:
        with pytest.raises(DataflowError) as refused:
            corpus.lower_case('native/' + name, context)
        assert refused.value.code == 'UNSUPPORTED_CAPABILITY', name
        assert 'native declaration cannot be lowered directly: ' + name + ';' in str(refused.value), name
    # A name that is not registered at all keeps its own refusal.
    from demiflow.data.plan import CallableSpec
    from demiflow.data.dataflow_operation import NativeOperation
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    with pytest.raises(DataflowError, match='operator kind is not registered: not_registered_kind'):
        compile_kernel_spec(NativeOperation(kind='not_registered_kind', configuration={}, bindings={},
                                            factory=CallableSpec.create(len)), program_ref=None, bounds=corpus.bounds())


def test_every_older_table_is_a_view_of_the_rows():
    from demiflow.execution.kernels import batch_membership as dataflow_batch_membership
    from demiflow.execution.kernels import dataflow as kernels, operator, task_scope
    from demiflow.planning import dataflow_compile as compiler, dataflow_configuration
    views = {
        'unary': kernels._UNARY_KINDS, 'batch': kernels._BATCH_KINDS, 'model': kernels._MODEL_KINDS,
        'relational': kernels._RELATIONAL_KINDS, 'ordering': kernels._ORDERING_KINDS,
        'aggregate': kernels._AGGREGATE_KINDS, 'stream_group': kernels._STREAM_GROUP_KINDS,
        'instance': operator._INSTANCE_KINDS, 'batch_instance': operator._BATCH_INSTANCE_KINDS,
        'task': TASK_KINDS, 'batch_membership': NATIVE_BATCH_KINDS,
        'global_ordering': compiler._ORDERING_KINDS, 'finite_complete': compiler._FINITE_COMPLETE_KINDS,
    }
    for role, view in views.items():
        assert type(view) is frozenset and view == kinds_with(role), role
    assert dataflow_configuration.TASK_KINDS == kinds_with('task')
    assert kernels.KERNEL_KINDS == frozenset().union(*(kinds_with(name) for name in FAMILIES)) and len(kernels.KERNEL_KINDS) == 31
    assert dict(compiler._TRAITS) == dict(kinds.traits_of(TYPED)) and dict(compiler._NATIVE_TRAITS) == dict(kinds.traits_of(NATIVE))
    assert not set(compiler._TRAITS) & set(compiler._NATIVE_TRAITS)


def test_the_literal_tables_are_gone():
    """One table: the names survive as views, the second copies of the data do not."""
    for relative, gone in {
        'planning/dataflow_registry.py': '("MapOp", _COMPILE',
        'planning/dataflow_compile.py': '"MapOp": ("none"',
        'execution/kernels/dataflow.py': '"MapOp", "FlatMapOp"',
        'execution/kernels/operator.py': 'frozenset({"MapOp"',
        'execution/kernels/task_scope.py': "frozenset({'MapOp'",
        'execution/kernels/batch_membership.py': "frozenset({'embedding'",
        'execution/outputs/terminal_blocks.py': '_UNARY_KINDS | _BATCH_KINDS',
        'planning/dataflow_configuration.py': "frozenset({'MapOp'",
    }.items():
        assert gone not in (ROOT / 'demiflow' / relative).read_text(encoding='utf-8'), relative


def test_the_table_loads_without_the_engine():
    script = ("import sys\nimport demiflow.execution.contracts.dataflow_kinds as kinds\n"
              "assert len(kinds.kind_records()) == 37\n"
              "heavy = [name for name in sys.modules if name.startswith('demiflow.planning') or name in ("
              "'pyarrow', 'lance', 'demiflow.execution.kernels.operator', 'demiflow.data.plan')]\n"
              "assert not heavy, heavy\n")
    done = subprocess.run([sys.executable, '-P', '-B', '-c', script], cwd=ROOT, capture_output=True, text=True, timeout=60,
                          env={'PYTHONPATH': str(ROOT), 'PATH': '/usr/bin:/bin'})
    assert done.returncode == 0, done.stdout + done.stderr


def test_the_loaded_matrix_is_self_consistent():
    loaded = compile_contract_matrix.matrix()
    assert compile_contract_matrix.compare(loaded, compile_contract_matrix.matrix()) == []
    cells = loaded['cells']
    assert all(not any(value for name, value in cells[kind].items()
                       if name not in ('port_main', 'port_prefix', 'port_left', 'sealable_as'))
               for kind in compile_contract_matrix.UNKNOWN)
    assert cells['EmbeddingMapOp']['batch_call'] and not cells['EmbeddingMapOp']['row_call']
    assert not cells['PredictOp']['admitted'] and not any(cells['PredictOp']['sealable_as'].values())
    assert cells['MapBatchesOp']['admitted'] and cells['MapBatchesOp']['batch_call']
    assert not any(any(cells[kind]['sealable_as'].values()) for kind in compile_contract_matrix.UNKNOWN)
    assert cells['prompt']['row_call'] and cells['MapOp']['task_scoped'] and not cells['LimitOp']['task_scoped']


def test_prediction_expands_into_model_bound_batch_kernels(tmp_path):
    import compile_contract_corpus as corpus
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.seal.plan import _builtin_node
    from demiflow.planning.dataflow_compile import compile_kernel_spec

    compiled, budget, _, plan = corpus.lower_case('fit_predict', corpus.Context(tmp_path))
    with pytest.raises(DataflowError, match='prediction requires graph capture'):
        compile_kernel_spec(plan.operations[-1], program_ref=None, bounds=budget)
    graph = compiled.graph
    job, = graph.jobs
    edges = [edge for edge in graph.value_edges if edge.input_port == 'model']
    by_id = {node.occurrence_id: node for node in graph.nodes}
    assert [edge.step for edge in edges] == [1, 2]
    for edge in edges:
        node = by_id[edge.consumer]
        assert edge.producer == job.occurrence_id and node.kernel.kind == 'MapBatchesOp'
        assert node.kernel.configuration['predict_step'] == edge.step
        assert not _builtin_node(node)  # the predictor's sealed program is mandatory


def test_fixed_dataset_is_sealable_only_as_an_internal_terminal():
    from dataclasses import replace
    from demiflow.execution.seal.plan import _builtin_node
    from test_runtime_v3_c import make

    node = make('GraphNode', kind='terminal')
    node = replace(node, kernel=replace(node.kernel, kind='fixed_dataset', configuration={'sink_id': node.occurrence_id}))
    assert _builtin_node(node)
    for role in ('source', 'transform', 'relational'):
        assert not _builtin_node(replace(node, kind=role))


@pytest.mark.parametrize('name', ['register_documents','register_documents_batch','RegisterDocumentsOp','RegisterDocumentsBatchOp','document'])
def test_document_publication_has_no_parallel_native_dispatch(name):
    from demiflow.planning.dataflow_registry import operator_registry
    from demiflow.execution.kernels.dataflow import KERNEL_KINDS
    from demiflow.data import plan, Dataset
    from demiflow.collect import document_library
    assert name not in kinds.kind_records() and name not in operator_registry() and name not in KERNEL_KINDS
    assert not hasattr(plan, name) and not hasattr(Dataset, name)
    assert not hasattr(document_library, 'RegisterDocuments') and not hasattr(document_library, 'BatchRegisterDocuments')
