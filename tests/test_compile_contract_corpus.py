"""The compile corpus: real declaration paths, lowered by the real compiler.

Byte-for-byte equality between a baseline engine tree and a changed one is not
a unit test; it is the comparison described in ``compile_contract_corpus`` (run
``dump`` under each tree against the same root, then ``compare``). What is
checked here holds inside one tree: every case has a recorded outcome, shapes
match the committed baseline, lowering is deterministic, and coverage is stated.
"""
import json
from pathlib import Path

import pytest

import compile_contract_corpus as corpus
import compile_contract_inventory as inventory

STRUCTURE = Path(__file__).with_name('fixtures') / 'compile-contract-structure.json'


@pytest.fixture(scope='module')
def result(tmp_path_factory):
    import demiflow
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])
    return corpus.dump(tmp_path_factory.mktemp('compile-corpus'))


def test_structure_and_refusals_match_the_committed_baseline(result):
    assert corpus.structure(result) == json.loads(STRUCTURE.read_text(encoding='utf-8')), (
        'The shape of compiled graphs changed (kinds, traits, ports, configuration keys, labels, report bindings) or '
        'a declaration is now refused or admitted. If intended, regenerate '
        'tests/fixtures/compile-contract-structure.json with compile_contract_corpus and review the diff.')


def test_lowering_the_same_declarations_twice_gives_the_same_outputs(result):
    # Graph bytes, program declarations, report bindings and observation labels, in both families.
    assert corpus.compare(result, corpus.dump(result['root'])) == []


def test_real_terminal_methods_reach_the_compiler_without_running(result):
    refused = {name: item['error'] for name, item in result['captured'].items() if not item['ok']}
    assert not refused, refused
    kinds = {name: item['kind'] for name, item in result['captured'].items()}
    assert {kinds[name] for name in ('take', 'take_zero', 'take_formatted', 'take_formatted_zero')} == {'take'}
    assert kinds['take_all'] == kinds['take_all_zero'] == 'take_all'
    assert result['cases']['terminal_take_all_missing_bytes']['error'].startswith('DataflowError:INVALID_CONTRACT')
    assert {kinds[name] for name in ('write_parquet', 'write_json', 'write_csv',
                                     'write_lance', 'write_datasink')} == {'run'}
    for name in ('write_parquet', 'write_json', 'write_csv', 'write_lance', 'write_datasink'):
        assert sum(node['kernel_kind'] == 'WriteOp' for node in result['captured'][name]['nodes']) == 1
    assert {kinds[name] for name in ('count', 'sum', 'aggregate')} == {'take_all'}
    assert all(any(n['kernel_kind'] == 'AggregateOp' for n in result['captured'][name]['nodes'])
               for name in ('count', 'sum', 'aggregate'))
    assert all(item['action_id'] == 'preview' and item['provider'] == 'local' for item in result['captured'].values())


def test_whole_write_captures_one_effect_and_preserves_zero_limit_barrier(result):
    captured = result['captured']
    for key in ('whole_file_write', 'whole_file_write_take_zero'):
        nodes = captured[key]['nodes']
        write, = (node for node in nodes if node['kernel_kind'] == 'WriteOp')
        assert write['effect'] == 'committing'
        assert write['inputs'] == [['main', 'finite_complete', 'global']]
    assert [node['kernel_kind'] for node in captured['whole_file_write_take_zero']['nodes']][1:] == ['WriteOp', 'take']


def test_sdk_commit_scope_is_refused_at_declaration(result):
    refused = result['cases']['retired_write_commit_scope']
    assert not refused['ok']
    assert refused['error'].startswith('TypeError:') and 'commit_scope' in refused['error']


def test_batch_write_captures_one_incremental_ordered_effect(result):
    captured = result['captured']
    write, = (node for node in captured['batch_lance_write']['nodes'] if node['kernel_kind'] == 'WriteOp')
    assert write['effect'] == 'committing'
    assert write['inputs'] == [['main', 'incremental', 'global']]
    assert 'batch_size' in write['configuration']
    assert all(node['kernel_kind'] != 'WriteOp' for node in captured['batch_lance_write_take_zero']['nodes'])


def test_coverage_is_stated_not_assumed(result):
    tables = inventory.tables()
    compiled = [item for item in result['cases'].values() if item['ok']]
    nodes = [node for item in compiled for node in item['nodes']]
    exercised = {operation for item in compiled for operation in item['operations']}
    typed = {kind for kind in tables['registry.operators'] if kind[:1].isupper()}
    assert exercised == typed                      # every typed operation is lowered by some case
    kinds = lambda role: {node['kernel_kind'] for node in nodes if node['node_kind'] == role}
    assert set(tables['registry.sources']) == kinds('source') | kinds('relational')
    assert kinds('terminal') == set(tables['registry.terminals'])
    # Transform kernels carry either a typed operation name or one of three model kinds; the other
    # registered native aliases are never a kernel kind (see the inventory's differences).
    assert kinds('transform') - typed == {'prompt', 'embedding', 'agent'}
    assert all('native_operation' not in node and 'native_key' not in node['configuration'] for node in nodes)
    retired = {name: item for name, item in result['cases'].items() if name.startswith('retired_native/')}
    assert len(retired) == 10 and all(not item['ok'] and item['error'].startswith(
        'DataflowError:UNSUPPORTED_CAPABILITY') for item in retired.values())
    keys = {key for node in nodes for key in node['configuration']}
    for branch in ('default_batch_size', 'task_group', 'task_origin', 'task_batch_rows', 'streaming_map',
                   'shuffle_order_version', 'resource_budget', 'material_output', 'lance_key_source', 'reducer_program', 'reducer_memory_v1',
                   'publication_workspace', 'execution_contract', 'binding_adapter', 'terminal_memory',
                   'graph_route', 'graph_reader', 'graph_observe', 'graph_private_tag', 'graph_result',
                   'graph_literal_prefix', 'managed_http_service_digest'):
        assert branch in keys, branch
    # Existing record carriers survive through the ordinary WriteOp; this does
    # not restore an old terminal-write execution route.
    assert {'input_carrier', 'output_carrier'} <= keys
    assert not kinds('terminal') & {'write_lance', 'write_file', 'write_datasink'}
    for item in compiled:
        carried = [node for node in item['nodes'] if 'output_carrier' in node['configuration']]
        if carried:
            assert any(node['kernel_kind'] == 'WriteOp' for node in carried)
            assert {node['kernel_kind'] for node in carried} <= {'join', 'WriteOp'}
            assert any(node['kernel_kind'] == 'run' and 'input_carrier' in node['configuration']
                       for node in item['nodes'])
    states = {node['state'] for node in nodes}
    assert states == {'none', 'auto_json', 'adapter', 'nonrecoverable'}, states
    assert any(node['resource_role'] == 'gpu' for node in nodes)
    reported = [name for name, item in result['cases'].items() if item['ok'] and item['report_bindings']]
    assert reported and all(name.startswith('report/') for name in reported)
    assert {binding['mode'] for name in reported for binding in result['cases'][name]['report_bindings']} == {
        'execute', 'reuse'}
    refused = {item['error'].split(': ', 1)[0] for item in result['cases'].values() if not item['ok']}
    assert {'DataflowError:BUDGET_EXCEEDED', 'DataflowError:INVALID_CONTRACT', 'DataflowError:RESOURCE_INFEASIBLE',
            'DataflowError:UNSUPPORTED_CAPABILITY'} <= refused


def test_executor_defaults_are_the_only_difference_between_executor_variants(result):
    """What the stand-in executors change is exactly the three defaults the compiler reads from them."""
    def transform(name):
        return result['cases'][name]['nodes'][1]['configuration']    # key -> type name of its value
    assert 'default_batch_size' in transform('executor/map_batches@local')
    assert 'default_batch_size' in transform('executor/map_batches@block_only')
    assert 'default_batch_size' in transform('executor/map_batches@local_without_rows')   # falls back to the block size
    assert 'default_batch_size' not in transform('map_batches')
    assert 'default_batch_size' not in transform('executor/map_batches_sized@local')      # an explicit size wins
    assert transform('random_shuffle')['num_blocks'] == 'NoneType'
    assert transform('executor/random_shuffle@local')['num_blocks'] == 'int'
    assert transform('executor/random_shuffle@block_only')['num_blocks'] == 'NoneType'    # no partitions without a kernel
    assert transform('executor/random_shuffle_blocks@local') == transform('random_shuffle_blocks')
    without = {name.split('@')[0] for name in result['cases'] if name.startswith('executor/')}
    assert without == {'executor/map_batches', 'executor/map_batches_sized', 'executor/random_shuffle',
                       'executor/random_shuffle_blocks', 'executor/task_chain', 'executor/streaming_map'}
