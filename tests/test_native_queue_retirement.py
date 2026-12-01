"""D15 retired business queues cannot re-enter the common execution protocol."""
import importlib.util
import inspect



def test_sdk_surface_has_standard_search_and_no_retired_queue_or_write_aliases():
    from demiflow import data
    from demiflow.collect.operators import SearchWeb
    from demiflow.data.dataset import Dataset
    from demiflow.objects import LocalObjectStore
    for name in ('fetch', 'enqueue', 'ack_queue', 'save_lance', 'search_web'):
        assert not hasattr(Dataset, name)
    for name in ('read_queue', 'read_queue_records', 'read_legacy_queue_records'):
        assert not hasattr(data, name)
        assert name not in data.__all__
    assert not hasattr(LocalObjectStore, 'resolve')
    signature = inspect.signature(Dataset.map_search_web)
    assert set(signature.parameters) == {
        'self', 'requests', 'output', 'session', 'max_candidates', 'query_concurrency',
        'concurrency', 'queue_depth', 'when', 'label', 'node_concurrency',
        'concurrency_group', 'request_policy'}
    assert signature.parameters['query_concurrency'].default == 2
    assert signature.parameters['request_policy'].default is None
    assert 'checkpoint' not in inspect.signature(SearchWeb).parameters
    assert 'query_concurrency' in inspect.signature(SearchWeb).parameters


def test_retired_queue_modules_are_absent():
    for name in ('demiflow.queue', 'demiflow.execution.native_queue',
                 'demiflow.execution.executors.queue_flow',
                 'demiflow.execution.sources.queue_history', 'demiflow.execution.sources.legacy_queue'):
        assert importlib.util.find_spec(name) is None


def test_retired_queue_wire_is_not_a_supported_contract():
    from demiflow.execution.contracts import dataflow, dataflow_codec
    for name in ('QueueBinding', 'QueueCommand', 'QueueReply'):
        assert not hasattr(dataflow, name)
    assert not hasattr(dataflow_codec, 'decode_queue_command')
    assert not hasattr(dataflow.WorkerJournalPort, 'queue')
    assert not hasattr(dataflow.DriverAuthority, 'bind_queue')


def test_retired_declarations_do_not_resolve_to_a_new_factory():
    from demiflow.execution.contracts.dataflow_kinds import kind_records, NATIVE_DECLARATION_ALIASES
    names = {'raw_fetch', 'queue_produce', 'queue_ack', 'save_lance', 'search_web', 'SaveLanceOp'}
    assert not names.intersection(kind_records())
    assert not {'fetch', 'enqueue', 'ack_queue'}.intersection(NATIVE_DECLARATION_ALIASES)
    assert 'map_search_web' in kind_records()
