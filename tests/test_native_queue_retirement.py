"""D15 retired business queues cannot re-enter the common execution protocol."""
from demiflow.execution import ExecutionConfig
import importlib.util
import inspect
import pytest
from contextlib import nullcontext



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


def test_retired_queue_modules_are_absent(monkeypatch):
    import sys
    from pathlib import Path
    import demiflow
    assert Path(demiflow.__file__).resolve().parent == Path(__file__).resolve().parents[1] / 'demiflow'
    # A developer environment may have a separate editable checkout installed.
    # Its meta finder must not resurrect a module absent from this tested tree.
    monkeypatch.setattr(sys, 'meta_path', [finder for finder in sys.meta_path
        if '__editable__' not in getattr(finder, '__module__', '')])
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


@pytest.mark.parametrize('terminal_bytes',[4096,16<<20])
def test_current_carrier_omits_queue_and_reads_only_empty_historical_queue_state(tmp_path, monkeypatch, terminal_bytes):
    import pytest
    from demiflow import data
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.pipeline.run_context import RunContext

    # This guards the original v5/v6 cut reader. New independent runs do not
    # emit that carrier; explicitly construct its historical protocol here.
    from functools import partial
    from demiflow.execution.action_driver import dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow',
        partial(dataflow.compile_physical_dataflow, _operator_checkpoints=False))

    observed = []
    finish = DataflowExecution._finish_publication

    def verify(execution, image):
        coordinator = execution._checkpoint
        fact = execution._action.context.journal.execution_commit(image.commit_id)
        carrier = coordinator._read_carrier(fact)
        assert carrier['schema'] == 'demiflow.dataflow_cut.v6'
        assert 'native_queue' not in carrier
        current = coordinator._read_whole_image(fact, carrier, execution._sinks)
        # Exercise the old format reader without rewriting any persisted fact.
        historical = {**carrier, 'schema': 'demiflow.dataflow_cut.v5', 'native_queue': None}
        assert coordinator._read_whole_image(fact, historical, execution._sinks) == current
        with pytest.raises(DataflowError) as retired:
            coordinator._read_whole_image(fact, {**historical, 'native_queue': {}}, execution._sinks)
        assert retired.value.code == 'INCOMPATIBLE_HISTORY'
        for changed in ({**carrier, 'native_queue': None},
                        {key: value for key, value in historical.items() if key != 'native_queue'}):
            with pytest.raises(DataflowError) as malformed:
                coordinator._read_whole_image(fact, changed, execution._sinks)
            assert malformed.value.code == 'CORRUPT_ARTIFACT'
        observed.append(image.commit_id)
        return finish(execution, image)

    monkeypatch.setattr(DataflowExecution, '_finish_publication', verify)
    expected=pytest.raises(DataflowError,match='bounded terminal window') if terminal_bytes==4096 else nullcontext()
    with expected:
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(worker_mode='thread')):
            assert data.range(2).take_all(max_rows=2, max_bytes=terminal_bytes) == [{'id': 0}, {'id': 1}]
    if terminal_bytes!=4096:
        assert observed
