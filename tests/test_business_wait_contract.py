"""The sealed neutral wait capability never grants recovery or physical exit."""
from dataclasses import replace
from types import SimpleNamespace as NS
import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_execution import business_wait_mode
from demiflow.planning.dataflow_policy import PREFLIGHT_BOUNDS
from demiflow.planning.dataflow_compile import compile_kernel_spec
from test_module_09_wait_fixture import _driver, _wait, _runner
from test_runtime_v3_inflight_calls import row


def _kernel(dataset):
    operation = dataset._plan.operations[-1]
    return compile_kernel_spec(operation, program_ref=None, bounds=PREFLIGHT_BOUNDS)


@pytest.fixture
def prompt():
    from passive_identity_fixtures import declarations
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    return compile_kernel_spec(declarations()['map_prompt:0'], program_ref=None, bounds=PREFLIGHT_BOUNDS)


@pytest.mark.parametrize('mode', [None, True, False, 1, 'unknown', {}, ['work_retirement']])
def test_business_wait_wire_rejects_unclosed_values(prompt, mode):
    configuration = thaw_json(prompt.configuration)
    configuration['execution_contract']['business_wait'] = mode
    with pytest.raises(DataflowError, match='business wait mode'):
        replace(prompt, configuration=configuration)


def test_business_wait_ports_effect_and_adapter_are_checked(prompt):
    configuration = thaw_json(prompt.configuration)
    configuration['execution_contract']['business_wait'] = 'finite_finish'
    with pytest.raises(DataflowError, match='business wait lacks'):
        replace(prompt, configuration=configuration)
    with pytest.raises(DataflowError, match='business wait lacks'):
        replace(prompt, effect='pure', configuration=thaw_json(prompt.configuration))
    configuration = thaw_json(prompt.configuration)
    configuration['binding_adapter']['adapter_id'] = 'user-forged'
    with pytest.raises(DataflowError, match='registered capability'):
        replace(prompt, configuration=configuration)
    configuration = thaw_json(prompt.configuration)
    configuration['execution_contract']['other_wait'] = True
    with pytest.raises(DataflowError, match='capability fields'):
        replace(prompt, configuration=configuration)


def test_optional_capability_survives_codec_and_old_absence_grants_nothing(prompt):
    assert business_wait_mode(prompt) == 'work_retirement'
    assert decode_wire(encode_wire(prompt, type_name='KernelSpec', bounds=PREFLIGHT_BOUNDS),
                       type_name='KernelSpec', bounds=PREFLIGHT_BOUNDS) == prompt
    configuration = thaw_json(prompt.configuration)
    configuration['execution_contract'].pop('business_wait')
    previous = replace(prompt, configuration=configuration)
    assert business_wait_mode(previous) is None
    assert decode_wire(encode_wire(previous, type_name='KernelSpec', bounds=PREFLIGHT_BOUNDS),
                       type_name='KernelSpec', bounds=PREFLIGHT_BOUNDS) == previous


def test_private_cli_and_mutable_calls_declare_wait_independent_of_pending(tmp_path, monkeypatch):
    from demiflow.execution.operator_bindings.dataflow_model_factory import PromptFactory, EmbeddingFactory
    from demiflow.operator_llm.parser import parse_prompt_pack
    from test_module_09_callback_fixture import PACK
    from demiflow.embeddings import EmbeddingModel
    def forbidden(*args, **kwargs):
        pytest.fail('passive declaration constructed an invocation owner')
    monkeypatch.setattr(PromptFactory, '__new__', forbidden)
    monkeypatch.setattr(EmbeddingFactory, '__new__', forbidden)
    rows = data.from_items([{'item': 'a'}])
    for options in ({}, {'sqlite_journal': {'path': str(tmp_path/'private.sqlite')}},
                    {'codex_exec': {'bin': str(tmp_path/'not-executed-cli')}}):
        spec = _kernel(rows.map_prompt('enrich', config=parse_prompt_pack(PACK),
            inputs={'payload': 'item'}, output='answer', options=options, concurrency=1))
        assert business_wait_mode(spec) == 'work_retirement'
        if options:
            assert 'pending_image' not in spec.configuration['execution_contract']
    embedding = _kernel(rows.map_embeddings(inputs={'text': 'item'}, model=EmbeddingModel('fixture', 'v1', 3,
                           'http://127.0.0.1:1/v1'), output='vector', concurrency=2, batch_size=2))
    assert business_wait_mode(embedding) == 'work_retirement'
    assert not (tmp_path/'private.sqlite').exists()


def test_sdk_arbitrary_callable_attributes_cannot_grant_wait():
    def arbitrary(row):
        pytest.fail('passive compiler executed user code')
    arbitrary.business_wait = 'work_retirement'
    arbitrary.execution_contract = {'business_wait': 'finite_finish'}
    assert business_wait_mode(_kernel(data.range(1).map(arbitrary))) is None


def test_same_validated_capability_ignores_domain_name_in_driver_and_worker(prompt, monkeypatch):
    driver, clock = _driver(monkeypatch)
    spec = NS(kind='unrelated-domain-name', configuration=prompt.configuration, inputs=prompt.inputs)
    driver._graph.nodes[0].kernel = spec
    driver._durable_residency = object()
    _wait(driver)
    clock[0] = 90
    driver._check_checkpoint_deadline()
    runner = _runner()
    runner.e = NS(_kernels={('call', 'p0'): NS(_spec=spec, business_call_activity=True)})
    runner._checkpoint_wait_requested = runner._park_wait_authorized = True
    runner._activity_generation = 1
    assert runner._checkpoint_wait_notification()['occurrence_id'] == 'call'


@pytest.mark.parametrize('finite', [False, True])
def test_yielded_results_do_not_count_downstream_backpressure_as_business_time(finite):
    runner = _runner()
    runner.e = NS(_kernels={})
    runner._checkpoint_wait_requested = runner._park_wait_authorized = True
    runner._activity_generation = 1
    mode = 'finite_finish' if finite else 'work_retirement'
    kernel = NS(business_call_activity=None, _spec=NS(kind='unrelated', inputs=(NS(requirement='finite_complete'),),
        configuration={'execution_contract': {'business_wait': mode}}), finish_replayable=False)
    closed = []
    def results():
        active = runner._checkpoint_finishes if finite else runner._checkpoint_business_calls
        assert active == {'call'}
        try:
            yield 1
            assert active == {'call'}
            yield 2
        finally:
            closed.append(True)
    raw = results()
    kernel.finish = lambda *args, **kwargs: raw
    iterator = (runner._finite_finish_iterator('call', kernel, 'main') if finite else
                runner._business_results('call', kernel, raw))
    assert next(iterator) == 1
    assert not runner._checkpoint_finishes and not runner._checkpoint_business_calls
    assert runner.notices[-1][1]['occurrence_id'] is None
    iterator.close()
    assert closed == [True]
    assert not runner._checkpoint_finishes and not runner._checkpoint_business_calls


@pytest.mark.parametrize('controlled', [False, True])
def test_real_concurrent_callback_wait_excludes_output_and_share_queues(controlled):
    import threading
    import time
    from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls
    entered, release, yielded = threading.Event(), threading.Event(), threading.Event()
    class Slots:
        generation = 0
        allowed = False
        held = 0
        def try_begin(self, occurrence):
            if not self.allowed:
                return None
            self.held += 1
            return object()
        def set_demand(self, occurrence, *, reason, desired):
            assert occurrence == 'call' and 0 <= desired <= 1
            self.reason, self.desired = reason, desired
        def callbacks_idle(self, occurrence):
            assert occurrence == 'call'
            return self.held == 0
        def finish(self, permit):
            self.held -= 1
    slots = Slots() if controlled else None
    calls = ConcurrentCalls(1, check_stop=lambda: None, execution_slots=slots,
                            occurrence_id='call')
    def compute(slot):
        assert calls.business_active
        entered.set()
        assert release.wait(3)
        yield 1
        yield 2
        yielded.set()
        yield 3
    def wait_for(predicate):
        end = time.monotonic() + 3
        while not predicate():
            assert time.monotonic() < end
            time.sleep(.005)
    try:
        list(calls.submit(compute, scope=lambda slot: 'a' * 64, input=row(0)))
        if controlled:
            wait_for(lambda: calls._call_states[0]['generation'] == 0)
            assert calls.pending and not calls.business_active and not entered.is_set()
            slots.allowed = True
            slots.generation += 1
            calls._activate_controlled()
        assert entered.wait(3) and calls.business_active
        release.set()
        wait_for(lambda: calls.jobs[0][1].full() and not calls.business_active)
        # The callback is blocked delivering its second row into the bounded
        # queue, while the original job/output/permit remain physically held.
        assert calls.pending and len(calls.jobs) == 1
        assert not yielded.is_set()
        if slots is not None:
            assert slots.held == 1
        actual = []
        while calls.pending:
            actual.extend(calls.poll(wait_for=True))
        assert actual == [1, 2, 3] and not calls.business_active
        if slots is not None:
            assert slots.held == 0
    finally:
        release.set()
        calls.close(timeout=3)


def test_business_failure_remains_primary_when_original_iterator_close_also_fails():
    runner = _runner()
    runner.e = NS(_kernels={})
    runner._checkpoint_wait_requested = runner._park_wait_authorized = True
    runner._activity_generation = 1
    failure = ValueError('original business failure')
    class Broken:
        def __iter__(self):
            return self
        def __next__(self):
            raise failure
        def close(self):
            raise RuntimeError('original iterator close failed')
    kernel = NS(business_call_activity=None, _spec=NS(configuration={
        'execution_contract': {'business_wait': 'work_retirement'}}))
    with pytest.raises(ValueError) as caught:
        list(runner._business_results('call', kernel, Broken()))
    assert caught.value is failure
    assert any('original iterator close failed' in note for note in failure.__notes__)
    assert not runner._checkpoint_business_calls


def test_cancel_does_not_hide_an_original_iterator_that_failed_to_close():
    runner = _runner()
    runner.e = NS(_kernels={})
    runner._checkpoint_wait_requested = runner._park_wait_authorized = True
    runner._activity_generation = 1
    class Unclosed:
        def __iter__(self):
            return self
        def __next__(self):
            return 1
        def close(self):
            raise RuntimeError('still physically open')
    kernel = NS(business_call_activity=None, _spec=NS(configuration={
        'execution_contract': {'business_wait': 'work_retirement'}}))
    result = runner._business_results('call', kernel, Unclosed())
    assert next(result) == 1
    with pytest.raises(RuntimeError, match='still physically open'):
        result.close()
    assert not runner._checkpoint_business_calls


def test_concurrent_business_failure_keeps_cause_when_iterator_close_also_fails():
    from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls
    failure = ValueError('original concurrent business failure')
    cleanup_allowed = [False]
    class Broken:
        def __iter__(self): return self
        def __next__(self): raise failure
        def close(self):
            if not cleanup_allowed[0]:
                raise RuntimeError('concurrent iterator close failed')
    calls = ConcurrentCalls(1, check_stop=lambda: None)
    try:
        with pytest.raises(ValueError) as caught:
            list(calls.submit(lambda slot: Broken(), scope=lambda slot: 'a' * 64, input=row(0)))
            while calls.pending:
                list(calls.poll(wait_for=True))
        assert caught.value is failure
        assert any('concurrent iterator close failed' in note for note in failure.__notes__)
        assert not calls.business_active
        with pytest.raises(RuntimeError, match='concurrent iterator close failed'):
            calls.close(timeout=3)
        assert calls.jobs  # The same original input/iterator still owes cleanup.
    finally:
        cleanup_allowed[0] = True
        calls.close(timeout=3)
    assert not calls.jobs
