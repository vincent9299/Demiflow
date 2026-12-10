"""2026-12-04 M01 contracts; explicit provider seams never prove joint closure."""
from contextvars import Context, ContextVar
from dataclasses import FrozenInstanceError, replace
import gc
import hashlib
import threading
import weakref
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.pipeline import checked
from demiflow.execution.pipeline.run_context import RunContext, ExecutionConfig, bind_iteration, current_run, execution_scope
from demiflow.execution.pipeline.checked import _ExecutionObservations
from test_module_01_run_context import private_resources


@pytest.fixture(autouse=True)
def source_entry_seam(monkeypatch):
    from demiflow.execution.checkpoint import history
    monkeypatch.setattr(history, 'capture_run_source_recovery', lambda run, *, bounds: object(), raising=False)


class Rows:
    def __init__(self, release, marker=None):
        self.release, self.marker = release, marker
        self.reads = self.closes = 0
        self.failure = OSError('original reader still owns its resource')

    def __iter__(self):
        return self

    def __next__(self):
        self.reads += 1
        return self.reads

    def close(self):
        self.closes += 1
        if self.marker is not None:
            assert self.marker.get() == 'original'
        if not self.release.is_set():
            raise self.failure


def test_C01_1_retry_keeps_original_rows_context_and_stops_reads(tmp_path):
    release, marker = threading.Event(), ContextVar('original-marker')
    with RunContext.start(tmp_path / 'run') as run:
        marker.set('original')
        rows = Rows(release, marker)
        iterator = bind_iteration(rows)
        marker.set('foreign')
        assert next(iterator) == 1
        for _ in range(3):
            with pytest.raises(OSError) as error:
                iterator.close()
            assert error.value is rows.failure and iterator._rows is rows
            assert iterator in run._cleanup_owners
            with pytest.raises(StopIteration):
                next(iterator)
        release.set()
        iterator.close()
        iterator.close()
        assert rows.reads == 1 and rows.closes == 4
        assert iterator._context is None and iterator not in run._cleanup_owners


def test_C01_3_dropped_iterator_and_business_error_hold_run_until_original_cleanup(tmp_path, monkeypatch):
    from demiflow.execution.storage import gc as material_gc
    release, calls = threading.Event(), []
    failure = RuntimeError('business first')
    run = RunContext.start(tmp_path / 'run', execution=ExecutionConfig())
    monkeypatch.setattr(material_gc, 'finish_run_gc', lambda journal, fence, *, bounds, deadline:
                        (calls.append('gc') or {'removed': 0, 'bytes': 0}))
    try:
        with pytest.raises(RuntimeError) as raised:
            with run:
                run.request_material_gc(run._run_control_bounds)
                rows = Rows(release)
                iterator = bind_iteration(rows)
                retained = weakref.ref(iterator)
                with pytest.raises(OSError):
                    iterator.close()
                del iterator
                gc.collect()
                assert retained() is not None
                raise failure
        assert raised.value is failure and run._lease is not None and run.active
        assert not calls and run._drain_finalizer.is_alive()
        assert run.default_executor._local_kernel_closed is False
    finally:
        release.set()
        if hasattr(run, '_drain_finalizer'):
            run._drain_finalizer.join(5)
    assert not run._drain_finalizer.is_alive()
    assert run._lease is None and not run.active and not run._cleanup_owners
    assert calls == ['gc'] and run.journal.execution_status()['status'] == 'failed'
    assert any('reader' in note for note in failure.__notes__)


@pytest.mark.parametrize('failure_before_exit', [False, True])
def test_C01_3_implicit_run_is_adopted_on_first_pull_and_retained_across_close(failure_before_exit):
    release = threading.Event()
    class ImplicitRows(Rows):
        def __next__(self):
            if not self.reads:
                self.scope = execution_scope()
                self.run = self.scope.__enter__()
                self.exited = False
            return super().__next__()
        def close(self):
            if failure_before_exit and not release.is_set():
                return super().close()
            if not self.exited:
                self.exited = True
                self.scope.__exit__(None, None, None)
            return super().close()
    rows = ImplicitRows(release)
    iterator = bind_iteration(rows)
    assert current_run() is None and not hasattr(rows, 'run')
    assert next(iterator) == 1 and current_run() is None
    run = rows.run
    assert iterator in run._cleanup_owners
    try:
        with pytest.raises(OSError):
            iterator.close()
        assert run._lease is not None and iterator._rows is rows
        release.set()
        iterator.close()
    finally:
        release.set()
        iterator.close()
        if hasattr(run, '_drain_finalizer'):
            run._drain_finalizer.join(5)
    assert rows.reads == 1 and run._lease is None and not run._cleanup_owners


def test_owner_ports_4_distinguishes_actions_and_checks_original_completion(tmp_path):
    ready, owner1, owner2 = threading.Event(), object(), object()
    checks = []
    def pending():
        checks.append('check')
        if not ready.is_set():
            raise OSError('second action pending')
    with RunContext.start(tmp_path / 'run') as run:
        with run.action({'kind': 'run'}) as first:
            run.register_cleanup_blocker(first, owner=owner1, retry=lambda: None, check_complete=lambda: None)
            first.complete({'done': True})
        with run.action({'kind': 'run'}) as second:
            retry = lambda: None
            run.register_cleanup_blocker(second, owner=owner2, retry=retry, check_complete=pending)
            run.register_cleanup_blocker(second, owner=owner2, retry=retry, check_complete=pending)
            second.complete({'done': True})
        run.release_cleanup_blocker(first, owner=owner1)
        assert len(run._cleanup_owners) == 1
        with pytest.raises(RecoveryContractError, match='matching'):
            run.release_cleanup_blocker(first, owner=owner2)
        with pytest.raises(OSError):
            run.release_cleanup_blocker(second, owner=owner2)
        assert len(run._cleanup_owners) == 1
        ready.set()
        run.release_cleanup_blocker(second, owner=owner2)
        assert not run._cleanup_owners


def test_owner_ports_4_failed_action_cleanup_is_retried_by_same_run(tmp_path):
    ready, retried = threading.Event(), threading.Event()
    run = RunContext.start(tmp_path / 'run')
    def retry():
        retried.set()
        if not ready.is_set():
            raise OSError('original action cleanup pending')
    def check():
        if not ready.is_set():
            raise OSError('original action not completed')
    try:
        with pytest.raises(OSError):
            with run:
                with run.action({'kind': 'run'}) as action:
                    run.register_cleanup_blocker(action, owner=retry, retry=retry, check_complete=check)
                    action.complete({'done': True})
        assert retried.is_set() and run._lease is not None
    finally:
        ready.set()
        run._drain_finalizer.join(5)
    assert run._lease is None and not run._cleanup_owners


def test_compilation_context_freezes_each_action_and_never_reads_foreign_context(tmp_path):
    source, operation = object(), object()
    owner = _ExecutionObservations(nodes=(), edges=(), actions=('action-1', 'action-2'), operators=(),
        source_root=tmp_path, limits={}, record=lambda *args: None, check_stop=lambda: None,
        report_digest='a' * 64)
    with RunContext.start(tmp_path / 'run') as run:
        for number in (1, 2):
            name = 'action-' + str(number)
            owner.active = name
            owner.source_bindings[id(source)] = (name, 'source', 0)
            owner.operation_bindings[id(operation)] = (name, 'operation', 0)
            token = checked._CURRENT.set(owner)
            try:
                with run.action({'kind': 'run'}, action_id=name) as action:
                    port = Context().run(action.compilation_context)
                    owner.source_bindings.clear()
                    assert port.report_bindings.source(source) == (name, 'source', 0)
                    assert port.report_bindings.operation(operation) == (name, 'operation', 0)
                    assert port.report_bindings.action('foreign') is None
                    assert not port.managed and port.admit_compiled is None
                    with pytest.raises(FrozenInstanceError):
                        port.managed = True
                    action.complete({'done': True})
                with pytest.raises(RecoveryContractError, match='scope'):
                    action.compilation_context()
            finally:
                checked._CURRENT.reset(token)
        with run.action({'kind': 'run'}) as ordinary:
            token = checked._CURRENT.set(owner)
            try:
                empty = ordinary.compilation_context()
                assert empty.report_bindings is empty.report_digest is empty.admit_compiled is None
            finally:
                checked._CURRENT.reset(token)
            ordinary.complete({'done': True})


def test_control_budget_owner_preserves_existing_account_and_lifecycle(tmp_path, monkeypatch):
    from demiflow.execution.scheduler import driver_control
    calls = []
    def prepare(existing, **options):
        calls.append((existing, options))
        if options['operation_bytes']:
            raise ValueError('original rebind failure')
        return account
    run = RunContext.start(tmp_path / 'run')
    with pytest.raises(RecoveryContractError):
        run.bind_driver_control_budget(capacity_bytes=1, raw_window_bytes=0)
    with run:
        account = run._driver_control_budget
        monkeypatch.setattr(driver_control, 'prepare_control_budget', prepare)
        assert run.bind_driver_control_budget(capacity_bytes=10, raw_window_bytes=2) is account
        with pytest.raises(ValueError):
            run.bind_driver_control_budget(capacity_bytes=10, raw_window_bytes=2, operation_bytes=1)
        assert run.bind_driver_control_budget(capacity_bytes=10, raw_window_bytes=2) is account
    with pytest.raises(RecoveryContractError):
        run.bind_driver_control_budget(capacity_bytes=10, raw_window_bytes=2)
    assert [value[0] for value in calls] == [account, account, account]


def test_material_gc_merges_budget_preserves_failure_and_returns_result(tmp_path, monkeypatch):
    from demiflow.execution.storage import gc as material_gc
    calls = []
    with RunContext.start(tmp_path / 'run') as run:
        first = run._run_control_bounds
        tight = replace(first, max_control_bytes=first.max_control_bytes // 2, timeout_ms=1000)
        run.request_material_gc(first)
        run.request_material_gc(tight)
        budget = run._material_gc_pending
        def collect(journal, fence, *, bounds, deadline):
            assert journal is run.journal and fence == run.fence and bounds is budget
            calls.append(deadline)
            if len(calls) == 1:
                raise OSError('original GC unresolved')
            return {'removed': 0, 'bytes': 0}
        monkeypatch.setattr(material_gc, 'finish_run_gc', collect)
        with pytest.raises(OSError):
            run._finish_material_gc()
        assert run._material_gc_pending is budget
        assert budget.max_control_bytes == tight.max_control_bytes
    assert len(calls) == 2 and run._material_gc_pending is None
    assert run._material_gc_result == {'removed': 0, 'bytes': 0}


def test_artifact_verifier_is_same_verify_only_owner_after_exit_and_rechecks_bytes(tmp_path):
    path = tmp_path / 'confirmed'
    path.write_bytes(b'one')
    digest = hashlib.sha256(b'one').hexdigest()
    with RunContext.start(tmp_path / 'run') as run:
        verifier = run.artifact_proof_verifier()
        assert verifier is run.artifact_proof_verifier()
        verifier.verify(path, 3, digest)
    assert verifier is run.artifact_proof_verifier()
    assert not hasattr(verifier, 'values') and not hasattr(verifier, 'capacity')
    verifier.verify(path, 3, digest)
    path.write_bytes(b'two')
    with pytest.raises(RecoveryContractError, match='checksum'):
        verifier.verify(path, 3, digest)


def test_compilation_managed_capability_is_original_and_cannot_outlive_action(tmp_path, monkeypatch):
    from demiflow.execution.pipeline import managed_native
    # Isolate 01's capability lifetime, not 04/06 sealed-plan authorization.
    monkeypatch.setattr(managed_native, 'validate_native_submission', lambda contract, *, limits: None)
    owner = managed_native.NativeExecution(contract={'format': managed_native.FORMAT, 'kind': 'run'},
        nodes=(), edges=(), actions=('action-1',), operators=(), source_root=tmp_path,
        limits={}, record=lambda *args: None, check_stop=lambda: None)
    calls, compiled, bounds = [], object(), object()
    owner.admit_compiled = lambda request, result, *, bounds: (calls.append((request, result, bounds)) or result)
    with RunContext.start(tmp_path / 'run') as run:
        owner.active = 'action-1'
        token = checked._CURRENT.set(owner)
        try:
            with run.action({'kind': 'run'}) as action:
                port = action.compilation_context()
                request = SimpleNamespace(action=action)
                assert port.managed and Context().run(port.admit_compiled, request, compiled, bounds=bounds) is compiled
                with pytest.raises(RecoveryContractError, match='another action'):
                    port.admit_compiled(SimpleNamespace(action=object()), compiled, bounds=bounds)
                action.complete({'done': True})
        finally:
            checked._CURRENT.reset(token)
        with pytest.raises(RecoveryContractError, match='scope'):
            port.admit_compiled(request, compiled, bounds=bounds)
    assert calls == [(request, compiled, bounds)]


def test_sender_ports_forward_same_run_bounds_even_when_caller_bounds_differ(tmp_path, monkeypatch):
    from demiflow.execution.contracts.request_shares import QuotaLimit, RequestPolicyDeclaration, RequestResourceDeclaration
    from demiflow.execution.journal.run_journal import RunJournal
    from demiflow.execution.pipeline.run_context import _REQUEST_SENDER_ORIGIN
    config = ExecutionConfig(request_policies={'policy': RequestPolicyDeclaration()},
        request_resources={'target': RequestResourceDeclaration('target', 'service', limit=QuotaLimit(1),
                                                              origins=('https://native.example',))})
    seen, binding = [], object()
    def record(journal, fence, value, *, provider_uid, bounds):
        assert value is binding and provider_uid == 'original-provider'
        seen.append(('record', bounds))
        if journal.source_binding(_REQUEST_SENDER_ORIGIN) is None:
            journal.bind_source(fence, _REQUEST_SENDER_ORIGIN, {'original': True})
    def exited(journal, *, run_id, prior_attempt, bounds):
        assert run_id == original.ref.run_id and prior_attempt == original.attempt
        seen.append(('exit', bounds))
        return True
    monkeypatch.setattr(RunJournal, 'record_request_sender', record)
    monkeypatch.setattr(RunJournal, 'request_senders_exited', exited)
    with pytest.raises(RuntimeError, match='interrupt original'):
        with RunContext.start(tmp_path / 'run', execution=config) as original:
            original.record_request_sender_admission(binding, provider_uid='original-provider')
            assert seen[-1][1] is original._run_control_bounds
            raise RuntimeError('interrupt original')
    with RunContext.resume(original.ref) as resumed:
        other = replace(resumed._run_control_bounds, max_nodes=resumed._run_control_bounds.max_nodes // 2)
        resumed.get_request_shares(bounds=other)
        assert seen[-1][1] is resumed._run_control_bounds and seen[-1][1] is not other
    assert [entry[0] for entry in seen] == ['record', 'exit']


def test_C01_3_registration_budget_is_shared_with_action_blockers(tmp_path):
    release = threading.Event();release.set()
    with RunContext.start(tmp_path / 'run') as run:
        iterators = [bind_iteration(Rows(release)) for _ in range(1024)]
        with run.action({'kind': 'run'}) as action:
            with pytest.raises(RecoveryContractError, match='bounded metadata'):
                run.register_cleanup_blocker(action, owner=action, retry=lambda: None, check_complete=lambda: None)
            action.complete({'done': True})
        iterators[0].close()
        extra = bind_iteration(Rows(release))
        assert len(run._cleanup_owners) == 1024
    assert not run._cleanup_owners and extra._cleanup_complete


def test_C01_3_normal_implicit_exhaustion_finishes_once_without_false_failure():
    runs = []
    def source():
        with execution_scope() as run:
            runs.append(run)
            yield 1
    iterator = bind_iteration(source())
    assert list(iterator) == [1]
    run = runs[0]
    assert getattr(run, '_drain_finalizer', None) is None
    assert run._lease is None and run._drain_failure is None
    assert run.journal.execution_status()['status'] == 'succeeded'


def test_C01_3_implicit_drain_start_failure_keeps_reachable_original_retry(monkeypatch):
    original_start = threading.Thread.start
    def start(thread):
        if thread.name == 'demiflow-owned-writer-drain':
            raise RuntimeError('cannot start original drain follower')
        return original_start(thread)
    monkeypatch.setattr(threading.Thread, 'start', start)
    release = threading.Event()
    class ImplicitRows(Rows):
        def __next__(self):
            self.scope = execution_scope()
            self.run = self.scope.__enter__()
            self.exited = False
            return super().__next__()
        def close(self):
            # Fail while the original implicit scope is still active, so
            # its follower really attempts to start and must remain retryable.
            super().close()
            if not self.exited:
                self.exited = True
                self.scope.__exit__(None, None, None)
    rows = ImplicitRows(release)
    iterator = bind_iteration(rows)
    assert next(iterator) == 1
    try:
        with pytest.raises(OSError, match='original reader') as failure:
            iterator.close()
        assert failure.value is rows.failure
        assert any('drain follower' in note for note in getattr(failure.value, '__notes__', ()))
        run = rows.run
        assert iterator._rows is not None and run._lease is not None
    finally:
        release.set()
        iterator.close()
    assert run._lease is None and not run._cleanup_owners
