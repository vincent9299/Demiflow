"""Real M06/M14/M15 consumers: run against the recorded provider assembly.

These tests deliberately do not patch provider signatures or private fields.
An older provider is an integration failure, not a skipped success.
"""
from dataclasses import replace
import time

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.seal import plan as seal
from demiflow.execution.seal.sealed_plans import (
    load_execution_bindings, load_execution_plan, sealed_read_bounds,
)
from demiflow.execution.storage.objects import readonly_run_store
from test_m06_program_seal_contracts import sealed_action
from test_runtime_v3_d import ACTION, env


def test_real_store_mode_is_public_and_read_only(env):
    assert env.store.readonly is False
    with pytest.raises(AttributeError):
        env.store.readonly = True
    store = readonly_run_store(env.run_dir, store_id=env.store.store_id,
                               bounds=sealed_read_bounds())
    try:
        assert store.readonly is True
        with pytest.raises(AttributeError):
            store.readonly = False
    finally:
        store.close()


def test_real_bounded_plan_and_bindings_preserve_original_bundle(env):
    _, graph, physical, sealed = sealed_action(env)
    original = load_execution_plan(env.run_dir, ACTION)
    current = load_execution_plan(env.run_dir, ACTION, bounds=sealed_read_bounds(),
                                  deadline=time.monotonic() + 30)
    assert current == original
    assert (current['graph'], current['physical'], current['sealed']) == (graph, physical, sealed)
    projection = seal.read_sealed_projection(env.run_dir, ACTION, store=env.store,
                                             bounds=sealed_read_bounds())
    bindings = load_execution_bindings(env.run_dir, ACTION, sealed_plan=dict(version='v3', **projection))
    assert bindings['version'] == 'v3'


def test_real_initial_fact_budget_failure_then_retry_preserves_seal(env):
    sealed_action(env)
    original = env.run.journal.source_binding(ACTION + seal._SEAL_KEY)
    deadline = time.monotonic() + 30
    with pytest.raises(Exception) as caught:
        load_execution_plan(env.run_dir, ACTION,
                            bounds=replace(sealed_read_bounds(), max_resident_bytes=512),
                            deadline=deadline)
    # M15 keeps its original resource_limit protocol; M06 does not translate
    # a real fact-read failure into a damaged seal or silently retry it.
    assert getattr(caught.value, 'code', None) in {'resource_limit', 'BUDGET_EXCEEDED'}
    result = load_execution_plan(env.run_dir, ACTION, bounds=sealed_read_bounds(), deadline=deadline)
    assert result['facts'] == original


def test_real_compatibility_carrier_limit_and_expired_read_reject(env):
    sealed_action(env)
    with pytest.raises(DataflowError, match='BUDGET'):
        load_execution_plan(env.run_dir, ACTION, _max_carrier_bytes=1,
                            bounds=sealed_read_bounds(), deadline=time.monotonic() + 30)
    with pytest.raises(DataflowError, match='deadline'):
        load_execution_plan(env.run_dir, ACTION, bounds=sealed_read_bounds(),
                            deadline=time.monotonic() - 1)


def test_real_scratch_copy_failure_releases_reader_fd_and_retries(env, monkeypatch):
    import cloudpickle
    from demiflow.execution.seal.program_pickle import load_payload
    from demiflow.execution.storage.scratch import KernelScratch
    raw = cloudpickle.dumps({'sealed': [1, 2]})
    ref = env.store.put([raw], max_bytes=len(raw), media_type=seal.PAYLOAD_MEDIA)
    initial_files = env.store.open_file_slots
    reader = env.store.read(ref, max_bytes=len(raw))
    failure = OSError('original scratch write failed')
    with monkeypatch.context() as fault:
        def fail_write(*args):
            raise failure
        fault.setattr(KernelScratch, 'write_at', fail_write)
        with pytest.raises(OSError) as caught:
            load_payload(reader, store=env.store, payload_ref=ref, bounds=sealed_read_bounds())
        assert caught.value is failure
    # Keep both reader and traceback alive: release cannot depend on GC.
    assert env.store.open_file_slots == initial_files
    assert list(reader) == []
    assert load_payload(env.store.read(ref, max_bytes=len(raw)), store=env.store,
                        payload_ref=ref, bounds=sealed_read_bounds()) == {'sealed': [1, 2]}
    assert env.store.open_file_slots == initial_files


def test_real_m13_remaining_window_loads_plan_while_ack_stays_held(env):
    # Use the actual consumer's accounting, then the declared M06 entry and
    # actual M15/M14 readers. This does not certify unrelated M13 binary roots.
    from demiflow.execution.checkpoint.history import _source_recovery_workspace_bounds
    sealed_action(env)
    bounds = replace(sealed_read_bounds(), max_resident_bytes=64 << 20)
    deadline = time.monotonic() + 30
    original_ack = b'original-ack' * 1000
    state = {'deadline': deadline, 'acks': {'original': original_ack}}
    remaining = _source_recovery_workspace_bounds(state, bounds)
    assert 0 < remaining.max_resident_bytes < bounds.max_resident_bytes // 16
    plan = load_execution_plan(env.run_dir, ACTION, bounds=remaining, deadline=state['deadline'])
    assert plan['facts']['action_id'] == ACTION
    assert state == {'deadline': deadline, 'acks': {'original': original_ack}}
    assert state['acks']['original'] is original_ack
