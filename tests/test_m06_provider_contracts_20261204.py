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
