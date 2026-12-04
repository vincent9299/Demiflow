"""Q13-NATIVE-P-FIXTURE: explicit seal facts for small-P transactions only.

This replaces only the public full-plan verification handoff in these tests.
The original graph, plan bytes, P, native ledger and all 13/14/15 operations
remain real. It is not evidence that the transaction plan can execute.
"""
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import replace

import pytest

_plans = ContextVar('m13_transaction_seals', default=None)


@contextmanager
def transaction_seal_scope():
    from demiflow.planning import dataflow_place
    from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
    plans = {}
    token = _plans.set(plans)
    original = dataflow_place.validate_physical_dataflow
    def validate(graph, physical, **kwargs):
        registered = plans.get(physical.plan_id)
        if registered is None:
            return original(graph, physical, **kwargs)
        assert registered == (graph, physical), 'Transaction seal changed its exact facts'
        # Keep all non-P checks at the actual public boundary. The full
        # infeasible-P rejection is exercised separately without this scope.
        ordinary = replace(physical, schema='demiflow.physical_dataflow.v5',
                           checkpoint_storage_bytes=None,
                           residency=replace(physical.residency, required_spill_bytes=0))
        ordinary = replace(ordinary, plan_id=compute_physical_digest(ordinary))
        return original(graph, ordinary, **kwargs)
    try:
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(dataflow_place, 'validate_physical_dataflow', validate)
            yield
    finally:
        _plans.reset(token)


def register_transaction_seal(graph, physical):
    plans = _plans.get()
    assert plans is not None, 'Small-P transaction needs its explicit fixture scope'
    assert physical.checkpoint_storage_bytes is not None
    prior = plans.setdefault(physical.plan_id, (graph, physical))
    assert prior == (graph, physical)

