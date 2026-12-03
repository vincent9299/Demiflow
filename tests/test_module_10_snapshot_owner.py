"""Pending capability never executes user getters or accepts a lookalike owner."""
from types import SimpleNamespace

import pytest

from demiflow.execution.operator_bindings.state import snapshot_ready


def spec(mode='none'):
    return SimpleNamespace(configuration={'execution_contract': {
        'snapshot_mode': mode, 'pending_image': {'snapshot_pending': True}}})


def test_arbitrary_owner_properties_are_not_snapshot_probes():
    class Owner:
        @property
        def _native_recovery(self):
            raise AssertionError('user getter ran during passive snapshot query')
        @property
        def _runtime(self):
            raise AssertionError('user getter ran during passive snapshot query')
    assert not snapshot_ready(Owner(), spec=spec(), pending=True)
    assert not snapshot_ready(SimpleNamespace(_native_recovery=SimpleNamespace(row_local=True)),
                              spec=spec(), pending=True)


def test_only_original_exact_embedding_recovery_can_supply_row_local_fact():
    from demiflow.embeddings.runtime import EmbeddingActor
    from demiflow.execution.operator_bindings.dataflow_model_journal import RemoteEmbeddingRecovery
    owner = object.__new__(EmbeddingActor)
    recovery = object.__new__(RemoteEmbeddingRecovery)
    owner._native_recovery = recovery
    recovery.actor, recovery.row_local = owner, True
    assert snapshot_ready(owner, spec=spec(), pending=True)
    recovery.actor = object()
    assert not snapshot_ready(owner, spec=spec(), pending=True)
    recovery.actor, recovery.row_local = owner, False
    assert not snapshot_ready(owner, spec=spec(), pending=True)
    owner._native_recovery = SimpleNamespace(actor=owner, row_local=True)
    assert not snapshot_ready(owner, spec=spec(), pending=True)


@pytest.mark.parametrize('mode', ['versioned', 'unsupported'])
@pytest.mark.parametrize('pending', [False, True])
def test_unavailable_snapshot_mode_is_an_explicit_recovery_restriction(mode, pending):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with pytest.raises(DataflowError) as caught:
        snapshot_ready(object(), spec=spec(mode), pending=pending)
    assert caught.value.code == 'UNSUPPORTED_CAPABILITY'


def test_quiescent_requires_real_drain_and_none_does_not_claim_input_membership():
    assert not snapshot_ready(object(), spec=spec('quiescent'), pending=True)
    assert snapshot_ready(object(), spec=spec('quiescent'), pending=False)
    value = SimpleNamespace(configuration={'execution_contract': {'snapshot_mode': 'none'}})
    assert snapshot_ready(object(), spec=value, pending=True)
