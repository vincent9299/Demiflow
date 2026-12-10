"""Explicit private deployment capacity for actual managed-training tests only."""
from contextlib import contextmanager

import pytest

from demiflow.execution.hosts.capacity import local_capacity_domain


@contextmanager
def managed_training_domain(root, *, scratch_bytes=2 << 20):
    """Declare host scratch without changing any run or job resource ceiling."""
    with local_capacity_domain(str(root / 'training-capacity'), scratch_bytes=scratch_bytes):
        yield


@pytest.fixture
def managed_training_capacity(tmp_path):
    """Opt-in fixture; ordinary tests and business projects acquire no capacity."""
    with managed_training_domain(tmp_path):
        yield
