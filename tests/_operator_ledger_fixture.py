"""Prepare direct journal tests without inventing live independent Workers."""
from contextlib import contextmanager
from functools import partial
from unittest.mock import patch

from test_checkpoint_plan_storage import prepared as prepare_storage


@contextmanager
def prepared(*args, **kwargs):
    # These tests register synthetic work births and manipulate ledger facts
    # directly. Keep their original compatibility preparation; no actual
    # Worker is started, so default execution cleanup cannot obtain its exit
    # proof. Production independent execution has separate process/Ray tests.
    from demiflow.execution.action_driver import dataflow
    compile_plan = partial(dataflow.compile_physical_dataflow, _operator_checkpoints=False)
    with patch.object(dataflow, 'compile_physical_dataflow', compile_plan):
        with prepare_storage(*args, **kwargs) as value:
            yield value
