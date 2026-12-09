"""Prepare direct journal tests without inventing live independent Workers."""
from contextlib import contextmanager, nullcontext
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
    from demiflow.planning.dataflow_place import compile_physical_dataflow
    # An explicit independent-protocol fixture owns its synthetic exit facts.
    # Preserve that selection; only unqualified direct-ledger preparation
    # uses the original compatibility plan.
    protocol = (patch.object(dataflow, 'compile_physical_dataflow',
        partial(compile_physical_dataflow, _operator_checkpoints=False))
        if dataflow.compile_physical_dataflow is compile_physical_dataflow else nullcontext())
    with protocol:
        with prepare_storage(*args, **kwargs) as value:
            yield value
