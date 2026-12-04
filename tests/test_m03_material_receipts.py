"""All already-adopted selected captures enter the original ACK preflight list."""
from types import SimpleNamespace as NS
import pytest
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.contracts.dataflow_errors import DataflowError


def test_business_and_each_selected_capture_keep_separate_original_receipt_targets():
    endpoint = NS(worker_identity=('allocation', 'boot'))
    contribution = NS(allocation_id='allocation', boot_id='boot', cut_id='cut',
        work_id='work', completion_ref=None)
    fragments = {key: dict(identity=('work', 'stream'), endpoint=endpoint, adopted=object())
                 for key in ('selected-1', 'selected-2')}
    execution = NS(_endpoints={'allocation': endpoint}, _contributions={'work': contribution},
        _cut=NS(cut_id='cut'), _capture_round=NS(chunk=False,
            registrations={'work': NS(capture_id='business')}, gaps=NS(fragments=fragments)))
    targets = DataflowExecution._publication_receipts(execution)
    assert targets == tuple((endpoint, contribution, key)
                           for key in ('business', 'selected-1', 'selected-2'))
    fragments['selected-2']['adopted'] = None
    with pytest.raises(DataflowError, match='saved/adopted'):
        DataflowExecution._publication_receipts(execution)
    fragments['selected-2']['adopted'] = object()
    contribution.completion_ref = object()
    with pytest.raises(DataflowError, match='saved/adopted'):
        DataflowExecution._publication_receipts(execution)
