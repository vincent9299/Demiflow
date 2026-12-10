"""Tests enter the real managed capture/admission path, never a report executor."""
from demiflow.execution.host.control import NativeExecution, DEFAULT_LIMITS
from demiflow.execution.host.inspection import capture_managed_pipeline, native_submission_view, prepare_write_target
from demiflow.execution.contracts.pipeline import NATIVE_SEQUENCE_SUBMISSION_FORMAT


def native_context(entry, arguments, *, source_root, limits=None, report=None, **observations):
    limits = {**DEFAULT_LIMITS, **(limits or {})}
    captured = capture_managed_pipeline(entry, arguments, limits=limits)
    contract = captured.submission
    view = native_submission_view(captured)
    targets = contract['outputs']
    if report is not None and len(report['actions']) > 1:
        from demiflow.forge.runs.sequence_permissions import action_permissions, permitted_outputs
        permissions = action_permissions(report)
        contract = {**contract, 'format': NATIVE_SEQUENCE_SUBMISSION_FORMAT, 'permissions': permissions}
        targets = permitted_outputs(permissions)
    observations.setdefault('record', lambda *args: None)
    observations.setdefault('check_stop', lambda: None)
    observations.setdefault('resource_root', source_root)
    observations.setdefault('targets', {value['uri']: prepare_write_target(value) for value in targets})
    return NativeExecution(contract=contract, **{key: view[key] for key in ('nodes', 'edges', 'actions', 'operators')},
        source_root=source_root, limits=limits, **observations)


def write_receipt(result):
    """Read the one real whole-table ACK carried by RunResult."""
    from demiflow.lance.model import LanceWriteReceipt
    receipt, = result.write_receipts.values()
    assert receipt['status'] == 'committed'
    return LanceWriteReceipt.from_dict(receipt['data'])
