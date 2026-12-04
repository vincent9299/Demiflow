"""IPC copies remain charged while the original parent has one public basis."""
import pytest
import pyarrow as pa
from demiflow.execution.contracts.buffer_layout import native_buffer_holding_facts, native_ipc_storage_bound
from demiflow.execution.contracts.native_ipc import admit_native_ipc_save
from demiflow.execution.contracts.record_codec import codec_workspace_scope
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_runtime_v3_c import bounds


def test_sizing_admission_precedes_arrow_and_keeps_real_copy_cost(monkeypatch):
    batch = pa.record_batch({'x': list(range(16384))}).slice(0, 1)
    facts = native_buffer_holding_facts(batch, bounds=bounds())
    seen = []
    actual = pa.ipc.get_record_batch_size
    def size(value):
        assert seen, 'Arrow sizing ran before its complete admission'
        return actual(value)
    monkeypatch.setattr(pa.ipc, 'get_record_batch_size', size)
    def admission(peak, retained, maximum, *, native_basis):
        assert len(native_basis) == 1
        part = native_basis[0]
        assert part['facts'].parent_spans == facts.parent_spans
        assert part['included_bytes'] == facts.backing_bytes + facts.layout_bytes
        assert peak - part['included_bytes'] >= 2 * facts.backing_bytes
        seen.append(peak)
    with codec_workspace_scope(admission):
        proof = native_ipc_storage_bound(batch, bounds=bounds())
    assert seen[0] >= proof['sizing_workspace_bytes']


def test_rejected_sizing_allocates_no_arrow_output(monkeypatch):
    batch = pa.record_batch({'x': list(range(16384))}).slice(0, 1)
    def no_size(*args):
        pytest.fail('Arrow sizing after refused admission')
    monkeypatch.setattr(pa.ipc, 'get_record_batch_size', no_size)
    def reject(peak, retained, maximum, *, native_basis):
        raise DataflowError('CAPACITY_PENDING', 'original window')
    with codec_workspace_scope(reject), pytest.raises(DataflowError, match='original window'):
        native_ipc_storage_bound(batch, bounds=bounds())


def test_save_basis_keeps_new_copies_and_rejects_changed_proof():
    batch = pa.record_batch({'x': list(range(16384))}).slice(0, 1)
    proof = native_ipc_storage_bound(batch, bounds=bounds())
    seen = []
    def admission(peak, retained, maximum, *, native_basis):
        seen.append((peak, native_basis))
    with codec_workspace_scope(admission):
        admit_native_ipc_save(batch, proof, bounds=bounds(), retained=2048)
    peak, basis = seen[0]
    assert peak >= proof['save_workspace_bytes'] + 2048
    assert peak - basis[0]['included_bytes'] >= proof['sizing_workspace_bytes'] + 4 * proof['storage_bytes']
    changed = dict(proof, save_workspace_bytes=proof['save_workspace_bytes'] - 1)
    with pytest.raises(DataflowError, match='original workspace proof'):
        admit_native_ipc_save(batch, changed, bounds=bounds())
