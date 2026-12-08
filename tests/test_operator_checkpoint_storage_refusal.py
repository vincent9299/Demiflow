"""Insufficient checkpoint storage remains a resource refusal, not a missing adapter."""
import pytest
import pyarrow as pa

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.capacity import local_capacity_domain
from demiflow.execution.pipeline.run_context import RunContext
from test_host_domain_proofs import declaration


@pytest.mark.parametrize('scratch', [512 << 20, 2 << 30])
def test_real_join_storage_refusal_preserves_owner_support_and_original_budget(tmp_path, scratch):
    import lance
    path = str(tmp_path / 'source.lance')
    lance.write_dataset(pa.table({'id': list(range(32)), 'value': list(range(32))}), path)
    limits = dict(memory_bytes=4 << 30, max_scratch_bytes=scratch,
        max_state_bytes=2 << 20, max_control_bytes=32 << 20, max_row_bytes=4096,
        max_batch_bytes=32 << 20, timeout_s=120,
        checkpoint_unconfirmed_rows=64, checkpoint_unconfirmed_bytes=262144)
    def execute():
        with RunContext.start(tmp_path / 'run', limits=limits,
                execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')) as run:
            result = data.read_lance(path, version=1).join(
                data.from_items([{'id': 3, 'label': 7}]), on='id').take_all(max_rows=32, max_bytes=1 << 20)
            assert run.limits['max_scratch_bytes'] == scratch
            return result
    with local_capacity_domain(str(tmp_path / 'capacity'), store_capabilities=declaration(tmp_path)):
        if scratch == 512 << 20:
            with pytest.raises(DataflowError) as failure:
                execute()
            assert failure.value.code == 'RESOURCE_INFEASIBLE'
            assert 'checkpoint storage' in str(failure.value)
        else:
            assert execute() == [{'id': 3, 'value': 3, 'label': 7}]
