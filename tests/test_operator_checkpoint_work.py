"""Original work assembly components; this is not SDK protocol activation."""
from dataclasses import replace
from types import SimpleNamespace
import threading
import time

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.operator import OperatorKernel
from demiflow.execution.worker.frame_workspace import FrameWorkspace
from demiflow.execution.worker.mailbox import ControlMailbox
from demiflow.execution.worker.operator_checkpoint_work import OperatorCheckpointWork
from test_module_09_kernel_work_binding import bound_services
from test_operator_checkpoint_storage import worker_store
from test_operator_checkpoint_spec import specification
from test_runtime_v3_d import make_record


def test_work_assembly_binds_real_kernel_before_start_and_releases_original_holds(tmp_path):
    with worker_store(tmp_path, dataset=data.range(3).select_columns(['id'])) as (
            execution, ledger, candidate, work, client, _, wire):
        bounds, wake = execution._bounds, threading.Event()
        original = execution._store.with_journal(client)
        services = bound_services(store=original, bounds=bounds)
        services.work, services.assignment_epoch = work, 1
        services.assignment = client._root._grant_assignment
        # Explicit component workspace: the old SDK preparation has no new
        # placement/O proof. No launch, new protocol seal or SDK claim occurs.
        workspace = FrameWorkspace(64 << 20, lambda *args: wake.set())
        mailbox = ControlMailbox(bounds=bounds, check_stop=lambda: None)
        physical = replace(execution._physical, operator_checkpoint=specification(execution))
        nodes = {node.occurrence_id: node for node in execution._graph.nodes}
        executor = SimpleNamespace(_physical=physical, _services=services, _work_binding=(work, 1),
            _frame_workspace=workspace, assignment=services.assignment, _checkpoint_saver=None,
            _work_restore_ref=None, _input_specs=(), _output_specs=(), _node_specs=nodes,
            _graph=execution._graph, source_splits=physical.splits,
            _mailbox=mailbox, _wake_checkpoint=wake.set)
        owner = OperatorCheckpointWork(executor)
        occurrence = candidate['unit']['occurrence_id']
        kernel = OperatorKernel(nodes[occurrence].kernel, services=services, partition_id=work.partition_id)
        try:
            assert owner.controller.saver is executor._checkpoint_saver
            unit = owner.bind_kernel(occurrence, kernel)
            assert kernel._operator_inputs and not kernel._started
            kernel.start()
            port = kernel.spec.inputs[0].name
            incoming = dict(producer_unit_id='a' * 64, edge_id='input', output_port='out',
                target_partition=work.partition_id, route_epoch=0)
            record = make_record(0, {'id': 0}, bounds)
            with unit.slot.mutation():
                admission = unit.inputs.begin(incoming, port, 0)
                assert len(list(kernel.push(port, record, input_token=admission.token))) == 1
                unit.inputs.absorbed(admission)
            assert unit.capture_inputs()[0]['completed'] == ((0, 1),)
            owner.poll()
            assert not mailbox.drain(max_events=10)  # Incomplete runner binding grants no saving.
            assert workspace.query() < workspace.limit
        finally:
            kernel.close()
            owner.close(deadline=time.monotonic() + bounds.timeout_ms / 1000)
            mailbox.close()
            original.close()
            assert workspace.query() == workspace.limit
        with pytest.raises(DataflowError, match='Closed operator progress'):
            unit.inputs.begin(incoming, port, 1)
        executor._checkpoint_saver = None
        executor._frame_workspace = FrameWorkspace(1024, lambda *args: None)
        with pytest.raises(DataflowError, match='sealed resident window'):
            OperatorCheckpointWork(executor)
        assert executor._frame_workspace.query() == 1024
