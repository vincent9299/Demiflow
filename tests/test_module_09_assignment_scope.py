"""Physical load validates exact sealed input facts before installing owners."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from test_runtime_v3_b import worker_env


def test_original_lease_stage_and_partition_membership_before_cache(tmp_path, monkeypatch):
    from copy import copy
    from demiflow.execution.seal import plan
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        original, worker = item.assignment, item.worker
        worker._validate_assignment(original)
        duplicate = copy(original.lease)
        object.__setattr__(duplicate, 'partition_ids', original.lease.partition_ids * 2)
        monkeypatch.setattr(plan, 'load_sealed_dataflow', lambda *a, **k: pytest.fail('invalid lease read plan'))
        changes = [
            replace(original, lease=replace(original.lease, stage_id='foreign-stage')),
            replace(original, lease=replace(original.lease, partition_ids=('foreign-partition',))),
            replace(original, lease=duplicate),
            replace(original, stages=original.stages * 2),
        ]
        for value in changes:
            with pytest.raises(DataflowError):
                worker.load(value)
            assert worker._state == 'constructed' and worker._cache is None


def test_sealed_source_and_exchange_fields_cannot_be_replaced_by_assignment(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        assignment = item.assignment
        graph, physical = env.execution._graph, env.execution._physical
        validate = DataflowWorkerExecutor._validate_sealed_inputs
        validate(assignment, graph, physical)
        output, = assignment.outputs
        split = assignment.source_splits[0]
        changes = [
            replace(assignment, outputs=(replace(output, credit_rows=output.credit_rows + 1),)),
            replace(assignment, outputs=assignment.outputs * 2),
            replace(assignment, inputs=assignment.outputs),
            replace(assignment, source_splits=(replace(split, source_id='f' * 64),)),
            replace(assignment, source_splits=assignment.source_splits * 2),
        ]
        for value in changes:
            with pytest.raises(DataflowError, match='Assignment'):
                validate(value, graph, physical)


def test_real_load_consumes_sealed_input_validation_before_transport_setup(tmp_path, monkeypatch):
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        original = DataflowWorkerExecutor._validate_sealed_inputs
        seen = []
        def validate(assignment, graph, physical):
            original(assignment, graph, physical)
            seen.append(assignment)
        monkeypatch.setattr(DataflowWorkerExecutor, '_validate_sealed_inputs', staticmethod(validate))
        item.worker.load(item.assignment)
        assert seen == [item.assignment] and item.worker._state == 'loaded'
        assert item.worker._peer is not None and not item.worker._kernels
