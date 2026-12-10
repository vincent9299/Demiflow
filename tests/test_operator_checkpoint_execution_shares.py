"""Independent saves preserve actual cross-action node/group slot ownership."""
from contextvars import copy_context
import threading
import time

import pytest

from demiflow import data
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from operator_execution_share_fixture import GatedScalar
from _worker_event_fixtures import events
from test_operator_checkpoint_execution import operator_store_capability


@pytest.mark.parametrize('mode', ['thread', 'process'])
@pytest.mark.parametrize('shared_node', [True, False])
@pytest.mark.parametrize('cap', [1, 2])
def test_reusable_grants_remain_bounded_and_fair_across_real_actions(
        tmp_path, monkeypatch, operator_store_capability, mode, shared_node, cap):
    from demiflow.execution.action_driver import dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    from demiflow.execution.worker import operator_plan
    limits_for = operator_plan.operator_checkpoint_limits
    def concurrent_windows(*args, **kwargs):
        # Both original candidate reservations must fit the shared 512 MiB
        # storage ceiling. Keep the complete real proof, with smaller windows;
        # this test exercises cross-action slots, not overcommitted disk space.
        return limits_for(*args, **{**kwargs, 'output_rows': min(kwargs.get('output_rows', 16), 16)})
    monkeypatch.setattr(operator_plan, 'operator_checkpoint_limits', concurrent_windows)
    path, release = tmp_path/'callbacks.jsonl', tmp_path/'release'
    config = ExecutionConfig(workers=4, partitions=1, worker_mode=mode,
        node_groups={} if shared_node else {'shared': cap})
    results, failures, threads = {}, [], []
    def consume(index, dataset):
        try:
            results[index] = dataset.take_all(max_rows=3, max_bytes=65536)
        except BaseException as error:
            failures.append(error)
    def wait_for(condition):
        deadline = time.monotonic() + 30
        while not condition():
            if failures:
                raise failures[0]
            assert time.monotonic() < deadline, 'original worker/control transition did not complete'
            time.sleep(.005)
    with RunContext.start(tmp_path/'run', execution=config, limits={
            'memory_bytes': 1536 << 20, 'max_scratch_bytes': 512 << 20,
            'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 90,
            'checkpoint_unconfirmed_rows': 8, 'checkpoint_unconfirmed_bytes': 32768}) as run:
        def pipeline(label):
            return data.range(3).map(GatedScalar(path, release, label), concurrency=1,
                node_concurrency=cap if shared_node else 1,
                concurrency_group=None if shared_node else 'shared')
        first = pipeline('A')
        datasets = (first, first if shared_node else pipeline('B'))
        try:
            for index, dataset in enumerate(datasets):
                context = copy_context()
                thread = threading.Thread(target=context.run, args=(consume, index, dataset))
                threads.append(thread)
                thread.start()
            wait_for(lambda: any(item['event'] == 'enter' for item in events(path)))
            wait_for(lambda: run._execution_shares is not None and len(run._execution_shares._actions) == 2)
            # Node/group concurrency is an upper bound. The same run's
            # completion/control and progress reservations can serialize
            # these actions even when two callback slots would be legal.
            assert 1 <= len([item for item in events(path) if item['event'] == 'enter']) <= cap
            assert not any(item['event'] == 'exit' for item in events(path))
        finally:
            release.touch()
            for thread in threads:
                thread.join(30)
        assert not any(thread.is_alive() for thread in threads)
        if failures:
            raise failures[0]
        assert results == {index: [{'id': i} for i in range(3)] for index in (0, 1)}
    active, peak = set(), 0
    for event in events(path):
        if event['event'] == 'enter':
            assert event['token'] not in active
            active.add(event['token'])
            peak = max(peak, len(active))
        else:
            assert event['token'] in active
            active.remove(event['token'])
    assert not active and 1 <= peak <= cap
