"""Preparation through the current original deployment and driver owners."""
from contextlib import contextmanager

import pytest


def identity_row(row):
    return row


class PreparationOnly(Exception):
    pass


@contextmanager
def prepared(tmp_path, dataset, *, limits=None, options=None):
    from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
    from demiflow.execution.executors.dataflow_api import make_action_request, declare_action_v3
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.action_driver.services import admitted_worker_host, make_driver_services
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    options = options or {}
    configuration = ExecutionConfig(workers=options.get('max_active_workers', 8),
        partitions=options.get('default_partitions', 1), worker_mode=options.get('worker_mode', 'thread'))
    with pytest.raises(PreparationOnly):
        with RunContext.start(tmp_path / 'run', execution=configuration,
                limits={'checkpoint_rows': 2, 'max_scratch_bytes': 64 * 1024**2,
                    # Positive preparation includes the full completion format;
                    # the original 1 MiB case remains an explicit refusal test.
                    'max_state_bytes': 32 * 1024**2, 'max_control_bytes': 64 * 1024**2,
                    'max_row_bytes': 4096, 'max_batch_bytes': 4096, **(limits or {})}) as run:
            declaration = declare_action_v3(dataset._source, dataset._plan, kind='take_all',
                arguments={'max_rows': 100, 'max_bytes': 1048576}, sink_declaration=None)
            with run.action(declaration):
                request = make_action_request(dataset._executor, dataset._source, dataset._plan,
                    kind='take_all', arguments={'max_rows': 100, 'max_bytes': 1048576})
                policy, bounds = resolve_runtime_policy({'fusion': False, 'max_active_workers': 8, **options},
                                                        run.limits, provider='local')
                host = admitted_worker_host(request)
                services = make_driver_services(request.action, policy=policy, bounds=bounds,
                    deployment=host.control, exchange_shared_min_bytes=configuration.exchange_shared_min_bytes)
                execution = DataflowExecution(request, services=services)
                try:
                    execution.prepare()
                    yield execution
                finally:
                    execution.close()
                raise PreparationOnly()
