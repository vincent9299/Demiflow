"""Real storage fixtures with the original admitted deployment and sealed action."""
from contextlib import contextmanager

import pytest


class PreparationOnly(Exception):
    """Exit the prepared action without pretending that business work completed."""


def record(row, bounds, *, materials=(), position=None):
    """The same original Record fixture, without importing retired run entrypoints."""
    import hashlib
    from demiflow.execution.contracts.dataflow import Record
    from demiflow.execution.contracts.record_codec import row_bytes
    return Record(hashlib.sha256(b'id').hexdigest(), position or {}, None, row,
                  row_bytes(row, max_bytes=bounds.max_row_bytes), 0, material_refs=materials)


@contextmanager
def prepared(tmp_path, dataset, *, limits=None, options=None):
    """Prepare using current owners; keep all physical and journal checks active."""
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
                    # Full current completion/capture envelopes need more than
                    # the obsolete fixture's 1 MiB, without changing row limits.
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
