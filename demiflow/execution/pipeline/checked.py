"""Shared consumption scope and optional native observations.

Only NativeExecution owns managed admission. This module never interprets an
old authoring report, rewrites a plan, or binds a second executable contract.
"""
from contextlib import contextmanager
from contextvars import ContextVar
import json
import threading
from pathlib import Path

from demiflow.data.runtime_contract import RuntimeContractError

_CURRENT = ContextVar('demiflow_checked_execution', default=None)


def current():
    return _CURRENT.get()


def _equal(actual, expected, label):
    if json.dumps(actual, sort_keys=True, allow_nan=False) != json.dumps(expected, sort_keys=True, allow_nan=False):
        raise RuntimeContractError('Native plan differs at ' + label)


class _ExecutionObservations:
    def __init__(self, *, nodes, edges, actions, operators, source_root, limits, record, check_stop, observe=None, resource_root=None, work_root=None, report_digest=None, targets=None):
        self.nodes = {n['id']: n for n in nodes}
        self.parents = {n['id']: [] for n in nodes}
        for edge in sorted(edges, key=lambda e: e['port']):
            self.parents[edge['to']].append(edge['from'])
        self.actions = list(actions)
        self.operators = {(o['source'], o['name']): o for o in operators}
        self.source_root = Path(source_root).resolve()
        self.resource_root = Path(resource_root).resolve() if resource_root is not None else None
        self.work_root = Path(work_root).resolve() if work_root is not None else self.resource_root / 'work' if self.resource_root is not None else None
        self._limits, self.record, self.check_stop = limits, record, check_stop
        self.report_digest = report_digest
        self.targets = targets
        self.position, self.handles = 0, {}
        self.active = None
        self.operation_id = None
        self.instances = {}
        self.observe = observe
        self.operation_bindings = {}
        self.source_bindings = {}
        self.observations = {}
        self.occurrences = {}
        self.matching_action = None
        self.observation_lock = threading.RLock()
        self.last_flush = 0.0
        self.node_flushed = {}
        self.actor_bindings, self.actor_states = {}, {}
        self.node_actors = {}
        self.values = {}

    @property
    def limits(self):
        from demiflow.execution.pipeline.run_context import current_run
        run = current_run()
        if run is None:
            return self._limits
        from demiflow.execution.contracts.dataflow import PAYLOAD_FIELDS
        return {**self._limits, **{name: run.limits[name] for name in PAYLOAD_FIELDS}}

    from demiflow.execution.journal.dataflow_operator_observations import match_observation as _match

    from demiflow.execution.journal.dataflow_operator_observations import bind_observation_scope

    from demiflow.execution.journal.dataflow_operator_observations import progress

    from demiflow.execution.journal.dataflow_operator_observations import rows

    from demiflow.execution.journal.dataflow_operator_observations import duration

    from demiflow.execution.journal.dataflow_operator_observations import group_duration

    from demiflow.execution.journal.dataflow_operator_observations import actor_created

    from demiflow.execution.journal.dataflow_operator_observations import actor_lifecycle

    from demiflow.execution.journal.dataflow_operator_observations import worker_actor_lifecycle

    from demiflow.execution.journal.dataflow_operator_observations import flush_observations

    @contextmanager
    def bind_context(self):
        if current() is not None:
            raise RuntimeContractError('Checked execution cannot nest')
        token = _CURRENT.set(self)
        try:
            yield self
            if self.position != len(self.actions):
                raise RuntimeContractError('Flow did not execute all checked actions')
        finally:
            _CURRENT.reset(token)


class _Consumption:
    def __init__(self, owner, identity, source, plan):
        self.owner, self.identity = owner, identity
        self.source, self.plan, self.completed = source, plan, False

    def value(self, value):
        self.completed = True

    def materialized(self, handle):
        if self.owner is not None:
            self.owner.handles[id(handle)] = self.identity
            self.owner.record(self.identity, 'materialized', {'rows': handle.row_count})
            counters = {} if handle.row_count is None else {'rows_output': handle.row_count}
            self.owner.progress((self.identity, self.identity, 0), calls=1, **counters)
        self.completed = True

    def ran(self, result):
        """Record original run completion without inventing an unknown row count."""
        if self.owner is not None:
            rows = result.committed_output_rows
            self.owner.record(self.identity, 'consumed',
                {'rows': rows, 'completion': result.completion})
            counters = {} if rows is None else {'rows_output': rows}
            self.owner.progress((self.identity, self.identity, 0), calls=1, **counters)
        self.completed = True

    def consumed(self, *, rows=None):
        """Observe successful delivery/close; this is not a checkpoint ACK."""
        if rows is not None and (type(rows) is not int or rows < 0):
            raise RuntimeContractError('Invalid consumed row count')
        if self.owner is not None:
            self.owner.record(self.identity, 'consumed', {'rows': rows})
            counters = {} if rows is None else {'rows_output': rows}
            self.owner.progress((self.identity, self.identity, 0), calls=1, **counters)
        self.completed = True




@contextmanager
def action(kind, source, plan, spec=None, *, arguments=None):
    from contextlib import nullcontext
    from demiflow.execution.pipeline.run_context import execution_scope
    from demiflow.execution.seal.program_identity import plan_identity
    from demiflow.execution.contracts.pipeline import NATIVE_CONSUMPTION_KINDS
    if kind not in NATIVE_CONSUMPTION_KINDS and kind != 'from_items':
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        raise RecoveryContractError('Retired Dataset execution entry; use a current common consumer')
    from demiflow.execution.executors.plan_capture import current_capture
    capture = current_capture()
    if capture is not None:
        # Validate/build ordinary Dataset requests without allocating an implicit
        # run. The real request is intercepted at the single driver entry.
        from demiflow.execution.pipeline.run_context import payload_scope
        value = _Consumption(None, None, source, plan)
        with payload_scope(capture.context, plan, arguments=arguments, source=source,
                           physical_dataflow=True):
            yield value
        return
    owner = current()
    checks = (owner.action(kind, source, plan, spec, arguments) if owner is not None
              else nullcontext(_Consumption(None, None, source, plan)))
    if kind == "from_items":
        # A literal Dataset declaration must not allocate a run or write state.
        with checks as value:
            yield value
        return
    from demiflow.execution.pipeline.run_context import payload_scope
    with execution_scope() as run, payload_scope(run, plan,
            owner_limits=owner._limits if owner is not None else None, arguments=arguments,source=source,
            physical_dataflow=True), checks as value:
        declaration = plan_identity(kind, value.source, value.plan, spec, arguments)
        with run.action(declaration, action_id=value.identity) as execution:
            value.execution = execution
            try:
                yield value
            except GeneratorExit:
                # Closing a delivery iterator is a completed consumption boundary,
                # not proof that its full input ran. Inner adapters have drained
                # and preserved every handed-out artifact before this unwinds.
                if kind in {'iter_rows', 'iter_batches'} and execution.record['result'] is None:
                    execution.complete(dict(kind=kind, delivery='closed'))
                raise
            if execution.record["result"] is None:
                # Per-format durable adapters replace this delivery-only fact.
                # It is never proof that an arbitrary callback can be replayed.
                execution.complete(dict(kind=kind, delivery="completed"))
