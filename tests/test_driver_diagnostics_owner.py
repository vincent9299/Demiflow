"""Real optional writer lifetime is separate from the original run lease."""
from base64 import b64encode
from dataclasses import replace
from threading import Event
import time

from demiflow.execution.contracts.dataflow import WorkerEvent, thaw_json
from demiflow.execution.journal.diagnostic_buffer import SAMPLE
from demiflow.execution.journal.driver_diagnostics import start_driver_diagnostics
from demiflow.execution.journal.run_telemetry import Telemetry, latest
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.scheduler.control_budget import ControlBudget
from test_optional_sample_exporter import wait_for


def budget():
    return ControlBudget(capacity_bytes=1 << 20, completion_bytes=1 << 18, optional_bytes=65536)


def start(run, account, action='action-1', **kw):
    return start_driver_diagnostics(run, action_id=action, occurrences=('node-a', 'node-b'),
        budget=account, capacity_bytes=65536, probabilities=(('callback_timing', 1.),),
        target=kw.get('target', run.directory))


def event(run, raw):
    return WorkerEvent('demiflow.dataflow_event.v4', 'progress', '2' * 64,
        run.ref.run_id, run.attempt, run.fence, 'allocation', 'boot', 0, 'scope', run.attempt,
        None, {'occurrence_id': 'node-a', 'partition_id': 'p0',
               'metrics': {'rows_input': None, 'rows_output': 1},
               'diagnostic_samples': b64encode(raw).decode('ascii')},
        work_id='1' * 64, assignment_epoch=1)


def test_same_run_cannot_stack_a_second_writer_or_refund_first_before_exit(tmp_path, monkeypatch):
    entered, release = Event(), Event()
    original = Telemetry.write

    def blocked(store, value):
        entered.set()
        assert release.wait(5)
        return original(store, value)

    monkeypatch.setattr(Telemetry, 'write', blocked)
    with RunContext.start(tmp_path / 'run') as run:
        first_budget, next_budget = budget(), budget()
        first = start(run, first_budget)
        try:
            assert first.submit(event(run, SAMPLE.pack(0, 1, 10, 1, 0, 1)), occurrences={'node-a'})
            assert entered.wait(3)
            began = time.monotonic()
            first.close()
            assert time.monotonic() - began < .1
            assert not first.reap() and not first.hold.released
            assert first_budget.usage()['optional'] == 65536
            assert start(run, next_budget, 'action-2') is None
            assert next_budget.usage()['optional'] == 0
            assert run._diagnostic_owner is first
            assert first.telemetry._exporter.thread not in run._quarantined_workers
        finally:
            release.set()
            first.close()
        wait_for(first.reap)
        assert first_budget.usage()['optional'] == 0
        second = start(run, next_budget, 'action-2')
        assert second is run._diagnostic_owner and second is not first
        second.close()
        wait_for(second.reap)


def test_authenticated_samples_cannot_cross_stage_or_epoch(tmp_path, monkeypatch):
    written = Event()
    original_write = Telemetry.write
    def committed(store, value):
        result = original_write(store, value)
        written.set()
        return result
    monkeypatch.setattr(Telemetry, 'write', committed)
    with RunContext.start(tmp_path / 'run') as run:
        owner = start(run, budget())
        try:
            assert not owner.submit(event(run, SAMPLE.pack(1, 1, 10, 1, 0, 1)), occurrences={'node-a'})
            assert not owner.submit(event(run, SAMPLE.pack(0, 1, 10, 1, 0, 2)), occurrences={'node-a'})
            good = event(run, SAMPLE.pack(0, 1, 10, 1, 0, 1))
            assert not owner.submit(replace(good, payload={**thaw_json(good.payload), 'diagnostic_samples': '?'}),
                                    occurrences={'node-a'})
            assert owner.submit(good, occurrences={'node-a'})
            # Polling SQLite while its zero-wait optional writer commits can
            # itself disable export. This case checks authentication, so wait
            # for the real commit without opening competing read connections.
            assert written.wait(4)
            assert latest(run.directory)['availability'] == 'available'
            sample = latest(run.directory)['sample']
            assert (sample['occurrence_id'], sample['count'], sample['coverage']) == ('node-a', 1, 'partial')
        finally:
            owner.close()
        wait_for(owner.reap)


def test_bad_database_and_failed_constructor_release_only_the_actual_owner(tmp_path):
    with RunContext.start(tmp_path / 'run') as run:
        (run.directory / 'telemetry.sqlite').write_bytes(b'not a SQLite database')
        account = budget()
        owner = start(run, account)
        wait_for(owner.reap)
        assert owner.telemetry._exporter.unavailable
        assert account.usage()['optional'] == 0
        assert (run.directory / 'telemetry.sqlite').read_bytes() == b'not a SQLite database'
        tiny = ControlBudget(capacity_bytes=1000, completion_bytes=200, optional_bytes=100)
        assert start(run, tiny, 'action-2') is None
        assert tiny.usage()['optional'] == 0


def test_disabled_path_never_constructs_or_starts_telemetry(tmp_path, monkeypatch):
    with RunContext.start(tmp_path / 'run') as run:
        def forbidden(*args, **kwargs):
            raise AssertionError('disabled diagnostics must not construct Telemetry')
        monkeypatch.setattr('demiflow.execution.journal.driver_diagnostics.Telemetry', forbidden)
        assert start_driver_diagnostics(run, action_id='a', occurrences=('node-a',),
            budget=budget(), capacity_bytes=65536, probabilities=(), target=run.directory) is None
        assert run._diagnostic_owner is None
        assert not (run.directory / 'telemetry.sqlite').exists()
