"""Optional samples borrowing one original driver's proven control tail.

This owner never holds a RunContext, lease, journal or business object. The run
keeps just one owner across actions; a requested close cannot retire its bytes.
Only an actually exited Telemetry exporter releases the same original hold.
"""
from .run_telemetry import Telemetry


class DriverDiagnostics:
    """One optional exporter and its unreleased original control reservation."""

    def __init__(self, telemetry, hold):
        self.telemetry, self.hold = telemetry, hold

    def reap(self):
        if not self.telemetry.samples_released:
            return False
        self.hold.release()
        return True

    def close(self):
        self.telemetry.close()
        self.reap()

    def request_flush(self):
        """Request one optional background flush without joining its owner."""
        self.telemetry.request_samples_flush()

    def submit(self, event, *, occurrences):
        """Consume only an already authenticated progress event's spare data.

        The caller validates the actual allocation/boot/work/epoch and assigned
        occurrence before calling. Optional data cannot introduce another graph
        occurrence, misattribute another stage or affect required progress.
        """
        if event.kind != 'progress' or event.payload is None:
            return False
        raw = event.payload.get('diagnostic_samples')
        if type(raw) is not str or not raw or len(raw) > self.hold.size:
            return False
        try:
            from base64 import b64decode
            from .diagnostic_buffer import SAMPLE
            samples = b64decode(raw, validate=True)
            if not samples or len(samples) % SAMPLE.size:
                return False
            names = self.telemetry._exporter.occurrences
            for index, _, _, _, _, _ in SAMPLE.iter_unpack(samples):
                if index >= len(names) or names[index] not in occurrences:
                    return False
            return self.telemetry.submit_samples(action_id=self.telemetry._exporter.action_id,
                allocation_id=event.allocation_id, boot_id=event.boot_id,
                work_id=event.work_id, assignment_epoch=event.assignment_epoch, samples=samples)
        except Exception:
            return False


def start_driver_diagnostics(run, *, action_id, occurrences, budget, capacity_bytes,
                             probabilities, target):
    """Construct after the caller proves its graph and reserves mandatory lanes.

    The original run lock protects only registration, never SQLite or a wait.
    A previous actual exporter prevents a second one, including when its action
    has finished or its caller requested cancellation. No run lease is held.
    """
    if not probabilities or budget is None or capacity_bytes <= 0:
        return None
    from demiflow.execution.scheduler.control_budget import ControlBudget
    if type(budget) is not ControlBudget:
        return None
    with run._object_resource_lock:
        previous = run._diagnostic_owner
        if previous is not None and not previous.reap():
            return None
        run._diagnostic_owner = None
        capacity = min(capacity_bytes, budget.capacities['optional'])
        if capacity <= 0:
            return None
        hold = budget.acquire(('diagnostic', action_id), capacity, lane='optional')
        if hold is None:
            return None
        owner = None
        try:
            telemetry = Telemetry(target, run.attempt, sample_buffer_bytes=capacity,
                action_id=action_id, occurrences=occurrences, probabilities=probabilities,
                start_samples=False)
            owner = DriverDiagnostics(telemetry, hold)
            run._diagnostic_owner = owner
            telemetry.start_samples()
            return owner
        except Exception:
            if owner is None:
                hold.release()  # Construction never created a thread owner.
            else:
                owner.close()  # Actual start may have occurred before failure.
            return None
