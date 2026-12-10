"""Read original run evidence without entering the execution lifecycle."""
from collections.abc import Mapping, Sequence
from pathlib import Path
import sqlite3
import time
from typing import Any, Literal

from demiflow.execution.contracts.dataflow import RunResult
from demiflow.execution.contracts.recovery_contract import RunRef, identifier
from .run_reader import RunReadError, read_run
from .run_telemetry import series


def report_run(reference: RunResult | RunRef | str | Path, *, attempt: int | None = None,
               action_ids: Sequence[str] | None = None,
               detail: Literal['identity', 'summary', 'full'] = 'summary',
               diagnostics_root: str | Path | None = None) -> Mapping[str, Any]:
    """Read an existing run selected by its result, reference or directory.

    Returns the original state, native action/effect facts and cumulative
    budgets. ``attempt`` selects recorded history; current cumulative facts
    are not relabelled as historical. ``action_ids`` filters actions before
    their documents are read. ``detail`` selects identity, summary or full
    documents. Bounded reports explicitly mark partial or unavailable facts.

    Reading does not create a run, acquire its execution lease, start workers
    or resume computation. A RunRef/RunResult must match the stored native run
    identity. A directory can also expose readable older history that cannot
    be resumed. Missing, inconsistent or oversized evidence raises a
    RecoveryContractError; it is never replaced with invented progress.

    Full reports may include up to 600 optional samples in the run directory.
    If sampling used a separate ``diagnostics_root``, select that same directory
    here. A reference does not retain that location or prove sampling was
    enabled; absent samples remain unavailable, not disabled or zero. Optional
    samples are never checkpoint or recovery authority.
    """
    if type(reference) is RunResult:
        reference = reference.run_ref
    expected = None
    if type(reference) is RunRef:
        expected = identifier(reference.run_id)
        reference = reference.directory
    if not isinstance(reference, (str, Path)):
        raise TypeError('report_run requires a RunResult, RunRef or run directory')
    for path in (reference, diagnostics_root):
        if path is None:
            continue
        if not isinstance(path, (str, Path)):
            raise TypeError('report_run directories must be paths')
        raw = str(path)
        if not raw or '\x00' in raw or len(raw) > 4096 or len(raw.encode('utf-8')) > 4096:
            raise ValueError('report_run requires a bounded nonempty directory')
    return _read_report(reference, expected_run_id=expected, attempt=attempt,
                        action_ids=action_ids, detail=detail, diagnostics_root=diagnostics_root)


def _read_report(directory, *, expected_run_id=None, attempt=None, action_ids=None,
                 detail='summary', diagnostics_enabled=None, diagnostics_root=None):
    """Shared bounded projection for public reads and the internal run owner."""
    if (action_ids is not None and (not isinstance(action_ids, Sequence)
            or isinstance(action_ids, (str, bytes)) or len(action_ids) > 10000)):
        raise RunReadError('Invalid report action selection', code='invalid_request')
    selected_ids = None if action_ids is None else tuple(action_ids)
    try:
        with read_run(directory, deadline=time.monotonic() + 1.) as reader:
            value = reader.execution_view(detail=detail, action_ids=selected_ids, attempt=attempt)
            selected = value['state'].get('attempt', 1)
            facts = reader.native_report_facts(selected_attempt=selected,
                current_attempt=value['current_attempt'], detail=detail, action_ids=selected_ids)
            # The host manifest may carry its own ID. RunRef identifies the
            # original native lifetime; never substitute a host ID for it.
            if (expected_run_id is not None
                    and (facts['identity'] or {}).get('run_id') != expected_run_id):
                raise RunReadError('Report run identity differs from its RunRef')
            value['native_facts'] = facts
    except (sqlite3.Error, ValueError, TypeError, KeyError, UnicodeError) as exc:
        if isinstance(exc, RunReadError):
            raise
        raise RunReadError('Original run facts could not be read') from exc

    disabled = diagnostics_enabled is False
    diagnostics = dict(availability='disabled' if disabled else 'unavailable',
                       points=None, time_range=None, truncated=False)
    if detail == 'full' and (not disabled or selected != value['current_attempt']):
        sampled = series(diagnostics_root or directory,
                         attempt=selected, resolution='raw', points=600)
        if sampled['availability'] == 'available':
            points = [point for point in sampled['points'] if point.get('kind') == 'engine_sample'
                      and (selected_ids is None or point['action_id'] in selected_ids)]
            diagnostics.update(availability='partial' if points else 'unavailable', points=points,
                time_range=([points[0]['time'], points[-1]['time']] if points else None),
                truncated=sampled.get('truncated', False), retention=sampled.get('retention'))
    value['diagnostics'] = diagnostics
    return value
