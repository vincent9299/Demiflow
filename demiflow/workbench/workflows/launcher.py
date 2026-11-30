"""Workbench entry of the Forge workflow orchestrator: Forge schedules, Workbench run authorities act."""
import sys
from pathlib import Path

# Started as `python -I -B .../launcher.py run <host_root> <wf_run_id> <attempt> --host-bindings`.
sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from demiflow.forge.workflows import orchestrator  # noqa: E402
from demiflow.workbench.runs.authority import from_bootstrap  # noqa: E402

if __name__ == '__main__':
    raise SystemExit(orchestrator.main(from_bootstrap=from_bootstrap))
