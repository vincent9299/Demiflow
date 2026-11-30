"""Forge workflows: validate, run and inspect workflow runs across projects, with or without the Workbench.

``projects`` resolves the path references a workflow declares and defines what a host grants; ``manager`` seals
runs and starts the orchestrator; ``orchestrator`` schedules nodes as single-project managed runs; ``store``
keeps run records under the host project's ``.forge/workflow-runs/``; ``tools`` and ``cli`` expose them.
"""
