"""`demiflow forge workflow`: validate, run, monitor, stop and resume workflows without the Workbench."""
from __future__ import annotations

import json
from pathlib import Path

import click

from demiflow.forge.platform_cli import output
from demiflow.forge.schema import ForgeError


def _pairs(values: tuple[str, ...], *, label: str) -> dict[str, str]:
    result: dict[str, str] = {}
    for item in values:
        key, sep, value = item.partition('=')
        if not sep or not key.strip() or not value:
            raise ForgeError(f'{label} must use KEY=VALUE: {item!r}', code='invalid_request')
        result[key.strip()] = value
    return result


def _inputs(raw: str | None) -> dict | None:
    if raw is None:
        return None
    try:
        value = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ForgeError(f'Invalid --inputs JSON: {exc}', code='invalid_request') from exc
    if type(value) is not dict:
        raise ForgeError('--inputs must be a JSON object', code='invalid_request')
    return value


def _host(pythons: tuple[str, ...]):
    from demiflow.forge.workflows.projects import LocalHost
    return LocalHost(_pairs(pythons, label='--python'))


def register(forge: click.Group) -> None:
    root_arg = click.option('--root', required=True, type=click.Path(path_type=Path, file_okay=False),
                            help='The host project: the one holding workflows/ and the run records.')
    path_arg = click.option('--path', 'path', required=True, help='Project-relative workflows/<name>.json.')
    run_arg = click.argument('wf_run_id')
    pretty = click.option('--json', 'pretty', is_flag=True)
    python_option = click.option(
        '--python', 'pythons', multiple=True,
        help='Explicit Python for a project that declares dependencies: ALIAS=PATH (self for this project).')
    reuse_option = click.option('--reuse', 'reuses', multiple=True, help='Reuse a succeeded child run: NODE_ID=RUN_ID.')

    @forge.group('workflow')
    def workflow():
        """Validate, run, monitor, stop and resume workflows/*.json (other projects are named by path)."""

    @workflow.command('list')
    @root_arg
    @pretty
    def list_cmd(root, pretty):
        from demiflow.forge.workflows import manager
        output(lambda: manager.list_workflows(root), pretty)

    @workflow.command('validate')
    @root_arg
    @path_arg
    @pretty
    def validate_cmd(root, path, pretty):
        """Check the declaration, resolve every project path and report what the run would need."""
        from demiflow.forge.workflows import manager
        output(lambda: manager.inspect_workflow(root, path), pretty)

    @workflow.command('request')
    @root_arg
    @click.argument('request_id')
    @pretty
    def request_cmd(root, request_id, pretty):
        from demiflow.forge.workflows import manager
        output(lambda: manager.workflow_request(root, request_id), pretty)

    @workflow.command('run')
    @click.option('--request-id', help='Durable submission ID from forge run request-id.')
    @root_arg
    @path_arg
    @click.option('--inputs', 'inputs_json', help='Workflow inputs as a JSON object.')
    @reuse_option
    @python_option
    @pretty
    def run_cmd(root, path, inputs_json, reuses, pythons, pretty, request_id):
        from demiflow.forge.workflows import manager
        output(lambda: manager.start_workflow(
            root, path, request_id=request_id, inputs=_inputs(inputs_json),
            reuse_runs=_pairs(reuses, label='--reuse') or None, host=_host(pythons)), pretty)

    @workflow.command('runs')
    @root_arg
    @click.option('--workflow', 'workflow_path', help='Only runs of this workflows/<name>.json.')
    @click.option('--offset', default=0, type=click.IntRange(min=0))
    @click.option('--limit', default=20, type=click.IntRange(1, 100))
    @pretty
    def runs_cmd(root, workflow_path, offset, limit, pretty):
        from demiflow.forge.workflows import manager
        output(lambda: manager.list_workflow_runs(root, workflow_path=workflow_path, offset=offset, limit=limit), pretty)

    @workflow.command('status')
    @root_arg
    @run_arg
    @click.option('--attempt', type=click.IntRange(1, 32))
    @pretty
    def status_cmd(root, wf_run_id, attempt, pretty):
        from demiflow.forge.workflows import manager
        output(lambda: manager.show_workflow_run(root, wf_run_id, attempt=attempt), pretty)

    @workflow.command('logs')
    @root_arg
    @run_arg
    @click.option('--attempt', type=click.IntRange(1, 32))
    @click.option('--offset', default=0, type=click.IntRange(min=0))
    @pretty
    def logs_cmd(root, wf_run_id, attempt, offset, pretty):
        from demiflow.forge.workflows import manager
        output(lambda: manager.workflow_log(root, wf_run_id, attempt=attempt, offset=offset), pretty)

    @workflow.command('cancel')
    @root_arg
    @run_arg
    @click.option('--attempt', 'expected_attempt', required=True, type=click.IntRange(1, 32))
    @pretty
    def cancel_cmd(root, wf_run_id, expected_attempt, pretty):
        from demiflow.forge.workflows import manager
        output(lambda: manager.cancel_workflow_run(root, wf_run_id, expected_attempt=expected_attempt), pretty)

    @workflow.command('reconcile')
    @click.option('--attempt', 'expected_attempt', required=True, type=click.IntRange(1, 32))
    @root_arg
    @run_arg
    @pretty
    def reconcile_cmd(root, wf_run_id, expected_attempt, pretty):
        from demiflow.forge.workflows import manager
        output(lambda: manager.reconcile_workflow_run(root, wf_run_id, expected_attempt=expected_attempt), pretty)

    @workflow.command('resume')
    @click.option('--attempt', 'expected_attempt', required=True, type=click.IntRange(1, 32))
    @root_arg
    @run_arg
    @click.option('--from-node', help='Rerun this node and everything downstream of it.')
    @reuse_option
    @python_option
    @pretty
    def resume_cmd(root, wf_run_id, expected_attempt, from_node, reuses, pythons, pretty):
        from demiflow.forge.workflows import manager
        output(lambda: manager.resume_workflow_run(
            root, wf_run_id, expected_attempt=expected_attempt, from_node=from_node,
            reuse_runs=_pairs(reuses, label='--reuse') or None, host=_host(pythons)), pretty)

    @workflow.command('tools')
    def tools_cmd():
        """Describe the workflow.* operations an Agent may call."""
        from demiflow.forge.workflows.tools import describe
        click.echo(json.dumps(describe(), ensure_ascii=False, indent=2))

    @workflow.command('invoke')
    @root_arg
    @click.argument('name')
    @click.option('--arguments', required=True, help='Closed JSON input from workflow tools.')
    @python_option
    @pretty
    def invoke_cmd(root, name, arguments, pythons, pretty):
        from demiflow.forge.workflows.tools import invoke, perform
        output(lambda: invoke(name, root, json.loads(arguments), host=_host(pythons), perform=perform), pretty)
