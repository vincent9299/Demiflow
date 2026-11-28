"""Author and inspect a DemiFlow project using the installed SDK."""
import json
import os
from pathlib import Path

import click

from .platform_cli import register as register_platform
from .review import MAX_REVIEW_SECONDS, REVIEW_SECONDS
from .sandbox import read_runtime_config
from .schema import ForgeError


def _sandbox_control_call(root: Path, method: str, params: dict):
    """Forward a controlled Forge CLI subcommand to the host when running inside a restricted sandbox."""
    cfg = read_runtime_config(root)
    if cfg.get('execution_mode') != 'restricted':
        return None
    binding_raw = os.environ.get('DEMIFLOW_FORGE_CONTROL_BINDING')
    if not binding_raw:
        raise ForgeError('Active host control channel is unavailable in restricted sandbox', code='operation_rejected')
    binding_file = Path(binding_raw)
    if not binding_file.is_file():
        raise ForgeError('Active host control channel binding file is missing', code='operation_rejected')
    try:
        token, tid, epoch = json.loads(binding_file.read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        raise ForgeError('Invalid host control channel binding', code='operation_rejected') from exc
    if not token or not tid or not epoch:
        raise ForgeError('Active host control channel is inactive', code='operation_rejected')
    from .control_client import call
    try:
        return call('', token, tid, epoch, method, params)
    except ValueError as exc:
        raise ForgeError(str(exc), code='operation_rejected') from exc


class _ForgeCommands(click.Group):
    """Keep --json machine-readable when Click rejects a command before dispatch."""
    def parse_args(self, ctx, args):
        if '--json' in args:
            ctx.meta['forge_json_args'] = tuple(args)
        return super().parse_args(ctx, args)

    def invoke(self, ctx):
        try:
            return super().invoke(ctx)
        except click.UsageError as error:
            args = ctx.meta.get('forge_json_args')
            if args is None:
                raise
            root = next((arg.removeprefix('--root=') for arg in args if arg.startswith('--root=')), None)
            if '--root' in args:
                values = args[args.index('--root') + 1:]
                root = values[0] if values and not values[0].startswith('--') else None
            click.echo(json.dumps(dict(status='failed', root=str(Path(root).absolute()) if root else None,
                diagnostics=[dict(code='invalid_request', detail=error.format_message())]), ensure_ascii=False))
            ctx.exit(2)


def _output(root, as_json, operation, render=None):
    try:
        result = operation()
        status = result.get('status', 'ok') if isinstance(result, dict) else 'ok'
        code = {'failed': 1, 'invalid': 1, 'incomplete': 3}.get(status, 0)
    except (OSError, ValueError) as error:
        kind = getattr(error, 'code', 'operation_failed')
        code = {'invalid_request': 2, 'not_found': 2, 'conflict': 1, 'busy': 3,
                'resource_limit': 3, 'inputs_changed': 3, 'inspection_incomplete': 3, 'operation_rejected': 1}.get(kind, 2)
        result = dict(status='incomplete' if code == 3 else 'failed',
                      root=str(root.absolute()) if root is not None else None,
                      diagnostics=[{'code': kind, 'detail': str(error)}])
    if as_json or render is None or code and not result.get('project'):
        click.echo(json.dumps(result, ensure_ascii=False, indent=None if as_json else 2))
    else:
        click.echo(render(result))
    if code:
        raise click.exceptions.Exit(code)


def register(main: click.Group) -> None:
    @main.group(cls=_ForgeCommands)
    def forge():
        """Develop a project and inspect the current SDK."""

    register_platform(forge)
    from .development_cli import register as register_development
    register_development(forge, _output)
    root_option = click.option('--root', required=True, type=click.Path(path_type=Path, file_okay=False))
    json_option = click.option('--json', 'as_json', is_flag=True, help='Return one JSON document.')

    @forge.group()
    def dep():
        """Declare, vendor, remove, verify, and install project dependencies from pyproject.toml."""

    @dep.command('list')
    @root_option
    @click.option('--python', default=None, type=click.Path(path_type=Path, dir_okay=False),
                  help='Explicit project Python interpreter for optional A-class environment verification.')
    @json_option
    def dep_list(root, python, as_json):
        from .runtime.env import list_dependencies
        def perform():
            cfg = read_runtime_config(root)
            eff_py = str(python) if python is not None else cfg.get('python')
            return list_dependencies(
                root, python=eff_py,
                allowed_roots=cfg.get('allowed_read_roots'),
                denied_paths=cfg.get('denied_paths') or (),
            )
        _output(root, as_json, perform)

    @dep.command('verify')
    @root_option
    @click.option('--python', default=None, type=click.Path(path_type=Path, dir_okay=False),
                  help='Explicit project Python interpreter for A-class version & shadowing verification.')
    @json_option
    def dep_verify(root, python, as_json):
        from .runtime.env import verify
        def perform():
            cfg = read_runtime_config(root)
            eff_py = str(python) if python is not None else cfg.get('python')
            return verify(
                root, python=eff_py,
                allowed_roots=cfg.get('allowed_read_roots'),
                denied_paths=cfg.get('denied_paths') or (),
            )
        _output(root, as_json, perform)

    @dep.command('vendor')
    @root_option
    @click.argument('name')
    @click.argument('source', type=click.Path(path_type=Path, file_okay=False))
    @json_option
    def dep_vendor(root, name, source, as_json):
        from .runtime.env import vendor
        def perform():
            forwarded = _sandbox_control_call(
                root, 'forge/dep', {'action': 'vendor', 'name': name, 'source': str(Path(source).absolute())}
            )
            if forwarded is not None:
                return forwarded
            cfg = read_runtime_config(root)
            return vendor(
                root, name, source,
                allowed_roots=cfg.get('allowed_read_roots'),
                denied_paths=cfg.get('denied_paths') or (),
            )
        _output(root, as_json, perform)

    @dep.command('remove')
    @root_option
    @click.argument('name')
    @json_option
    def dep_remove(root, name, as_json):
        from .runtime.env import remove
        def perform():
            forwarded = _sandbox_control_call(root, 'forge/dep', {'action': 'remove', 'name': name})
            if forwarded is not None:
                return forwarded
            return remove(root, name)
        _output(root, as_json, perform)

    @dep.command('install')
    @root_option
    @click.option('--python', required=True, type=click.Path(path_type=Path, dir_okay=False))
    @json_option
    def dep_install(root, python, as_json):
        from .runtime.env import install
        _output(root, as_json, lambda: install(root, python))

    @forge.command()
    @root_option
    @click.option('--path', 'paths', multiple=True, help='Project-relative target path.')
    @click.option('--topic', help='Progressive-disclosure topic: sdk, rules, files, flow, operator, prompt, workflow.')
    @click.option('--api', help='Full public symbol ID in the installed SDK catalogue.')
    @click.option('--source', 'sources', multiple=True, help='Include a specific project document.')
    @json_option
    def context(root, paths, topic, api, sources, as_json):
        """Read coding rules, SDK signatures and facts about this project."""
        from .context import build_context, render_context
        _output(root, as_json, lambda: build_context(root, paths=paths, topic=topic, api=api,
                                                     sources=sources), render_context)

    @forge.command()
    @root_option
    @click.option('--name')
    @click.option('--existing', is_flag=True, help='Initialize a directory that already contains source.')
    @click.option('--extra', 'extras', multiple=True, help='Include a declared optional dependency group.')
    @json_option
    def init(root, name, existing, extras, as_json):
        """Create the project declaration and its SDK snapshot."""
        from .project import initialize_project
        _output(root, as_json, lambda: initialize_project(root, name=name, existing=existing,
                                                          extras=extras or None))

    @forge.group()
    def add():
        """Create a standard source file or register a completed flow/workflow."""

    @add.command()
    @click.argument('name', required=False)
    @root_option
    @click.option('--register', 'register_entry', is_flag=True)
    @click.option('--entry')
    @click.option('--params')
    @json_option
    def flow(name, root, register_entry, entry, params, as_json):
        """Create a flow draft, or use --register --entry to publish its binding."""
        from .project import create_role_file, register_flow
        def perform():
            if register_entry and entry and name is None:
                payload = {'action': 'register_flow', 'entry': entry}
                if params is not None:
                    payload['params'] = params
                forwarded = _sandbox_control_call(root, 'forge/layout', payload)
                if forwarded is not None:
                    return forwarded
                return register_flow(root, entry, params=params)
            if name and not register_entry and entry is None and params is None:
                return create_role_file(root, 'flow', name)
            raise ForgeError('Choose a module name or --register --entry FILE:FUNCTION [--params FILE].',
                             code='invalid_request')
        _output(root, as_json, perform)

    @forge.command()
    @root_option
    @click.option('--goal', default='', help='Original business goal for this change.')
    @click.option('--entry', help='Review a draft or registered FILE:FUNCTION.')
    @click.option('--params', help='Project-relative parameters of the selected entry.')
    @click.option('--path', 'paths', multiple=True, help='Project-relative source to review.')
    @click.option('--base', help='Compare current project files to this local Git revision.')
    @click.option('--evidence', multiple=True, help='Include a project-relative test or evidence file.')
    @click.option('--timeout', type=click.IntRange(1, MAX_REVIEW_SECONDS), default=REVIEW_SECONDS, show_default=True,
                  help='Time budget in seconds for the complete independent model review.')
    @json_option
    def review(root, goal, entry, params, paths, base, evidence, timeout, as_json):
        """Start an independent, read-only review of a pipeline change."""
        def perform():
            req_payload = {}
            if entry is not None:
                req_payload['entry'] = entry
            if params is not None:
                req_payload['params'] = params
            forwarded = _sandbox_control_call(root, 'forge/review', req_payload)
            if forwarded is not None:
                return forwarded
            if not goal.strip():
                raise ForgeError('Standalone review requires --goal.', code='invalid_request')
            from .review import review_project
            from .review_deepseek import run_reviewer
            from time import monotonic
            deadline = monotonic() + timeout

            def reviewer(prompt):
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise ForgeError('DeepSeek 评审已超时。', code='inspection_incomplete')
                return run_reviewer(prompt, timeout=remaining)

            return review_project(
                root, goal=goal, entry=entry, params=params, paths=paths, base=base, evidence=evidence,
                reviewer=reviewer, budget=dict(calls=34, seconds=float(timeout)))

        from .review import render_review
        _output(root, as_json, perform, None if read_runtime_config(root).get('execution_mode') == 'restricted' else render_review)

    @add.command()
    @click.argument('name')
    @root_option
    @click.option('--actor', is_flag=True, help='Create a callable class.')
    @json_option
    def operator(name, root, actor, as_json):
        """Create a reusable code operator."""
        from .project import create_role_file
        _output(root, as_json, lambda: create_role_file(root, 'operator', name, actor=actor))

    @add.command()
    @click.argument('name')
    @root_option
    @click.option('--from', 'source', required=True, help='Project-relative config file, or - for stdin.')
    @json_option
    def prompt(name, root, source, as_json):
        """Validate and create a native Prompt or Agent definition."""
        from .project import create_role_file
        from .project_io import relative_path
        from .platform_environment import read_bounded
        def perform():
            maximum = 1024**2
            if source == '-':
                content = click.get_binary_stream('stdin').read(maximum + 1)
                if len(content) > maximum:
                    raise ForgeError('Prompt input exceeds 1 MiB.', code='resource_limit')
            else:
                content = read_bounded(relative_path(root, source), maximum)
            return create_role_file(root, 'prompt', name, content=content)
        _output(root, as_json, perform)

    @add.command()
    @root_option
    @click.option('--register', 'register_flag', is_flag=True)
    @click.option('--path', 'workflow_path', required=True, help='Project-relative workflows/<name>.json path.')
    @json_option
    def workflow(root, register_flag, workflow_path, as_json):
        """Validate and register a declarative workflows/*.json file in workspace.json."""
        from .project import register_workflow
        def perform():
            if not register_flag:
                raise ForgeError('Pass --register --path workflows/<name>.json to register a workflow.',
                                 code='invalid_request')
            forwarded = _sandbox_control_call(
                root, 'forge/layout', {'action': 'register_workflow', 'path': workflow_path}
            )
            if forwarded is not None:
                return forwarded
            return register_workflow(root, workflow_path)
        _output(root, as_json, perform)

    @forge.group()
    def layout():
        """Controlled project directory layout, manifest normalization, and .env.example sync."""

    @layout.command('ensure-dirs')
    @root_option
    @click.argument('dirs', nargs=-1, required=True)
    @json_option
    def layout_ensure_dirs(root, dirs, as_json):
        from .project import run_project_layout
        def perform():
            payload = {'action': 'ensure_dirs', 'dirs': list(dirs)}
            forwarded = _sandbox_control_call(root, 'forge/layout', payload)
            return forwarded if forwarded is not None else run_project_layout(root, payload)
        _output(root, as_json, perform)

    @layout.command('bind-params')
    @root_option
    @click.option('--entry', required=True)
    @click.option('--params', required=True)
    @click.option('--old-params', default=None)
    @json_option
    def layout_bind_params(root, entry, params, old_params, as_json):
        from .project import run_project_layout
        def perform():
            payload = {'action': 'bind_params', 'entry': entry, 'params': params}
            if old_params is not None:
                payload['old_params'] = old_params
            forwarded = _sandbox_control_call(root, 'forge/layout', payload)
            return forwarded if forwarded is not None else run_project_layout(root, payload)
        _output(root, as_json, perform)

    @layout.command('move-path')
    @root_option
    @click.argument('src')
    @click.argument('dst')
    @json_option
    def layout_move_path(root, src, dst, as_json):
        from .project import run_project_layout
        def perform():
            payload = {'action': 'move_path', 'src': src, 'dst': dst}
            forwarded = _sandbox_control_call(root, 'forge/layout', payload)
            return forwarded if forwarded is not None else run_project_layout(root, payload)
        _output(root, as_json, perform)

    @layout.command('remove-path')
    @root_option
    @click.argument('paths', nargs=-1, required=True)
    @json_option
    def layout_remove_path(root, paths, as_json):
        from .project import run_project_layout
        def perform():
            payload = {'action': 'remove_path', 'paths': list(paths)}
            forwarded = _sandbox_control_call(root, 'forge/layout', payload)
            return forwarded if forwarded is not None else run_project_layout(root, payload)
        _output(root, as_json, perform)

    @layout.command('sync-env-example')
    @root_option
    @click.option('--var', 'variables', multiple=True)
    @json_option
    def layout_sync_env(root, variables, as_json):
        from .project import run_project_layout
        def perform():
            payload = {'action': 'sync_env_example'}
            if variables:
                payload['variables'] = list(variables)
            forwarded = _sandbox_control_call(root, 'forge/layout', payload)
            return forwarded if forwarded is not None else run_project_layout(root, payload)
        _output(root, as_json, perform)

    @layout.command('slim-manifest')
    @root_option
    @json_option
    def layout_slim_manifest(root, as_json):
        from .project import run_project_layout
        def perform():
            payload = {'action': 'slim_manifest'}
            forwarded = _sandbox_control_call(root, 'forge/layout', payload)
            return forwarded if forwarded is not None else run_project_layout(root, payload)
        _output(root, as_json, perform)

    @forge.command('projects')
    @root_option
    @click.option('--project', 'project_name', default=None)
    @click.option('--entry', default=None)
    @click.option('--params', default=None)
    @click.option('--offset', type=int, default=0)
    @click.option('--limit', type=int, default=16)
    @json_option
    def list_projects_cmd(root, project_name, entry, params, offset, limit, as_json):
        """List host-registered projects and their registered Flows."""
        def perform():
            payload = {'offset': offset, 'limit': limit}
            if project_name is not None:
                payload['project'] = project_name
            if entry is not None:
                payload['entry'] = entry
            if params is not None:
                payload['params'] = params
            forwarded = _sandbox_control_call(root, 'forge/projects', payload)
            if forwarded is not None:
                return forwarded
            raise ForgeError('Host project catalog requires an active hosted session.', code='operation_rejected')
        _output(root, as_json, perform)

    @forge.command('input')
    @root_option
    @click.argument('action', type=click.Choice(('list', 'find', 'read', 'inspect')))
    @click.option('--path', default=None)
    @click.option('--pattern', default=None)
    @click.option('--depth', type=int, default=None)
    @click.option('--offset', type=int, default=None)
    @click.option('--bytes', 'byte_count', type=int, default=None)
    @click.option('--limit', type=int, default=None)
    @click.option('--column', 'columns', multiple=True)
    @json_option
    def read_input_cmd(root, action, path, pattern, depth, offset, byte_count, limit, columns, as_json):
        """Read or sample bounded input files/tables through the session input channel."""
        def perform():
            payload = {'action': action}
            if path is not None:
                payload['path'] = path
            if pattern is not None:
                payload['pattern'] = pattern
            if depth is not None:
                payload['depth'] = depth
            if offset is not None:
                payload['offset'] = offset
            if byte_count is not None:
                payload['bytes'] = byte_count
            if limit is not None:
                payload['limit'] = limit
            if columns:
                payload['columns'] = list(columns)
            forwarded = _sandbox_control_call(root, 'forge/input', payload)
            if forwarded is not None:
                return forwarded
            from .runtime.sandbox.inputs import InputAccess
            from .runtime.sandbox.policy import default_private_read_paths, default_runtime_paths
            import tempfile
            with tempfile.TemporaryDirectory(prefix='demiflow-cli-input-') as scratch:
                access = InputAccess(
                    None, 'cli', {'root': str(Path(root).absolute())}, scratch,
                    denied_paths=default_private_read_paths(),
                    runtime_paths=default_runtime_paths(),
                    epoch='cli', check_active=lambda: None,
                )
                return access.invoke(payload)
        _output(root, as_json, perform)

    @forge.command()
    @root_option
    @click.option('--path', 'paths', multiple=True, help='Check a changed or deleted project-relative path.')
    @click.option('--entry', help='Check one existing flow, including a draft.')
    @click.option('--params', help='Check the selected parameter binding.')
    @click.option('--python', default=None, type=click.Path(path_type=Path, dir_okay=False),
                  help='Explicit project Python interpreter for A-class & import availability checks.')
    @json_option
    def check(root, paths, entry, params, python, as_json):
        """Check native flow wiring, project layout, and dependencies without executing user code."""
        from .pipeline_check import check_project
        def perform():
            if paths and entry or params and not entry:
                raise ForgeError('Use --path or --entry [--params].', code='invalid_request')
            cfg = read_runtime_config(root)
            eff_py = str(python) if python is not None else cfg.get('python')
            return check_project(
                root, paths=paths, entry=entry, params=params, python=eff_py,
                allowed_roots=cfg.get('allowed_read_roots'),
                denied_paths=cfg.get('denied_paths') or (),
            )
        _output(root, as_json, perform)

    from .runs.cli import register as register_runs
    register_runs(forge)
