"""Bounded project inspection. Business code receives fixed tables and no host authority."""
from __future__ import annotations

import json
import os
from pathlib import Path
import sys

if __name__ == '__main__':
    platform_root = Path(__file__).resolve().parents[4]
    sys.path.insert(0, str(platform_root))
    if sys.argv[1:] == ['--confined-project']:
        from importlib.util import find_spec
        spec = find_spec('demiflow')
        if spec is None or not spec.origin or Path(spec.origin).resolve() != platform_root / 'demiflow/__init__.py':
            raise RuntimeError('Project Python loaded DemiFlow outside the trusted platform source')

from demiflow.forge import operation_budget

FORMAT = 'demiflow_forge_workspace_response_v1'

def _sandboxed_worker(command, *, stdin, cwd, env, **options):
    """Start the project worker directly inside an author's sandbox, with the private HOME and TMPDIR it gets outside.

    Outside the sandbox ``launch_confined_python`` gives the worker a private home below its scratch directory and
    points TMPDIR there; native libraries such as Lance write temporary files there. The capture strips the caller's
    TMPDIR from a project worker's environment, and the author's sandbox does not let it write the default ``/tmp``.
    """
    import subprocess

    home = Path(cwd) / 'home'
    home.mkdir(mode=0o700, exist_ok=True)
    return subprocess.Popen(command, stdin=stdin, cwd=cwd, env={**env, 'HOME': str(home), 'TMPDIR': str(home)}, **options)


@operation_budget.controlled
def invoke_worker(worker, name, root, *, business, run_result, _pass_fds=(), _authority=None, _source_modules=None, _dependencies=None, **arguments):
    from demiflow.forge.host_partition import PREPARATION_RSS, READONLY_RSS, location
    from demiflow.forge.platform import limits_with
    from demiflow.forge.platform_worker import capture
    from demiflow.forge.schema import ForgeError

    request = {'operation': name, 'root': str(Path(root).absolute()), 'arguments': arguments}
    root_path = Path(request['root'])
    inspection_reads = ()
    if _authority is not None:
        request['bootstrap'] = _authority
    if business:
        request.pop('bootstrap', None)
        if _dependencies is not None:
            request['dependencies'] = _dependencies
        inspection_reads, request['table_inputs'] = inspection_inputs(
            root_path, arguments.get('parameters') or {}, run_result=run_result,
        )
    if _source_modules is not None:
        request['source_modules'] = _source_modules
    settings = limits_with({'catalog_bytes': 9 * 1024**2})
    business = business and _dependencies is not None
    python = sys.executable
    if business:
        from demiflow.forge.runtime.env import launch_confined_python, verify_interpreter
        interpreter = _dependencies['environment']['interpreter']
        python = verify_interpreter(interpreter)
    argv = [python, '-I', '-B', str(worker)]
    launcher = None
    # An author's Forge OS sandbox already confines this process: it admits no nested sandbox and hides the host
    # partition, so the worker runs directly under it, as the dependency probe does (`forge check` and
    # `demiflow.forge.testing.bind` run there).
    in_sandbox = os.environ.get('DEMIFLOW_FORGE_SANDBOX_ACTIVE') == '1'
    if business:
        argv.append('--confined-project')
        if in_sandbox:
            launcher = _sandboxed_worker
        else:
            launcher = lambda command, *, stdin, cwd, env, **_: launch_confined_python(
                root_path, command, interpreter=interpreter, dependencies=_dependencies,
                source_modules=_source_modules, read_paths=inspection_reads,
                seconds=settings['timeout_seconds'], rss_bytes=PREPARATION_RSS,
                cwd=cwd, env=env, stdin=stdin,
            )
    if in_sandbox:
        tree_rss_limit = None
    elif business or _pass_fds:
        tree_rss_limit = PREPARATION_RSS
    else:
        tree_rss_limit = READONLY_RSS if (location() / 'host-budget.json').exists() else None
    value = capture(
        argv, request, settings, response_formats={FORMAT}, input_limit=1024**2,
        pass_fds=_pass_fds, inherit_authority=not business, launcher=launcher,
        tree_rss_limit=tree_rss_limit,
    )
    if not value['ok']:
        code = value.get('code', 'operation_failed')
        if code == 'forbidden':
            raise PermissionError(value['error'])
        if code not in ForgeError.CODES:
            raise ForgeError('Invalid workspace error code', code='operation_failed')
        raise ForgeError(value['error'], code=code)
    return value['value']


def inspection_inputs(root: Path, parameters: dict, *, run_result):
    """Grant project source and exact input tables while keeping controls private."""
    from demiflow.forge import project_workspace as ws
    from demiflow.forge.project import ROLE_DIRS, STATE_PATH
    from demiflow.forge.project_bindings import extract_arguments, is_direct_table_ref, resolve_table_uri
    from demiflow.forge.schema import ForgeError
    from demiflow.forge.table_bindings import make_resolver

    _, workspace = ws.load_workspace_control(root)
    paths = {root / 'workspace.json', root / STATE_PATH, ws.relative_path(root, workspace['platform']['path'])}
    fixed_inputs = {}
    allowed = set(ROLE_DIRS) | {'tables', 'configs', 'parameters', 'lib', 'src', 'data'}
    with os.scandir(root) as entries:
        for index_i, item in enumerate(entries):
            if index_i >= 1024:
                raise ForgeError('Project directory exceeds the inspection path budget', code='resource_limit')
            if item.name in allowed and item.is_dir(follow_symlinks=False) or (
                    not item.name.startswith('.') and item.name.endswith('.py') and item.is_file(follow_symlinks=False)):
                paths.add(Path(item.path))
    resolver = make_resolver(ws.table_binding, run_result)
    values, _ = extract_arguments(parameters)
    pending = [(values, 0)]
    seen = 0
    while pending:
        operation_budget.check()
        item, depth = pending.pop()
        seen += 1
        if seen > 4096 or depth > 16:
            raise ForgeError('Project inspection path scope exceeds its budget', code='resource_limit')
        if isinstance(item, dict):
            if is_direct_table_ref(item):
                target, _ = resolve_table_uri(root, item['uri'], item.get('version'))
                paths.add(target)
            elif item.get('kind') == 'table' and set(item) == {'kind', 'alias'}:
                alias = item['alias']
                if isinstance(alias, str) and alias in fixed_inputs:
                    continue
                control, _, target = resolver(root, workspace, alias)
                paths.add(target)
                fixed_inputs[alias] = dict(control=control, path=str(target))
            elif item.get('kind') == 'location' and set(item) == {'kind', 'location_id'}:
                location = workspace['locations'].get(item['location_id'])
                if location is not None and location.get('writable') is False:
                    target = ws.scoped_data_location(root, ws.location_root(root, location))
                    if target is not None:
                        paths.add(target)
            else:
                pending.extend((child, depth + 1) for child in item.values())
        elif isinstance(item, list):
            pending.extend((child, depth + 1) for child in item)
    return {path for path in paths if path.exists()}, fixed_inputs


def fixed_table_resolver(table_inputs):
    from demiflow.forge.project_bindings import table_reference
    from demiflow.forge.schema import ForgeError

    def resolve(root, workspace, alias):
        item = table_inputs.get(alias) if isinstance(alias, str) else None
        if item is None:
            raise ForgeError('Table input was not admitted for project inspection', code='operation_rejected')
        return item['control'], table_reference(item['control']), Path(item['path'])

    return resolve


def prepare_native(*, confined=False):
    import resource

    os.environ.setdefault('OPENBLAS_NUM_THREADS', '1')
    os.environ.setdefault('OMP_NUM_THREADS', '1')
    os.environ.setdefault('MKL_NUM_THREADS', '1')
    os.environ.setdefault('NUMEXPR_NUM_THREADS', '1')
    os.environ.setdefault('RAYON_NUM_THREADS', '2')
    os.environ.setdefault('TOKIO_WORKER_THREADS', '2')
    os.environ.setdefault('LANCE_CPU_THREADS', '2')
    os.environ.setdefault('CUDA_VISIBLE_DEVICES', '')
    import pyarrow as pa
    import lance  # noqa: F401 - preload native libraries before measuring baseline RSS/VSZ

    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    if confined:
        ceiling = min([4 * 1024**3, *(limit for limit in resource.getrlimit(resource.RLIMIT_AS)
                                      if limit != resource.RLIM_INFINITY)])
        resource.setrlimit(resource.RLIMIT_AS, (ceiling, ceiling))
        return
    with open('/proc/self/statm') as source:
        baseline = int(source.read(128).split()[0]) * os.sysconf('SC_PAGE_SIZE')
    ceiling = min(4 * 1024**3, baseline + 384 * 1024**2)
    for inherited in resource.getrlimit(resource.RLIMIT_AS):
        if inherited != resource.RLIM_INFINITY:
            ceiling = min(ceiling, inherited)
    if ceiling - baseline < 128 * 1024**2:
        raise MemoryError('Insufficient worker allocation headroom')
    resource.setrlimit(resource.RLIMIT_AS, (ceiling, ceiling))


def sandbox_result(root, run_id, name, *, attempt=None):
    """Request a fixed result from the active turn. No local fallback when the channel is lost."""
    from demiflow.forge.runtime.sandbox import call
    from demiflow.forge.project_bindings import table_reference
    from demiflow.forge.schema import ForgeError
    selector = f'run:{run_id}:{name}' + ('' if attempt is None else f':{attempt}')
    try:
        token, tid, epoch = json.loads(Path(os.environ['DEMIFLOW_FORGE_CONTROL_BINDING']).read_text())
        value = call('', token, tid, epoch, 'forge/result', {'selector': selector})
        if value['control']['alias'] != selector:
            raise ValueError('Result selector changed')
        return value['control'], table_reference(value['control']), Path(value['path'])
    except (OSError, TypeError, KeyError, ValueError) as exc:
        raise ForgeError('Fixed result unavailable in this turn', code='operation_rejected') from exc


def _missing_result(*args, **kwargs):
    from demiflow.forge.schema import ForgeError
    raise ForgeError('Run input requires an authorized fixed result', code='operation_rejected')


def inspect_project(name, root, *, run_result=None, **arguments):
    if name not in {'plan_check', 'bind_arguments'}:
        raise ValueError('Unsupported read-only project inspection')
    return invoke_worker(Path(__file__).resolve(), name, root, business=True,
                         run_result=run_result or _missing_result, **arguments)


def dispatch(request):
    from demiflow.forge.project_bindings import bind_arguments
    from demiflow.forge.runtime.env.plan import capture_plan

    if 'bootstrap' in request:
        raise ValueError('Project inspection cannot carry execution authority')
    resolver = fixed_table_resolver(request['table_inputs'])
    args = request['arguments']
    if request['operation'] == 'bind_arguments':
        return bind_arguments(request['root'], table_resolver=resolver, **args)
    if request['operation'] == 'plan_check':
        return capture_plan(request['root'], table_resolver=resolver, source_modules=request.get('source_modules'),
                            dependencies=request.get('dependencies'), **args)
    raise ValueError('Unsupported read-only project operation')


def serve(dispatch, business_operations):
    confined = sys.argv[1:] == ['--confined-project']
    if sys.argv[1:] and not confined:
        raise ValueError('Unsupported Forge run inspector arguments')
    from demiflow.forge.platform import bounded_json
    from demiflow.forge.platform_worker import bind_parent
    if not confined:
        bind_parent()
    raw = sys.stdin.buffer.read(1024**2 + 1)
    if len(raw) > 1024**2:
        raise ValueError('Workspace request exceeds budget')
    request = json.loads(raw)
    required = {'operation', 'root', 'arguments'}
    if (type(request) is not dict or not required <= request.keys()
            or request.keys() - required - {'bootstrap', 'source_modules', 'dependencies', 'table_inputs'}):
        raise ValueError('Invalid workspace request')
    if ('dependencies' in request) != confined:
        raise ValueError('Project dependency inspection requires the confined worker path')
    if confined:
        if request['operation'] not in business_operations or 'bootstrap' in request:
            raise ValueError('Only fixed business inspection may use the project worker')
        from demiflow.forge.runtime.env import current_environment
        locked = request['dependencies']
        if current_environment(locked, check_conflicts=True, strict=True) != locked['environment']:
            raise ValueError('Project Python changed after dependency verification')
    prepare_native(confined=confined)
    try:
        result = {'format': FORMAT, 'ok': True, 'value': dispatch(request)}
    except PermissionError as exc:
        result = {'format': FORMAT, 'ok': False, 'error': str(exc), 'code': 'forbidden'}
    except (ValueError, TypeError, OSError, RuntimeError, KeyError) as exc:
        from demiflow.forge.schema import ForgeError
        code = exc.code if isinstance(exc, ForgeError) else 'operation_failed'
        result = {'format': FORMAT, 'ok': False, 'error': str(exc) if isinstance(exc, ForgeError)
                  else f'{type(exc).__name__}: {exc}', 'code': code}
    sys.stdout.buffer.write(bounded_json(result, 9 * 1024**2))


if __name__ == '__main__':
    serve(dispatch, {'plan_check'})
