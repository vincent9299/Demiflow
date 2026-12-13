"""Run bounded read-only plan checks for registered entries and report DF-08 findings."""
from pathlib import Path

from demiflow.forge.project_bindings import registered_inputs
from demiflow.forge.runtime.env.inspection import inspect_project
from demiflow.forge.schema import diagnostic

MAX_PLAN_PAIRS = 16
PLAN_WORKERS = 3
_UNRESOLVED = object()


def _plan_dependencies(root, python, read_roots):
    from demiflow.forge.runtime.env import binding, declaration
    from demiflow.forge.schema import ForgeError

    if declaration(root) is None:
        return None
    if not python:
        raise ForgeError('Configure an explicit project Python before inspecting dependencies', code='operation_rejected')
    return binding(root, python=str(python), allowed_roots=read_roots, verify_files=True,
                   require_python=True, require_environment=True)


def check_plan(root, entry, params, *, python=None, read_roots=None, dependencies=_UNRESOLVED, source_modules=None, run_result=None):
    """Resolve the plan of one registered entry with one of its parameter files, as a run would.

    ``dependencies`` and ``source_modules``, when a caller already resolved them for this project, are reused.
    """
    from demiflow.forge import project_workspace as ws
    from demiflow.forge.runtime.env import deployment_modules

    root = Path(root).absolute()
    where = params or entry
    outcome = dict(entry=entry, params=params)
    try:
        if dependencies is _UNRESOLVED:
            dependencies = _plan_dependencies(root, python, read_roots)
    except (ValueError, OSError) as exc:
        return dict(outcome, status='incomplete',
                    diagnostics=[diagnostic('DF-08', where, f'未能解析执行计划（{entry}）：{exc}', status='incomplete')])
    try:
        root, workspace, _ = ws.load_workspace(root)
        _, parameter_path = registered_inputs(root, workspace, entry, params, None)
        parameters = ws.read_control(parameter_path) if parameter_path else None
        inspect_project('plan_check', root, entry=entry, parameters=parameters, run_result=run_result,
                  _source_modules=deployment_modules(root) if source_modules is None else source_modules,
                  _dependencies=dependencies)
    except (ValueError, OSError, RuntimeError) as exc:
        return dict(outcome, status='failed',
                    diagnostics=[diagnostic('DF-08', where, f'解析执行计划失败（{entry}）：{exc}')])
    return dict(outcome, status='passed', diagnostics=[])


def check_plans(root, pairs, *, python=None, read_roots=None, run_result=None):
    """Plan check over several pairs, bounded by MAX_PLAN_PAIRS; the summary says how many were covered.

    The project's dependencies and modules are resolved once for all pairs. Each pair resolves its plan in its own
    inspection process, so up to PLAN_WORKERS of them run at the same time; results keep the pairs' order.
    """
    import contextvars
    from concurrent.futures import ThreadPoolExecutor
    from demiflow.forge.runtime.env import deployment_modules

    pairs = list(pairs)
    selected = pairs[:MAX_PLAN_PAIRS]
    shared = {}
    if len(selected) > 1:
        try:
            shared = dict(dependencies=_plan_dependencies(Path(root).absolute(), python, read_roots),
                          source_modules=deployment_modules(Path(root).absolute()))
        except (ValueError, OSError):
            shared = {}  # each pair reports the failure with its own entry

    def one(pair):
        return check_plan(root, *pair, python=python, read_roots=read_roots, run_result=run_result, **shared)

    if len(selected) > 1:
        contexts = [contextvars.copy_context() for _ in selected]
        with ThreadPoolExecutor(max_workers=min(PLAN_WORKERS, len(selected))) as pool:
            results = list(pool.map(lambda item: item[0].run(one, item[1]), zip(contexts, selected)))
    else:
        results = [one(pair) for pair in selected]
    statuses = {item['status'] for item in results}
    status = ('failed' if 'failed' in statuses else 'incomplete' if 'incomplete' in statuses
              else 'passed' if results else 'skipped')
    diagnostics = [d for item in results for d in item['diagnostics']]
    if len(pairs) > MAX_PLAN_PAIRS:
        diagnostics.append(diagnostic('DF-08', 'workspace.json',
                                      f'只解析了前 {MAX_PLAN_PAIRS} 个入口与参数组合（共 {len(pairs)} 个），其余未覆盖。',
                                      status='incomplete'))
        if status == 'passed':
            status = 'incomplete'
    return dict(status=status, covered=len(results), total=len(pairs), diagnostics=diagnostics,
                pairs=[dict(entry=r['entry'], params=r['params'], status=r['status']) for r in results])
