"""Bounded worker for managed Run operations. Read-only project inspection is owned by runtime.env."""
from __future__ import annotations

from pathlib import Path
import sys

if __name__ == '__main__':
    platform_root = Path(__file__).resolve().parents[3]
    sys.path.insert(0, str(platform_root))
    if sys.argv[1:] == ['--confined-project']:
        from importlib.util import find_spec
        spec = find_spec('demiflow')
        if spec is None or not spec.origin or Path(spec.origin).resolve() != platform_root / 'demiflow/__init__.py':
            raise RuntimeError('Project Python loaded DemiFlow outside the trusted platform source')

from demiflow.forge.runtime.env.inspection import fixed_table_resolver, invoke_worker, serve


def run_operation(name, root, *, _source_modules=None, **arguments):
    from demiflow.forge.runs.manager import result_table
    if name == 'run_prepare':
        from demiflow.forge.runtime.env import deployment_modules
        _source_modules = deployment_modules(Path(root).absolute())
    return invoke_worker(Path(__file__).resolve(), name, root, business=name == 'native_submission_inspect',
                         run_result=result_table, _source_modules=_source_modules, **arguments)


def dispatch(request):
    from demiflow.errors import DemiflowError, ExecutionConflict
    from demiflow.forge import project_workspace as ws
    from demiflow.forge.runs import manager as run_manager
    from demiflow.forge.runs.authority import from_bootstrap
    from demiflow.forge.runs.operations import dispatch_phase
    from demiflow.forge.schema import ForgeError
    from demiflow.forge.table_bindings import make_resolver

    op = request.get('operation')
    root = request.get('root')
    args = request.get('arguments', {})
    if type(args) is not dict or type(root) is not str:
        raise ForgeError('Invalid workspace request', code='invalid_request')
    table_resolver = (fixed_table_resolver(request['table_inputs']) if 'table_inputs' in request
                      else make_resolver(ws.table_binding, run_manager.result_table))
    try:
        if op == 'metadata':
            from demiflow.lance import preview
            value = preview.snapshot_metadata(root, args['version'])
        elif op == 'native_submission_inspect':
            from demiflow.forge.runs.native_submission import inspect_submission
            value = inspect_submission(
                root, table_resolver=table_resolver,
                source_modules=request.get('source_modules'),
                dependencies=request.get('dependencies'),
                **args,
            )
        elif op == 'run_prepare_reconcile':
            from demiflow.forge.runs.requests import reconcile_in_worker
            value = reconcile_in_worker(root, **args)
        elif op == 'run_admission':
            from demiflow.forge.runs.admission import describe_in_worker
            value = describe_in_worker(root, table_resolver=table_resolver, **args)
        elif op in {'run_prepare', 'run_preflight', 'run_resume'}:
            authority = from_bootstrap(request.get('bootstrap'), root)
            value = dispatch_phase(op, root, args, authority=authority, source_modules=request.get('source_modules'))
        elif op == 'run_reconcile':
            value = run_manager.reconcile_in_worker(root, **args)
        else:
            raise ForgeError('Unsupported Forge run inspector operation: ' + str(op), code='invalid_request')
        return value

    except ExecutionConflict as exc:
        raise ForgeError(str(exc), code='conflict') from exc
    except DemiflowError as exc:
        raise ForgeError(str(exc), code='operation_failed') from exc


if __name__ == '__main__':
    serve(dispatch, {'native_submission_inspect'})
