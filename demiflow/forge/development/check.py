"""Static checks (`check_project` & `quick_check_file`) and check-gated Flow registration under `forge.development`."""
from hashlib import sha256

from ..io import ensure_directory, no_symlinks
from ..pipeline_check import (
    CHECK_SECONDS,
    MAX_SOURCE_BYTES,
    MAX_VARIANTS,
    check_project,
    quick_check_file,
    result,
    verify_check_inputs,
)
from ..platform import bounded_json, content_digest
from ..platform_environment import read_bounded
from ..project import FORMAT_V3, load_project, save_project, validate_entry, validate_parameter_path
from ..project_io import control_lock, read_control, write_control
from ..project_workspace import inspect_variant, workflow_selectors
from ..schema import ForgeError

_EMPTY_PARAMS = {}
_LEGACY_EMPTY_PARAMS = {'format': 'demiflow_forge_flow_parameters_v2', 'arguments': {}}


MAX_ENTRY_PARAMETERS = 64


def _keeps_workflows(root, value, entry, params, replaces):
    """A registration change must not leave a declared workflow node without its parameter file."""
    for workflow, node, written in workflow_selectors(root, value, entry):
        if replaces is not None and written == replaces:
            raise ForgeError(f'Workflow {workflow} node {node} runs {entry} with {replaces}. Add {params} with '
                             '`forge register`, point the node at it, then remove the old file with '
                             '`forge unregister`.', code='conflict')
        if replaces is None and written is None:
            raise ForgeError(f'Workflow {workflow} node {node} runs {entry} without naming params. Name its '
                             'parameter file in the workflow before binding another one.', code='conflict')


def register_flow(root, entry, *, params=None, replaces=None, authorize=None, table_resolver=None,
                  python=None, allowed_roots=None, denied_paths=()):
    """Publish one checked (entry, parameter file) pair while its file and declaration evidence still matches.

    A new entry is registered with ``params`` (default ``configs/<module>.json``, created empty). A registered entry
    keeps 1..64 parameter files: an unbound ``params`` is added after its pair is checked, or takes the place of
    the bound file ``replaces``; a bound one reports ``unchanged``. Removal is ``unregister_flow``.
    """
    root, value = load_project(root)
    if value['format'] != FORMAT_V3:
        raise ForgeError('Flow registration requires a v3 project', code='invalid_request')
    source, _ = validate_entry(root, entry)
    bound = list(value['entries'].get(entry, []))
    if replaces is not None and replaces not in bound:
        raise ForgeError(f'{replaces} is not a parameter file of {entry}; registered: '
                         + (', '.join(bound) or 'none'), code='not_found')
    if bound:
        if params is None:
            if len(bound) != 1:
                raise ForgeError(f'{entry} has several parameter files; name one with params: ' + ', '.join(bound),
                                 code='invalid_request')
            params = bound[0]
        if params not in bound or replaces not in (None, params):
            if replaces is None and len(bound) >= MAX_ENTRY_PARAMETERS:
                raise ForgeError(f'An entry binds at most {MAX_ENTRY_PARAMETERS} parameter files', code='resource_limit')
            _keeps_workflows(root, value, entry, params, replaces)
    elif len(value['entries']) >= 256:
        raise ForgeError('Registered entry count exceeds the project limit', code='resource_limit')
    selected = params if params is not None else f'configs/{source.stem}.json'
    parameter_file = validate_parameter_path(root, selected)
    if params is None and any(selected in items for items in value['entries'].values()):
        raise ForgeError('Default parameter path is bound to another entry', code='conflict')

    check = check_project(root, entry=entry, params=params, table_resolver=table_resolver,
                          python=python, allowed_roots=allowed_roots, denied_paths=denied_paths)
    if (check['status'] != 'passed' or check['native_flow']['status'] != 'passed'
            or check['project_layout']['status'] != 'passed' or len(check['entries']) != 1
            or check['entries'][0]['entry'] != entry or check['entries'][0]['status'] != 'checked'):
        detail = '; '.join(item['detail'][:256] for item in check['diagnostics'][:4])
        kind = 'inspection_incomplete' if check['status'] in ('incomplete', 'not_applicable') else 'operation_rejected'
        raise ForgeError('Flow registration requires a verified native flow and project layout: ' + detail, code=kind)

    manifest = root / 'workspace.json'
    with control_lock(root):
        if authorize is not None:
            authorize()
        verify_check_inputs(root, check['basis'], allowed_roots=allowed_roots, denied_paths=denied_paths)
        if load_project(root)[1] != value:
            raise ForgeError('Project declaration changed before registration', code='inputs_changed')
        created = []
        if not bound:
            status, updated = 'registered', [selected]
        elif replaces not in (None, selected):
            status, updated = 'rebound', list(dict.fromkeys(selected if p == replaces else p for p in bound))
        elif selected not in bound:
            status, updated = 'registered', [*bound, selected]
        else:
            status, updated = 'unchanged', bound
        if status != 'unchanged':
            expected = content_digest(value)
            value['entries'][entry] = updated
            bounded_json(value, 1024**2)
            if params is None:
                if no_symlinks(parameter_file).exists():
                    if read_control(parameter_file, 65536) not in (_EMPTY_PARAMS, _LEGACY_EMPTY_PARAMS):
                        raise ForgeError('Default parameter file has different contents', code='conflict')
                else:
                    ensure_directory(parameter_file.parent)
                    write_control(parameter_file, _EMPTY_PARAMS, create=True)
                    created.append(selected)
                # Publishing the default may involve a durable write. Confirm its bytes
                # and all checked inputs before recording the binding.
                verify_check_inputs(root, check['basis'], allowed_roots=allowed_roots, denied_paths=denied_paths)
                if read_control(parameter_file, 65536) not in (_EMPTY_PARAMS, _LEGACY_EMPTY_PARAMS):
                    raise ForgeError('Default parameter file changed during registration', code='inputs_changed')
            save_project(root, value, expected=expected)
        answer = dict(status=status, role='flow', root=str(root),
                      path=source.relative_to(root).as_posix(), entry=entry, params=selected, bound=updated,
                      registered=True, created_paths=created, check_digest=check['check_digest'],
                      manifest_sha256=sha256(read_bounded(manifest, 1024**2)).hexdigest(), diagnostics=[])
        if status == 'rebound':
            answer['replaced'] = replaces
        return answer


__all__ = [
    'CHECK_SECONDS',
    'MAX_ENTRY_PARAMETERS',
    'MAX_SOURCE_BYTES',
    'MAX_VARIANTS',
    'check_project',
    'inspect_variant',
    'quick_check_file',
    'register_flow',
    'result',
    'verify_check_inputs',
]
