"""Native flow admission/sealing through P4; no execution or commit authority."""
import hashlib
import importlib
import inspect
import os
from pathlib import Path
import sys

from demiflow.forge.platform import content_digest, bounded_json
from demiflow.forge.platform_environment import read_bounded
from demiflow.forge.project_bindings import resolve_arguments
from demiflow.forge.schema import ForgeError
from demiflow.forge import project_workspace as ws

FORMAT = 'demiflow_forge_native_inspection_v1'


class _Discard:
    def write(self, value):
        return len(value)
    def flush(self):
        return None


def _match_declared_targets(outputs, targets):
    """Explicit output permissions match one passive or compiled native target."""
    if not targets:
        return
    actual={output['uri']:output for output in outputs}
    if len(actual)!=len(outputs) or set(actual)!=set(targets):
        raise ForgeError('Every declared output must match one compiled WriteOp target')
    for uri,declared in targets.items():
        output=actual[uri]
        if (output['target_kind'] not in {'lance_batch','lance_whole','lance_schema_merge'}
                or output['mode']!=declared['mode']
                or output['expected_version']!=declared['expected_version']):
            raise ForgeError('Compiled WriteOp differs from explicit output mode or CAS permission')


def _read_root_bindings(root, control, contract):
    """Authorize sealed read-only paths through the original location policy."""
    from demiflow.forge.project_bindings import resolve_flow_resources
    paths = contract.get('local_read_roots', [])
    if (type(paths) is not list or len(paths) > 32
            or any(type(path) is not str for path in paths)
            or paths != sorted(set(paths))):
        raise ForgeError('Native read roots must be unique, sorted and bounded to 32')
    bindings = {}
    # Relocations are historical names, never extra directories to open. The
    # compiled generic roots name only actual filesystem access. Read grants
    # never enter owned-object scratch accounting or confer write permission.
    references = [dict(kind='objects', parameter='read_root_' + str(index),
                       root=path, relocations=[], layout='path')
                  for index, path in enumerate(paths)]
    resolve_flow_resources(root, None, references, bindings, control=control)
    return bindings


def _require_bound_dependencies(report, environment):
    """Compare original passive requirements to the selected environment snapshot.

    Operator declarations supply distribution names; this host does not infer
    packages from model/vendor names or import them to discover capabilities.
    This is the existing metadata assurance, not an installed-file attestation.
    """
    from packaging.utils import canonicalize_name
    # Follow only existing consumed dependencies. Declaring an unused operator
    # does not make its optional package part of this run's environment.
    parents = {}
    for edge in (*report.get('edges', ()), *report.get('value_edges', ())):
        parents.setdefault(edge['to'], []).append(edge['from'])
    used = set(report.get('actions', ()))
    pending = list(used)
    while pending:
        for parent in parents.get(pending.pop(), ()):
            if parent not in used:
                used.add(parent)
                pending.append(parent)
    required = set()
    for node in report.get('nodes', ()):
        if node['id'] not in used:
            continue
        names = node.get('analysis', {}).get('required_distributions', ())
        if type(names) not in (tuple, list) or len(names) > 128:
            raise ForgeError('Operator dependency declaration exceeds its bound')
        for name in names:
            if type(name) is not str or not name or len(name) > 128:
                raise ForgeError('Operator dependency name exceeds its bound')
            required.add(canonicalize_name(name, validate=True))
            if len(required) > 128:
                raise ForgeError('Operator dependency declaration exceeds its bound')
    available = {canonicalize_name(item['name']) for item in environment['dependencies']
                 if item.get('status') == 'installed'}
    missing = required - available
    if missing:
        raise ForgeError('Native operator dependencies are outside the bound environment snapshot: '
                         + ', '.join(sorted(missing)))


def inspect_submission(root, *, table_resolver, entry, parameters, limits, explicit_limits=None, source_modules=None, dependencies=None):
    """Fixed disposable worker: original code construction is read-only."""
    from contextlib import redirect_stdout
    from demiflow.execution.host.inspection import capture_managed_pipeline, native_submission_view
    from demiflow.forge.pipeline_policy import native_limits
    from demiflow.forge.runs.inspector import material_observer
    from demiflow.forge.runtime.env import PythonSources, SharedSources
    root, control, platform = ws.load_workspace(root)
    target, symbol = ws.verify_declared_entry(root, control, entry)
    shared = SharedSources(root, {} if source_modules is None else source_modules, dependencies=dependencies)
    sources = PythonSources(root, shared_imports=shared.importer)
    module = sources.entry_module(target)
    arguments, tables, targets, _ = resolve_arguments(root, control, parameters, table_resolver=table_resolver)
    from .sequence_permissions import inspect_permissions, pin_passive_sources, permitted_outputs
    permissions, passive = inspect_permissions(root, entry, arguments, tables, targets, control=control)
    # Include later permitted actions before the first graph can run. This
    # consumes original owner facts; incomplete inspection grants no new action.
    environment = (dependencies['environment']['inventory'] if dependencies is not None else platform['environment'])
    _require_bound_dependencies(passive, environment)
    # The historical checker is deliberately narrower than real compilation.
    # An incomplete report never grants another action. Existing single-action
    # admission remains its exact captured graph with the original runtime cap.
    sequence = permissions is not None and len(permissions['actions']) > 1
    if sequence:
        pin_passive_sources(sources, passive)
        permitted = permitted_outputs(permissions)
        _match_declared_targets(permitted, targets)
    reads = set()
    managed_paths = set(shared.paths.values())
    tracking = [False]
    def opened(event, args):
        if tracking[0] and event == 'open' and isinstance(args[0], (str, bytes)):
            path = Path(os.fsdecode(args[0])).absolute()
            # Native libraries own their files; only project Python/config
            # closure is copied. Fixed external inputs remain in place.
            private = dependencies is not None and path.name.startswith('.env')
            if path.is_relative_to(root) and path not in managed_paths and not private:
                if len(reads) >= 512 and path not in reads:
                    raise ForgeError('Native source resource closure exceeds budget')
                reads.add(path)
    sys.addaudithook(opened)
    sources.install_readonly()
    tracking[0] = True
    try:
        with redirect_stdout(_Discard()):
            function = getattr(importlib.import_module(module), symbol)
            if not inspect.isfunction(function) or Path(inspect.getfile(function)) != target:
                raise ForgeError('Native entry resolved outside its declared source')
            inspect.signature(function).bind(**arguments)
            observer = material_observer()
            if observer is not None:
                captured, shared_binding, details, pipeline = observer(
                    root, target, sources.digests, shared,
                    lambda on_compiled: capture_managed_pipeline(
                        function, arguments, limits=limits, explicit_limits=explicit_limits,
                        inherited_native_resources=native_limits(limits), on_compiled=on_compiled,
                    ),
                )
            else:
                captured = capture_managed_pipeline(
                    function, arguments, limits=limits, explicit_limits=explicit_limits,
                    inherited_native_resources=native_limits(limits),
                )
                shared_binding = shared.binding()
                details, pipeline = {}, None
    except ModuleNotFoundError as exc:
        raise sources.missing_import(exc) from exc
    finally:
        tracking[0] = False
    sources.verify()
    # A partial AST report does not cover the graph actually constructed by
    # the entry. Query that capture's original passive operator declarations
    # as well, before sealing a runnable submission or creating any workers.
    view = native_submission_view(captured)
    _require_bound_dependencies(view, environment)
    contract = captured.submission
    if sequence:
        from demiflow.execution.host.inspection import NATIVE_SEQUENCE_SUBMISSION_FORMAT
        if permissions['actions'][0]['kind'] != contract['kind']:
            raise ForgeError('First compiled consumption differs from its passive permission')
        expected = [row for row in permitted if row['parent_action_id'] == contract['action_id']]
        actual = [{key: value for key, value in row.items() if key not in {'node_id', 'occurrence_id'}}
                  for row in contract['outputs']]
        expected = [{key: value for key, value in row.items() if key != 'permission_ref'} for row in expected]
        if actual != expected:
            raise ForgeError('First compiled write differs from its passive target permission')
        contract = {**contract, 'format': NATIVE_SEQUENCE_SUBMISSION_FORMAT, 'permissions': permissions}
    else:
        _match_declared_targets(contract['outputs'], targets)
    resources = _read_root_bindings(root, control, captured.submission)
    if sequence:
        for name, resource in passive['binding']['resources'].items():
            if name in resources and resources[name] != resource:
                raise ForgeError('Passive and captured resource bindings differ')
            resources[name] = resource
        reads.update(root / name for name in passive['binding']['sources'] if not name.endswith('.py'))
    for path in sorted(reads):
        name = path.relative_to(root).as_posix()
        if name in sources.digests or not path.is_file():
            continue
        ws.no_symlinks(path)
        raw = read_bounded(path, 16 * 1024**2)
        resources[name] = dict(kind='file', path=name, sha256=hashlib.sha256(raw).hexdigest(), max_bytes=16 * 1024**2)
    for index, path in enumerate(captured.submission['object_roots']):
        resources['objects-' + str(index)] = dict(kind='objects', root=path, access='write')
    # Host credentials are names from the original generic resource facts.
    # Keep the first graph's native contract exact: later sealed declarations
    # only extend the existing host environment allowlist, never that graph.
    credentials = set(captured.submission['credential_names'])
    if sequence:
        for node in passive['nodes']:
            credentials.update(resource['name'] for resource in node['analysis'].get('resources', ())
                               if resource['kind'] == 'credential')
    from .native_resources import environment_names
    credential_names = environment_names(sorted(credentials))
    result = dict(format=FORMAT, status='compiled', entry=entry, credential_names=credential_names,
        **{k: view[k] for k in ('nodes', 'edges', 'value_edges', 'actions', 'operators') if k in view},
        native_contract=contract, native_dag=view['dag'], native_details=details,
        pipeline_detail=pipeline,
        observation_instances=view['observations'], diagnostics=[],
        coverage=dict(execution='not_run', scope='first_action',
                      **({'remaining_actions': 'passive_permissions_only'} if sequence else {})),
        binding=dict(entry=entry, source_root=str(root),
            source_entry=target.relative_to(root).as_posix() + ':' + symbol,
            sources=sources.digests, resources=resources, arguments=arguments,
            parameters=parameters, tables=tables, targets={},
            workspace_digest=content_digest(control), platform_digest=content_digest(platform)))
    if sources.package:
        result['binding'].update(source_package='.'.join(sources.package), entry_module=module)
    if shared_binding:
        result['binding']['shared_sources'] = shared_binding
    result['digest'] = content_digest(result)
    bounded_json(result, 8 * 1024**2)
    return result


def prepare(root, entry, *, parameters, limits, metadata, declared_outputs=None, explicit_limits=None, source_modules=None, dependencies=None, inspector_op=None):
    if inspector_op is None:
        from demiflow.forge.runs.inspector import operation as inspector_op
    report = inspector_op('native_submission_inspect', root, entry=entry, parameters=parameters,
                          limits=limits, explicit_limits=explicit_limits, _source_modules=source_modules, _dependencies=dependencies)
    if sum(table['row_count'] for table in report['binding']['tables'].values()) > limits['max_input_rows']:
        raise ForgeError('Input row admission budget exceeded')
    declared_outputs = {} if declared_outputs is None else declared_outputs
    if len(declared_outputs)>32 or declared_outputs and metadata.keys()-declared_outputs.keys():
        raise ForgeError('Run requires at most 32 declared outputs with matching metadata')
    declared_by_uri={value['uri']:(name,value) for name,value in declared_outputs.items()}
    if len(declared_by_uri)!=len(declared_outputs):
        raise ForgeError('Each output target must have one declaration')
    from demiflow.execution.host.inspection import NATIVE_SEQUENCE_SUBMISSION_FORMAT
    from .sequence_permissions import permitted_outputs
    contract = report['native_contract']
    sequence = contract['format'] == NATIVE_SEQUENCE_SUBMISSION_FORMAT
    target_outputs = permitted_outputs(contract['permissions']) if sequence else contract['outputs']
    _match_declared_targets(target_outputs,
        {uri:value for uri,(_,value) in declared_by_uri.items()})
    outputs = {}
    for index, output in enumerate(target_outputs):
        uri = ws.no_symlinks(Path(output['uri']))
        from demiflow.execution.host.inspection import prepare_write_target
        grant = prepare_write_target(output)
        # A v3 target permission has no compiled occurrence yet. Explicit
        # names, catalog metadata and allowed location remain host facts.
        declared=declared_by_uri.get(str(uri))
        if declared is not None:
            name,spec=declared
            info={key:spec[key] for key in ('dataset_id','schema_name','schema_version')}
            location_root=spec.get('location_root')
            if location_root is None:
                _,control,_=ws.load_workspace(root)
                location_root=str(ws.location_root(root,control['locations'][spec['location_id']]))
            location=dict(location_id=spec['location_id'],location_root=location_root,
                relative_uri=spec['relative_uri'])
        else:
            name = output.get('stage', 'result')
            if name in outputs:
                name = name + '_' + str(index)
            info = dict(dataset_id=name, schema_name=name, schema_version='1')
            location=dict(relative_uri=uri.name, location_id='native_'+str(index),
                location_root=str(uri.parent))
        ws.identifier(name)
        supplied = metadata.get(name, {})
        if type(supplied) is not dict or supplied.keys() - info.keys():
            raise ForgeError('Invalid native output metadata')
        info.update(supplied)
        if any(type(v) is not str or not v or v!=v.strip() or len(v)>128 for v in info.values()):
            raise ForgeError('Invalid native output metadata')
        outputs[name] = {**info, **output, **location,
            'action_id': output['permission_ref'] if sequence else output['node_id'],
            'allocation_root': str(uri if uri.parent.exists() else uri.parent),
            'publication': 'graph_write_permission_v1' if sequence else 'graph_write_v1'}
        report['binding']['targets'][str(uri)] = grant
    if metadata.keys() - outputs.keys():
        raise ForgeError('Unknown native output metadata')
    if sum(o.get('max_index_bytes', 0) for o in outputs.values()) > limits['max_scratch_bytes']:
        raise ForgeError('Native stage index reservation exceeds scratch budget')
    report.pop('digest')
    report['digest'] = content_digest(report)
    return report, outputs


def verify_shared_sources(binding, *, sealed_packages=()):
    from demiflow.forge.project_io import source_digest
    from demiflow.forge.runtime.env import bound_files
    for name, origin, _, digest in bound_files(binding):
        if name not in sealed_packages and source_digest(origin) != digest:
            raise ForgeError('Native prepared shared source changed: ' + name, code='conflict')


def verify_basis(root, manifest, report, *, sealed_packages=()):
    from demiflow.forge import audit
    from demiflow.forge.project_io import source_digest
    root, workspace, platform = ws.load_workspace(root)
    audit.require_scope(ws.check_change_scope(root), expected_scope=manifest.get('change_scope'))
    binding = report['binding']
    original = manifest['workspace']
    if content_digest(original) != binding['workspace_digest']:
        raise ForgeError('Native original project basis digest differs', code='conflict')
    if {k: v for k, v in workspace.items() if k != 'platform'} != {
            k: v for k, v in original.items() if k != 'platform'}:
        raise ForgeError('Native prepared project basis changed', code='conflict')
    read_bindings = _read_root_bindings(root, workspace, report['native_contract'])
    if any(binding['resources'].get(key) != value for key, value in read_bindings.items()):
        raise ForgeError('Native prepared read locations changed', code='conflict')
    base = Path(binding['source_root'])
    for name, digest in binding['sources'].items():
        if source_digest(ws.relative_path(base, name)) != digest:
            raise ForgeError('Native prepared source changed', code='conflict')
    verify_shared_sources(binding, sealed_packages=sealed_packages)
    for resource in binding['resources'].values():
        if resource['kind'] in {'config', 'file'} and hashlib.sha256(read_bounded(
                ws.relative_path(base, resource['path']),
                1024**2 if resource['kind'] == 'config' else resource['max_bytes'])).hexdigest() != resource['sha256']:
            raise ForgeError('Native prepared resource changed', code='conflict')
    if manifest['parameter_path'] and ws.read_control(root / manifest['parameter_path']) != manifest['original_parameters']:
        raise ForgeError('Native prepared parameters changed', code='conflict')
