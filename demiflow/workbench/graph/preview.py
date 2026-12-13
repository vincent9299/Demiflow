"""Bounded, disposable construction of the first native Dataset action.

Original project code is imported in place. No discovery command, launcher,
model, Dataset worker or sink is started. This does not grant run permission.
"""
from pathlib import Path
import hashlib
import json

from demiflow.forge.schema import ForgeError
from demiflow.forge.platform import bounded_json, content_digest
from demiflow.forge.platform_environment import read_bounded
from demiflow.workbench.projects import workspace as ws


def parameter_document(raw):
    from demiflow.workbench.projects.discovery import _json
    document = _json(raw)
    if type(document) is not dict:
        raise ForgeError('解析配置需要 JSON 对象；不会执行配置中的命令。', code='invalid_request')
    return document


def _parameters(root, control, entry, path, *, table_resolver):
    """The selected configuration bound as a run binds it (forge.project_bindings.bind_document), with its digest."""
    from demiflow.forge.project_bindings import bind_document

    if path is None:
        return {}, None
    raw = read_bounded(ws.validate_parameter_path(root, path), 65536)
    return bind_document(root, control, parameter_document(raw), table_resolver), hashlib.sha256(raw).hexdigest()


def _node_description(detail: dict) -> str | None:
    """Return the first non-empty line of the bound Prompt or code operator description."""
    for kind in ('prompt', 'implementation'):
        item = detail.get(kind)
        if not isinstance(item, dict) or item.get('availability') != 'available':
            continue
        meta = item.get('metadata') or {}
        candidates = []
        if isinstance(meta.get('definition'), dict):
            candidates.append(meta['definition'].get('description'))
        for route in meta.get('routes') or ():
            if isinstance(route, dict) and isinstance(route.get('definition'), dict):
                candidates.append(route['definition'].get('description'))
        for raw in candidates:
            if isinstance(raw, str):
                for line in raw.splitlines():
                    line = line.strip()
                    if line:
                        return line[:160]
    return None


def preview(root, *, entry, params=None, table_resolver=None, source_modules=None, dependencies=None,
            _authority=None, authority=None, python=None):
    """Delegate to the one-shot reader unless called by its trusted dispatcher."""
    if table_resolver is None:
        from demiflow.workbench.worker import operation
        if authority is not None and _authority is None:
            _authority = authority.bootstrap()
        elif _authority is None and python is not None:
            from demiflow.workbench.runs.authority import LocalAuthority
            _authority = LocalAuthority(str(Path(root).absolute()), python=str(python)).bootstrap()
        return operation('plan_preview', root, entry=entry, params=params, _authority=_authority)
    from demiflow.execution.host.inspection import build_logical_plan_view
    from demiflow.forge.runtime.env.plan import guarded_plan
    from demiflow.workbench.projects.discovery import discover

    root, control, _ = ws.load_workspace(root)
    project = discover(root, control)
    if not any(item['entry'] == entry and item['status'] == 'recognized' for item in project['entries']):
        raise ForgeError('Entry is not declared by this project', code='not_found')
    bound = {}

    def bind():
        # Declared, fixed table metadata resolves through the trusted platform before project code is imported:
        # Lance initializes its native runtime there (including local signal sockets), which cannot happen under
        # the guard. No row scan or output creation occurs in this resolver.
        arguments, bound['params_sha'] = _parameters(root, control, entry, params, table_resolver=table_resolver)
        return arguments

    def describe_missing(missing, exc):
        if not missing:
            return '所选配置的 arguments 与入口参数不匹配：' + str(exc)[:256]
        return ('请选择配置，入口需要参数：' if params is None else '所选配置缺少入口参数：') + '、'.join(missing[:16])

    # The platform's single plan-resolution step: the same binding, read-only import and capture that
    # `demiflow forge check` and the turn-end checks run. Only the views built inside it are the Workbench's own.
    with guarded_plan(root, control, entry, bind=bind, source_modules=source_modules, dependencies=dependencies,
                      describe_missing=describe_missing) as plan:
        from demiflow.workbench.graph.plan_callsite import PlanCallsites, pipeline_material
        from demiflow.workbench.graph.plan_details import build_plan_details
        sources = plan.sources
        with PlanCallsites(root, sources.digests) as callsites:
            result = plan.capture(on_compiled=callsites.bind_compilation)
        shared_binding = plan.shared.binding()
        details = build_plan_details(result.compiled, sources=sources.digests, root=root, callsites=callsites,
                                     bounds=result.bounds, shared_sources=shared_binding)
        pipeline = pipeline_material(root, plan.target, sources.digests)
    entry_sha, params_sha = plan.entry_sha256, bound['params_sha']
    current_params_sha = (hashlib.sha256(read_bounded(ws.validate_parameter_path(root, params), 65536)).hexdigest()
                          if params is not None else None)
    if current_params_sha != params_sha:
        raise ForgeError('Parameters changed during plan construction', code='conflict')
    basis = dict(entry=entry, params=params, entry_sha256=entry_sha,
                 params_sha256=params_sha, sources=sources.digests, dag_id=result.compiled.graph.dag_id,
                 details_sha256=content_digest(details), pipeline_sha256=content_digest(pipeline))
    if shared_binding:
        basis['shared_sources'] = {name: row['sha256'] for name, row in shared_binding.items()}
    if dependencies is not None:
        basis['project_dependencies'] = dependencies['digest']
    basis['digest'] = content_digest(basis)
    value = dict(format='demiflow.plan_preview.v1', available=True, basis=basis,
                 kind=result.kind, provider=result.provider, entry_completed=False,
                 scope='first_action', dag=build_logical_plan_view(result.compiled.graph, declarations=result.compiled.declarations,
                                                               observation_labels=result.compiled.observation_labels),
                 limitations=['仅解析首个 Dataset 执行动作；依赖执行结果的后续动作尚未解析。',
                              '未启动 Dataset 数据读取与执行；不包含实际资源分配、运行状态或结果。'])
    for node in value['dag']['nodes']:
        occ_detail = details.get(node['occurrence_id'], {})
        call = occ_detail.get('callsite', {})
        if call.get('availability') == 'available':
            node['api_call'] = {k: call['metadata'][k] for k in ('api', 'summary')}
        desc = _node_description(occ_detail)
        if desc:
            node['description'] = desc
        node['source_views'] = {kind: dict(available=detail['availability'] == 'available', referenced=detail.get('referenced', False), reason=detail['reason'])
                                for kind, detail in occ_detail.items()}
    bounded_json(value, 1024**2)
    value['pipeline_source'] = dict(available=pipeline['availability'] == 'available', path=pipeline['path'])
    value['_pipeline_detail'] = pipeline
    value['_node_details'] = details
    bounded_json(value, 5 * 1024**2)
    return value
