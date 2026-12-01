"""Project existing passive wiring evidence into native action permissions.

No project code runs here. The compiler still owns every actual graph, and
only the original output adapter can prepare/grant an actual write target.
"""
from demiflow.execution.contracts.pipeline import validate_action_permissions
from demiflow.forge.schema import ForgeError


def action_permissions(report):
    """Reference a checked, bounded action sequence without compiling a graph."""
    if report.get('status') != 'checked':
        raise ForgeError('Sequential actions require complete passive wiring evidence')
    nodes = {row['id']: row for row in report['nodes']}
    parents = {key: [] for key in nodes}
    values = {key: [] for key in nodes}
    for edge in report['edges']:
        parents[edge['to']].append(edge['from'])
    for edge in report['value_edges']:
        values[edge['to']].append(edge['from'])
    declarations = [dict(id=row['id'], api=row['api'], kind=row['kind'], role=row['role'],
                         site=dict(path=row['source'], line=row['line'], column=row['column']),
                         arguments={key: value for key, value in row['parameters'].items()
                                    if not (type(value) is dict and set(value) == {'dataset_node'})},
                         inputs=parents[row['id']], value_inputs=values[row['id']]) for row in report['nodes']]
    actions = []
    for ordinal, reference in enumerate(report['actions'], 1):
        reached, pending = set(), [reference]
        while pending:
            current = pending.pop()
            if current in reached:
                continue
            reached.add(current)
            # Materialized handles are earlier action results, not permission
            # to rerun their source or repeat their writes in the next action.
            if current != reference and nodes[current]['kind'] == 'materialize':
                continue
            pending.extend(parents[current])
        ordered = [row['id'] for row in report['nodes'] if row['id'] in reached]
        value_refs = {origin for node in reached for origin in values[node]}
        value_refs.update(node for node in reached if node != reference and nodes[node]['kind'] == 'materialize')
        actions.append(dict(ordinal=ordinal, action_id='action-' + str(ordinal),
            kind=nodes[reference]['kind'], declaration_ref=reference,
            source_refs=[node for node in ordered if nodes[node]['role'] == 'source'],
            target_refs=[node for node in ordered if nodes[node]['kind'] == 'write'],
            value_refs=[node for node in report['actions'] if node in value_refs]))
    return validate_action_permissions(dict(actions=actions, declarations=declarations))


def permitted_outputs(permissions):
    """Read passive target facts using the original native WriteOp declaration.

    These have a permission reference, never a fabricated compiled occurrence.
    Native compilation must bind that reference before a worker can start.
    """
    from demiflow.data.plan import WriteOp
    from demiflow.lance.model import LanceWriteSpec
    from demiflow.lance.schema import build_schema, schema_identity
    from demiflow.execution.compiler_support.dataflow_native import graph_write_configuration
    validate_action_permissions(permissions)
    indexed = {row['id']: row for row in permissions['declarations']}
    outputs = []
    for action in permissions['actions']:
        for reference in action['target_refs']:
            arguments = indexed[reference]['arguments']
            declaration = arguments['target']
            if declaration.get('native_declaration') != 'lance_write_spec':
                raise ForgeError('Managed sequence target has no passive native declaration')
            fields = dict(declaration['value'])
            if fields['schema'] is not None:
                fields['schema'] = build_schema(fields['schema']['schema_declaration'])
            target = LanceWriteSpec(**fields)
            # No callable is imported or run. Selection presence is all the
            # original target capability description needs at this boundary.
            operation = WriteOp(target, arguments['mode'], arguments['commit_scope'],
                                arguments['request_policy'], arguments['when'], arguments['output_ref'])
            config = graph_write_configuration(operation)
            outputs.append(dict(permission_ref=reference, parent_action_id=action['action_id'],
                uri=target.uri, target_kind=config['target_kind'], target=config['target'],
                mode=config['mode'], commit_scope=config['commit_scope'],
                expected_version=target.expected_version,
                schema_identity=None if target.schema is None else schema_identity(target.schema)))
    if len(outputs) > 32 or len({row['uri'] for row in outputs}) != len(outputs):
        raise ForgeError('Managed sequence outputs must be unique and bounded to 32')
    return outputs


def inspect_permissions(root, entry, arguments, tables, targets, *, control):
    """Use the original bounded checker; incomplete evidence grants no sequence."""
    from demiflow.forge.flow_check import FlowChecker
    from demiflow.forge.platform import inspect_modules, PUBLIC_MODULES, LIMITS
    from demiflow.forge.project_bindings import resolve_flow_resources
    from pathlib import Path
    # Queue compatibility is not a current Dataset composition surface. Its
    # historical reader must not become a second action protocol here.
    modules = tuple(name for name in PUBLIC_MODULES if name != 'demiflow.queue')
    catalog = inspect_modules(modules, Path(__file__).resolve().parents[2], LIMITS)
    report = FlowChecker(root, catalog, tables, targets,
        resource_resolver=lambda tree, refs, bindings: resolve_flow_resources(
            root, tree, refs, bindings, control=control)).inspect(entry, arguments)
    if report['status'] != 'checked':
        return None, report
    return action_permissions(report), report


def pin_passive_sources(sources, report):
    """Add later source files to the existing immutable Python source inventory."""
    for name, digest in report['binding']['sources'].items():
        if name.endswith('.py'):
            sources.read(sources.root / name)
            if sources.digests[name] != digest:
                raise ForgeError('Passive source changed before sealing', code='conflict')
    sources.verify()
