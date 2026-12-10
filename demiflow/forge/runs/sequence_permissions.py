"""Project existing passive wiring evidence into native action permissions.

No project code runs here. The compiler still owns every actual graph, and
only the original output adapter can prepare/grant an actual write target.
"""
from demiflow.execution.host.inspection import validate_action_permissions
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
                         site=dict(path=row['source'], line=row['line'], column=row['column'],
                             **({key: row[key] for key in ('call_line', 'call_column')} if 'call_line' in row else {})),
                         arguments={key: value for key, value in row['parameters'].items()
                                    if not (type(value) is dict and set(value) == {'dataset_node'})},
                         inputs=parents[row['id']], value_inputs=values[row['id']],
                         admission=dict(capability=row['capability_fact'],
                             arguments=row['analysis'].get('stream_arguments', row['normalized_parameters']),
                             native=row['analysis'].get('native'), operator=row['operator'],
                             callbacks=row['callbacks'])) for row in report['nodes']]
    from demiflow.execution.host.inspection import passive_action_closure
    indexed = {row['id']: row for row in declarations}
    actions, prior = [], set()
    for ordinal, reference in enumerate(report['actions'], 1):
        actions.append(dict(ordinal=ordinal, action_id='action-' + str(ordinal),
            kind=nodes[reference]['kind'], declaration_ref=reference,
            **passive_action_closure(indexed, reference, prior)))
        prior.add(reference)
    return validate_action_permissions(dict(actions=actions, declarations=declarations))


def permitted_outputs(permissions):
    """Read passive target facts using the original native WriteOp declaration.

    These have a permission reference, never a fabricated compiled occurrence.
    Native compilation must bind that reference before a worker can start.
    """
    from demiflow.execution.host.inspection import describe_write_permission
    validate_action_permissions(permissions)
    indexed = {row['id']: row for row in permissions['declarations']}
    outputs = []
    for action in permissions['actions']:
        for reference in action['target_refs']:
            arguments = indexed[reference]['arguments']
            outputs.append(describe_write_permission(arguments,
                action_id=action['action_id'], permission_ref=reference))
    if len(outputs) > 32 or len({row['uri'] for row in outputs}) != len(outputs):
        raise ForgeError('Managed sequence outputs must be unique and bounded to 32')
    return outputs


def training_topologies(report):
    """Read declared training requirements from the first graph and later values.

    Only dependencies actually used by a permitted consumption participate.
    These are requests for the existing trusted deployment, never host grants
    or compiled occurrences for a later action.
    """
    from demiflow.execution.host.inspection import NATIVE_SEQUENCE_SUBMISSION_FORMAT
    result = [node['analysis']['topology'] for node in report['nodes'] if node.get('kind') == 'fit']
    contract = report.get('native_contract', {})
    if contract.get('format') == NATIVE_SEQUENCE_SUBMISSION_FORMAT:
        from demiflow.execution.host.inspection import training_permission_facts
        permissions = validate_action_permissions(contract['permissions'])
        used = {ref for action in permissions['actions'] for ref in action['value_refs']}
        for row in permissions['declarations']:
            if row['id'] in used and row['role'] == 'value':
                fact = training_permission_facts(row)
                if fact is not None:
                    result.append(fact['arguments']['recipe']['topology'])
    return result


def inspect_permissions(root, entry, arguments, tables, targets, *, control):
    """Use the original bounded checker; incomplete evidence grants no sequence."""
    from demiflow.forge.flow_check import FlowChecker
    from demiflow.forge.platform import inspect_modules, PUBLIC_MODULES, LIMITS
    from demiflow.forge.project_bindings import resolve_flow_resources
    from pathlib import Path
    # Queue compatibility is not a current Dataset composition surface. Its
    # historical reader must not become a second action protocol here.
    catalog = inspect_modules(PUBLIC_MODULES, Path(__file__).resolve().parents[2], LIMITS)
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
