"""Passive admission for one real consumption in an already sealed entry.

This does not build a plan, call an operator, read a source or own execution.
Actual graphs and recovery identities remain the original compiler's work.
"""
import inspect
from pathlib import Path

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.checked import _equal
from demiflow.execution.pipeline.values import resolve


def check_callsite(declaration, source_root):
    """The consumption must come from its pinned Python call, not another site."""
    site = declaration['site']
    locations = {(site['line'], site['column'])}
    if 'call_line' in site:
        locations.add((site['call_line'], site['call_column']))
    frame = inspect.currentframe()
    try:
        while frame is not None:
            filename = Path(frame.f_code.co_filename)
            if filename.is_absolute() and filename.is_relative_to(source_root):
                positions = inspect.getframeinfo(frame, context=0).positions
                if (filename.relative_to(source_root).as_posix() == site['path']
                        and (positions.lineno, positions.col_offset) in locations):
                    return
            frame = frame.f_back
    finally:
        del frame
    raise DataflowError('FENCED', 'Consumption differs from its sealed call site')


def consumer_arguments(kind, arguments, *, compiled=False):
    """Project declared public parameters onto the original consumer request."""
    if kind == 'take':
        result = {'limit': arguments['n']}
        if arguments['format'] != 'rows':
            result['format'] = arguments['format']
        return result
    if kind == 'take_all':
        return {key: arguments[key] for key in ('max_rows', 'max_bytes')}
    if kind == 'run':
        return {key: arguments[key] for key in ('log_every', 'stall_timeout', 'stop_file')}
    if kind == 'iter_batches':
        result = {key: arguments[key] for key in ('batch_size', 'batch_format', 'drop_last')}
        if compiled:
            from demiflow.data.execution_contract import normalize_batch_format
            result['batch_format'] = normalize_batch_format(result['batch_format'])
            result['prefetch_batches'] = arguments['prefetch_batches']
        return result
    return {}


def _source_matches(source, declared, values, handles):
    from demiflow.data.sources import RangeSource, LanceSource, MaterializedSource
    from demiflow.data.flow_contract import normalize_arguments
    from demiflow.execution.seal.plan_facts import source_facts
    from demiflow.execution.sources.materialized_input import InputMaterializedHandle
    args = resolve(declared['arguments'], values)
    if type(source) is RangeSource and declared['kind'] == 'range':
        actual, expected = dict(n=source.count, backend_options=source.native_options), args
    elif type(source) is LanceSource and declared['kind'] == 'read_table':
        actual = source_facts(source)['arguments']
        normalized = normalize_arguments('read_table', 'lazy', args)
        expected = {key: normalized.get(key) for key in actual}
    elif type(source) is MaterializedSource and declared['kind'] == 'materialize':
        return handles.get(id(source.handle)) == declared['id']
    elif (type(source) is MaterializedSource and declared['kind'] == 'from_items'
            and type(source.handle) is InputMaterializedHandle):
        actual = [row for block in source.handle.blocks for row in block]
        expected = args['items']
    else:
        return False
    try:
        _equal(actual, expected, 'source.' + declared['id'])
    except (ValueError, TypeError):
        return False
    return True


def check_sources(compiled, permission, declarations, values, handles):
    """Compare actual passive source declarations with their permitted facts."""
    refs = list(permission['source_refs'])
    refs.extend(ref for ref in permission['value_refs'] if declarations[ref]['kind'] == 'materialize')
    sources = [row.source_spec for row in compiled.declarations if row.source_spec is not None]
    if len(sources) != len(refs):
        raise DataflowError('FENCED', 'Compiled source count differs from its passive permission')
    pending = list(refs)
    for source in sources:
        matched = next((ref for ref in pending if _source_matches(source, declarations[ref], values, handles)), None)
        if matched is None:
            raise DataflowError('FENCED', 'Compiled source differs from its passive permission')
        pending.remove(matched)


def target_permissions(permission, declarations):
    """Ask the original target owner for this action's passive target facts."""
    from demiflow.execution.outputs.target_grants import describe_write_permission
    return [describe_write_permission(declarations[ref]['arguments'],
                action_id=permission['action_id'], permission_ref=ref)
            for ref in permission['target_refs']]


def check_logical_declarations(source, plan, permission, declarations, values, handles, *, source_root, instances):
    """Compare the real immutable declarations with their original passive facts.

    This visits existing objects only. It does not build, rewrite, lower or seal
    a plan, infer domain semantics, construct a callable, or open an input.
    """
    from demiflow.data import plan as ops
    from demiflow.data.sources import KeyedSource, UnionSource, MaterializedSource
    from demiflow.execution.seal.plan_facts import operation_facts, source_facts
    checked, visiting = set(), set()

    def callable_matches(spec, expected, raw, label):
        target = spec.target
        construction = expected.get('construction')
        if construction is not None:
            owner = target.__self__ if inspect.ismethod(target) else target
            if inspect.isclass(owner) or inspect.isfunction(owner):
                raise DataflowError('FENCED', 'Callable instance differs from its passive construction')
            key = construction['construction_id']
            if key not in instances:
                _equal(object.__getattribute__(owner, '__dict__'), construction['state'], label + '.constructor_state')
                if any(item is owner for item in instances.values()):
                    raise DataflowError('FENCED', 'Distinct passive actors share one runtime instance')
                instances[key] = owner
            elif instances[key] is not owner:
                raise DataflowError('FENCED', 'Passive actor changed its runtime instance')
            target = type(owner)
        _equal(target.__module__, expected['module'], label + '.callable_module')
        _equal(target.__name__, expected['name'], label + '.callable_name')
        if Path(inspect.getfile(target)).resolve() != source_root / (expected['module'].replace('.', '/') + '.py'):
            raise DataflowError('FENCED', 'Callable is outside the sealed source closure')
        for name, actual in [('fn_args', spec.call_args), ('fn_kwargs', spec.call_kwargs),
                             ('fn_constructor_args', spec.constructor_args), ('fn_constructor_kwargs', spec.constructor_kwargs)]:
            _equal(actual, resolve(raw.get(name) or ([] if name.endswith('args') and not name.endswith('kwargs') else {}), values),
                   label + '.' + name)

    def operation_matches(operation, row):
        label, evidence = row['id'], row['admission']
        if row['kind'] == 'write':
            if type(operation) is not ops.WriteOp:
                raise DataflowError('FENCED', 'Passive WriteOp changed its actual operation')
            # The original target owner checks all target/configuration fields
            # against the actual compiled occurrence before business admission.
        else:
            actual = operation_facts(operation)
            expected = resolve(evidence['arguments'], values)
            if row['kind'] == 'count':
                _equal(actual['kind'], 'aggregate', label + '.kind')
                _equal(actual['arguments'], {'names': ['count'], 'row_count': True}, label + '.count')
            else:
                _equal(actual['kind'], evidence['capability']['kind'], label + '.kind')
                for key, value in actual['arguments'].items():
                    desired = expected.get(key)
                    if key == 'catch':
                        value = [{'symbol': item} for item in value]
                        desired = desired or []
                    if key == 'inputs' and isinstance(desired, list):
                        desired = {item: item for item in desired}
                    _equal(value, desired, label + '.' + key)
            _equal(actual['native_options'], evidence['capability']['native_options'], label + '.native_options')
            _equal(actual.get('resource_declaration'), evidence['capability'].get('resource_declaration'), label + '.resources')
            _equal(actual.get('native'), resolve(evidence['native'], values), label + '.native')
        if evidence['operator'] is not None:
            callable_matches(operation.callable, evidence['operator'], row['arguments'], label)
        for name, expected in evidence['callbacks'].items():
            spec = getattr(operation, 'callable', None)
            owner = operation if spec is None else spec.target
            owner = owner.__self__ if inspect.ismethod(owner) else owner
            callable_matches(ops.CallableSpec(getattr(owner, name)), expected, {}, label + '.' + name)

    def chain(current_source, current_plan, reference, depth=0):
        key = (id(current_source), id(current_plan), reference)
        if key in checked:
            return
        if key in visiting or depth > 128 or len(checked) + len(visiting) > 1024:
            raise DataflowError('FENCED', 'Passive declaration structure exceeds its bounded closure')
        visiting.add(key)
        for operation in reversed(current_plan.operations):
            row = declarations[reference]
            if len(row['inputs']) != 1 or row['kind'] in {'materialize', *NATIVE_KINDS}:
                raise DataflowError('FENCED', 'Actual operation differs from its passive input structure')
            operation_matches(operation, row)
            reference = row['inputs'][0]
        row = declarations[reference]
        if type(current_source) in (KeyedSource, UnionSource):
            fact = source_facts(current_source)
            _equal(fact['kind'], row['kind'], reference + '.source_kind')
            expected = resolve(row['admission']['arguments'], values)
            for name, value in fact['arguments'].items():
                _equal(value, expected.get(name), reference + '.' + name)
            parents = row['inputs']
            if type(current_source) is UnionSource:
                def flattened(refs):
                    for ref in refs:
                        if declarations[ref]['kind'] == 'union':
                            yield from flattened(declarations[ref]['inputs'])
                        else:
                            yield ref
                parents = list(flattened(parents))
                inputs = current_source.inputs
            else:
                inputs = [current_source.left] + ([] if current_source.right is None else [current_source.right])
                if current_source.kind == 'reduce':
                    callable_matches(ops.CallableSpec(current_source.reducer, call_kwargs=current_source.reducer_kwargs or {}),
                                     row['admission']['operator'], row['arguments'], reference)
            if len(inputs) != len(parents):
                raise DataflowError('FENCED', 'Actual input ports differ from the passive declaration')
            for item, ref in zip(inputs, parents):
                chain(item.source, item.plan, ref, depth + 1)
        elif type(current_source) is MaterializedSource and row['kind'] == 'materialize':
            if handles.get(id(current_source.handle)) != reference:
                raise DataflowError('FENCED', 'Materialized input is not the original permitted action value')
        elif row['role'] != 'source' or not _source_matches(current_source, row, values, handles):
            raise DataflowError('FENCED', 'Actual source differs from its passive input declaration')
        # Leaf source facts are compared to the actual compiled source by
        # check_sources; materialization never traverses or reruns its prefix.
        visiting.remove(key)
        checked.add(key)

    from demiflow.execution.contracts.pipeline import NATIVE_CONSUMPTION_KINDS as NATIVE_KINDS
    parents = declarations[permission['declaration_ref']]['inputs']
    if len(parents) != 1:
        raise DataflowError('FENCED', 'Consumption has no unique passive Dataset input')
    chain(source, plan, parents[0])
