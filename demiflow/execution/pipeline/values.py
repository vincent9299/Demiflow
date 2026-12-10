"""Bounded scalar expressions over completed native action facts.

These describe checks and arguments, never execution topology. Python still
executes the Flow; the checker compares its actual arguments to these facts.
"""
import operator

_BINARY = {'eq': operator.eq, 'ne': operator.ne, 'lt': operator.lt,
           'le': operator.le, 'gt': operator.gt, 'ge': operator.ge,
           'add': operator.add, 'sub': operator.sub}


def resolve(value, completed, *, depth=0):
    if depth > 32:
        raise ValueError('Native value expression exceeds depth budget')
    if type(value) is list:
        return [resolve(item, completed, depth=depth + 1) for item in value]
    if type(value) is not dict:
        return value
    if set(value) == {'runtime_value'}:
        ref = value['runtime_value']
        if type(ref) is dict and set(ref) == {'node', 'write_ref', 'field'}:
            producer = completed.get(ref['node'])
            if (type(producer) is not dict or set(producer) != {'write_receipts'}
                    or type(ref['write_ref']) is not str or type(ref['field']) is not str
                    or ref['field'] not in {'committed_version', 'written_rows', 'input_rows'}):
                raise ValueError('Receipt value is not from an original completed write')
            receipt = producer['write_receipts'].get(ref['write_ref'])
            if type(receipt) is not dict or ref['field'] not in receipt:
                raise ValueError('Original ACK has no requested receipt value')
            return receipt[ref['field']]
        if (type(ref) is not dict or set(ref) not in (
                {'node'}, {'node', 'field'}, {'node', 'index'}, {'node', 'index', 'field'})
                or type(ref['node']) is not str or ref['node'] not in completed):
            raise ValueError('Native value is not from a completed action')
        result = completed[ref['node']]
        if 'index' in ref:
            if type(ref['index']) is not int or ref['index'] != 0 or type(result) is not list or len(result) != 1:
                raise ValueError('Native value projection requires a completed single-row collection')
            result = result[0]
        if 'field' in ref:
            if type(ref['field']) is not str or type(result) is not dict or ref['field'] not in result:
                raise ValueError('Native completion fact has no requested field')
            result = result[ref['field']]
        return result
    if set(value) == {'value_expression', 'arguments'}:
        op, arguments = value['value_expression'], value['arguments']
        if type(arguments) is not list or not 1 <= len(arguments) <= 2:
            raise ValueError('Invalid native value expression')
        args = [resolve(v, completed, depth=depth + 1) for v in arguments]
        if any(type(v) not in (int, float, bool, str, type(None)) for v in args):
            raise ValueError('Native expressions require scalar values')
        if op == 'not' and len(args) == 1 and type(args[0]) is bool:
            return not args[0]
        if op in _BINARY and len(args) == 2:
            return _BINARY[op](*args)
        raise ValueError('Unsupported native value expression')
    return {key: resolve(item, completed, depth=depth + 1) for key, item in value.items()}
