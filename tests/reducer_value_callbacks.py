"""Business callbacks with a finite module dependency closure for actual workers."""
from pathlib import Path

def _check_tree(expected_tree):
    import demiflow
    if not Path(demiflow.__file__).resolve().is_relative_to(expected_tree):
        raise AssertionError('worker imported a different source tree')


def _fold_list(state, row, *, expected_tree):
    _check_tree(expected_tree)
    return state + [row['v']]


def _fold_scalar(state, row, *, expected_tree):
    _check_tree(expected_tree)
    return state * 10 + row['v']


def _fold_dict(state, row, *, expected_tree):
    _check_tree(expected_tree)
    return {'k': row['k'], 'values': state['values'] + [row['v']]}


def _box(value, *, expected_tree):
    _check_tree(expected_tree)
    return {'type': type(value).__name__, 'value': value}


def _fold_typed(state, row, *, calls):
    with Path(calls).open('a') as target:
        target.write(str(row['v']) + '\n')
    return state + [(row['v'], b'\x00\xff', -0.0)]


def _slow_keep(value):
    import time
    # A module callback must have identical bytecode in pytest and the worker;
    # pytest rewrites bare asserts only in the driver import.
    if type(value) is not list or type(value[0]) is not tuple:
        raise AssertionError('materialized reducer value changed type')
    time.sleep(.02)
    return True


def _oversized_value(state, row, *, calls, width):
    with Path(calls).open('a') as target:
        target.write('called\n')
    return ['x' * width]


