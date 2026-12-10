"""restore_function accepts only a plain function."""
import functools

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.task_scope import restore_function, snapshot_function


def _plain():
    return 1


class _Carrier:
    """Has every attribute the restore reads from a function, and is not one."""
    __code__ = _plain.__code__
    __closure__ = None
    __defaults__ = None
    __kwdefaults__ = None

    def __call__(self):
        return 1


def test_an_object_with_function_like_attributes_is_refused_and_keeps_its_fields():
    target = _Carrier()
    target.kept = 'original'
    with pytest.raises(DataflowError) as refused:
        restore_function(target, {'value': {}}, max_bytes=1 << 20)
    assert refused.value.code == 'INCOMPATIBLE_HISTORY'
    assert vars(target) == {'kept': 'original'}


@pytest.mark.parametrize('target', [functools.partial(_plain), len, _Carrier, _Carrier().__call__],
                         ids=['partial', 'builtin', 'class', 'bound-method'])
def test_other_callables_are_refused_before_any_state_is_read(target):
    with pytest.raises(DataflowError) as refused:
        restore_function(target, {'value': {}}, max_bytes=1 << 20)
    assert refused.value.code == 'INCOMPATIBLE_HISTORY'


def test_a_plain_closure_function_still_restores():
    def make():
        count = 0

        def step(limit=3):
            nonlocal count
            count += 1
            return count
        return step

    first = make()
    first.label = 'a'
    first(), first()
    image = snapshot_function(first, max_bytes=1 << 20)
    assert image['mode'] == 'task_function'
    second = make()
    second.label = 'a'
    restore_function(second, image, max_bytes=1 << 20)
    assert second() == 3 and second.label == 'a' and second.__defaults__ == (3,)
