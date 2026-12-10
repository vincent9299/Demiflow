"""SDK-side write declaration contract, independent of publication execution."""
from pathlib import Path

import pytest

import demiflow
from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.lance.model import LanceWriteSpec


@pytest.fixture(autouse=True)
def bound_tree():
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])


def forbidden_source():
    raise AssertionError('write declaration opened its source')


def selection(row):
    raise AssertionError('write declaration invoked selection')


@pytest.mark.parametrize('mode', ['create', 'append', 'overwrite', 'merge'])
def test_sdk_forwards_frozen_options_to_agreed_passive_target_checker(tmp_path, monkeypatch, mode):
    from demiflow.execution.outputs import sinks

    checked = []
    # This isolates the SDK caller's exact interface. The real M12 checker,
    # M04 compiler and publication behavior are tested in the combined candidate.
    def check(target, *, mode, on, when_not_matched):
        checked.append((target, mode, on, when_not_matched))
    monkeypatch.setattr(sinks, 'check_write_declaration', check, raising=False)
    keys = ['id'] if mode == 'merge' else None
    target = LanceWriteSpec(str(tmp_path/'untouched.lance'), mode=mode,
                           on=('id',) if mode == 'merge' else ())
    original_identity = target.to_dict()
    options = {'ray': {'worker_resources': {'cpu': 1}}}
    source = data.from_iter(forbidden_source)
    declared = source.write(target, mode=mode, on=keys, backend_options=options,
                            when=selection, output_ref='published')
    operation, = declared._plan.operations
    expected_keys = ('id',) if mode == 'merge' else ()
    assert checked == [(target, mode, expected_keys, 'error')]
    assert operation.target is target and operation.mode == mode and operation.on == expected_keys
    assert operation.when is selection and operation.output_ref == 'published'
    assert not hasattr(operation, 'commit_scope')
    assert operation.native_options.worker_resources['cpu'] == 1
    options['ray']['worker_resources']['cpu'] = 99
    if keys is not None:
        keys.append('late_mutation')
    assert operation.native_options.worker_resources['cpu'] == 1 and operation.on == expected_keys
    assert source._plan.is_empty and target.to_dict() == original_identity
    assert not (tmp_path/'untouched.lance').exists()


@pytest.mark.parametrize('arguments', [
    {'mode': 'write'}, {'mode': True}, {'mode': 'delete'},
    {'mode': 'merge'}, {'mode': 'merge', 'on': []},
    {'mode': 'merge', 'on': ['id', 'id']}, {'mode': 'merge', 'on': ['']},
    {'mode': 'merge', 'on': [1]}, {'mode': 'merge', 'on': b'id'},
    {'mode': 'merge', 'on': {'id': 'id'}},
    {'mode': 'append', 'on': []}, {'mode': 'create', 'on': 'id'},
    {'mode': 'append', 'when_not_matched': 'ignore'},
    {'mode': 'merge', 'on': 'id', 'when_not_matched': 'unknown'},
    {'mode': 'append', 'request_policy': {}},
    {'mode': 'append', 'when': True}, {'mode': 'append', 'output_ref': ''},
    {'mode': 'append', 'backend_options': {'unknown': {}}},
])
def test_invalid_write_arguments_fail_before_target_check_or_execution(tmp_path, monkeypatch, arguments):
    from demiflow.execution.outputs import sinks

    def forbidden_check(*args, **kwargs):
        raise AssertionError('invalid SDK options reached target checker')
    monkeypatch.setattr(sinks, 'check_write_declaration', forbidden_check, raising=False)
    source = data.from_iter(forbidden_source)
    with pytest.raises((TypeError, ValueError)):
        source.write(LanceWriteSpec(str(tmp_path/'untouched.lance')), **arguments)
    assert source._plan.is_empty and not (tmp_path/'untouched.lance').exists()


def test_target_conflict_propagates_without_mutating_the_original_declaration(tmp_path, monkeypatch):
    from demiflow.execution.outputs import sinks

    target = LanceWriteSpec(str(tmp_path/'untouched.lance'), mode='merge', on=('id',),
                            when_not_matched='insert')
    original = DataflowError('INVALID_CONTRACT', 'target merge policy differs')
    def check(actual, **arguments):
        assert actual is target and target.when_not_matched == 'insert'
        assert arguments == {'mode': 'merge', 'on': ('id',), 'when_not_matched': 'error'}
        raise original
    monkeypatch.setattr(sinks, 'check_write_declaration', check, raising=False)
    source = data.from_iter(forbidden_source)
    with pytest.raises(DataflowError) as caught:
        source.write(target, mode='merge', on='id', when_not_matched='error')
    assert caught.value is original and target.when_not_matched == 'insert'
    assert source._plan.is_empty


def test_commit_scope_is_not_an_action_override(tmp_path):
    with pytest.raises(TypeError, match='commit_scope'):
        data.from_iter(forbidden_source).write(
            LanceWriteSpec(str(tmp_path/'untouched.lance')), mode='append', commit_scope='batch')
