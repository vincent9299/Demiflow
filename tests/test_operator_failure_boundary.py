"""Domain failures keep public meaning while common transport remains neutral."""
import ast
import json
from pathlib import Path

import pytest

from demiflow import data
from demiflow.execution.contracts import dataflow_failures
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_failures import failure_payload, restore_failure, failure_memory_bound
from demiflow.execution.contracts.operator_errors import OperatorFailure
from demiflow.execution.contracts.record_codec import metadata_structure_bound
from demiflow.execution.operator_bindings.failures import restore_operator_failure
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.operator_llm.errors import PromptResponseContractError
from demiflow.operator_llm.journal import UncertainPromptCall


def contract_failure(row):
    raise PromptResponseContractError('invalid provider result')


def uncertain_failure(row):
    raise UncertainPromptCall('original request outcome unknown')


class BrokenLifecycle:
    def __init__(self, phase):
        self.phase = phase

    def __call__(self, row):
        return row

    async def astart(self):
        if self.phase == 'start':
            raise PromptResponseContractError('original start failed')

    async def aclose(self):
        if self.phase == 'close':
            raise PromptResponseContractError('original close failed')


@pytest.mark.parametrize('original', [PromptResponseContractError('bad response'), UncertainPromptCall('unknown')])
def test_wire_is_data_only_and_only_operator_boundary_reconstructs(original):
    payload = failure_payload(original)
    assert failure_memory_bound(original) >= 3 * metadata_structure_bound(payload)
    neutral = restore_failure(json.loads(json.dumps(payload)))
    assert type(neutral) is OperatorFailure
    assert neutral.__traceback__ is None and neutral.__cause__ is None
    assert failure_payload(neutral)['operator_error'] == payload['operator_error']
    actual = restore_operator_failure(neutral)
    assert type(actual) is type(original) and str(actual) == str(original)


def test_unknown_cannot_become_capacity_or_another_declared_kind(monkeypatch):
    import importlib
    monkeypatch.setattr(importlib, 'import_module', lambda *a, **k: pytest.fail('no tag can import a module'))
    payload = failure_payload(UncertainPromptCall('unknown'))
    with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'):
        restore_failure({**payload, 'code': 'CAPACITY_PENDING'})
    forged = {**payload, 'code': 'INTERNAL_PROTOCOL', 'operator_error': {'kind': 'business'}}
    with pytest.raises(DataflowError, match='classification'):
        restore_operator_failure(restore_failure(forged))
    unknown = restore_failure({**payload, 'error_type': 'business.untrusted.Factory'})
    assert restore_operator_failure(unknown) is unknown
    assert unknown.code == 'UNKNOWN_EFFECT'


def test_unknown_subclass_keeps_fatal_code_without_inheriting_a_trusted_tag():
    class Custom(UncertainPromptCall):
        pass
    payload = failure_payload(Custom('unknown'), builtin_base=True)
    assert payload['code'] == 'UNKNOWN_EFFECT' and payload['error_type'] is None
    assert type(restore_failure(payload)) is DataflowError


def test_malformed_local_annotation_cannot_break_failure_reporting():
    class Custom(ValueError):
        __operator_failure_spec__ = ('bad tag', 'unreviewed')
    payload = failure_payload(Custom('original detail'), builtin_base=True)
    assert 'operator_error' not in payload
    assert type(restore_failure(payload)) is ValueError


def test_nested_groups_preserve_domain_leaf_order_and_bounded_notes():
    original = ExceptionGroup('outer', [ValueError('first'), ExceptionGroup('inner', [
        UncertainPromptCall('second'), PromptResponseContractError('third')])])
    neutral = restore_failure(failure_payload(original))
    actual = restore_operator_failure(neutral)
    assert type(actual.exceptions[0]) is ValueError
    assert tuple(type(e) for e in actual.exceptions[1].exceptions) == (UncertainPromptCall, PromptResponseContractError)
    assert [str(e) for e in actual.exceptions[1].exceptions] == ['second', 'third']


def test_common_failure_codec_imports_no_domain_implementations():
    tree = ast.parse(Path(dataflow_failures.__file__).read_text())
    imports = [n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)]
    assert not any(name and name.startswith(('demiflow.operator_llm', 'demiflow.embeddings',
        'demiflow.services', 'demiflow.data.runtime_contract', 'demiflow.errors')) for name in imports)


@pytest.mark.parametrize('mode', ['thread', 'process'])
@pytest.mark.parametrize('callback,kind', [(contract_failure, PromptResponseContractError),
                                         (uncertain_failure, UncertainPromptCall)])
def test_real_worker_failure_reaches_public_action_and_unknown_is_not_caught(tmp_path, mode, callback, kind):
    with pytest.raises(kind) as caught:
        with RunContext.start(tmp_path / 'run'), data.local_execution(workers=1, worker_mode=mode):
            # Broad catch must never turn an unknown paid effect into a row miss.
            catch = (Exception,) if callback is uncertain_failure else ()
            data.range(1).map(callback, catch=catch).take_all(max_rows=1, max_bytes=65536)
    assert type(caught.value) is kind


@pytest.mark.parametrize('mode', ['thread', 'process'])
@pytest.mark.parametrize('phase', ['start', 'close'])
def test_real_lifecycle_error_also_reaches_the_public_boundary(tmp_path, mode, phase):
    with pytest.raises(PromptResponseContractError, match='original ' + phase + ' failed'):
        with RunContext.start(tmp_path / 'run'), data.local_execution(workers=1, worker_mode=mode):
            data.range(1).map(BrokenLifecycle, fn_constructor_args=[phase]).materialize()
