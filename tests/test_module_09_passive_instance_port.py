"""Worker construction, batch and finite finish consume one actual10 adapter.

The two callback probes inspect the generic handoff only. They do not replace
or claim to validate write publication, journal authority or commit scope.
"""
from dataclasses import replace

import pytest

from demiflow.data.plan import CallableSpec
from demiflow.execution.kernels.operator import OperatorKernel
from demiflow.execution.operator_bindings.write_selection import WriteSelection
from test_module_09_kernel_work_binding import bound_services
from test_runtime_v3_k import InputPort, program, rec, spec


def select(row):
    return row['keep']


@pytest.mark.parametrize('required', [False, True])
def test_same_passive_instance_facts_drive_start_batch_and_finite_finish(monkeypatch, required):
    declaration = CallableSpec.create(WriteSelection, fn_constructor_kwargs={'when': select, 'target': None})
    services = bound_services(programs={'predicate': program(declaration)})
    services.assignment.run_id = 'run'
    services.assignment.action_id = 'action'
    value = spec('WriteOp', {'write_selection': required, 'program': 'predicate'},
                 inputs=[InputPort('main', 'finite_complete')])
    kernel = OperatorKernel(value, services=services, partition_id='p0')
    assert kernel._adapter.requires_instance is required
    assert kernel._adapter.program_key == ('predicate' if required else None)
    seen = []
    def invoke(spec, records, *, instance, services, schemas, ordinal, observe, write_selection=None):
        assert write_selection is None  # This probe uses a whole-input adapter.
        seen.append(('batch', instance, ordinal))
        if required:
            assert type(instance.target) is WriteSelection and instance.target.state is not None
            assert instance(records[0].inline) is True
        else:
            assert instance is None
        yield from records
    def finish(spec, *, instance, services, mode, ordinal, finite_input, cursor, schemas, retain):
        seen.append(('whole', instance, ordinal))
        assert mode == 'whole' and finite_input.eoi
        assert cursor == {'port': 'main', 'emitted': 0}
        yield from ()
    monkeypatch.setattr('demiflow.execution.kernels.operator.invoke_batch', invoke)
    kernel._adapter = replace(kernel._adapter, finish=finish)
    rows = (rec({'keep': True}),)
    try:
        kernel.start()
        assert list(kernel._invoke_batch(rows)) == list(rows)
        assert list(kernel._invoke_batch(rows)) == list(rows)
        assert list(kernel.finish('main')) == []
        assert [(phase, ordinal) for phase, _, ordinal in seen] == [('batch', 0), ('batch', 1), ('whole', 0)]
        assert all(instance is seen[0][1] for _, instance, _ in seen)
        assert (kernel._instance is not None) is required
    finally:
        kernel.close()
