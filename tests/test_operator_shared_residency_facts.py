"""Passive operator facts separate proven common caches from occurrence resources."""
import pytest
from demiflow.data.plan import CallableSpec, MapOp
from demiflow.execution.compiler_support.dataflow_native import operator_execution_fields
from demiflow.planning.dataflow_compile import compile_kernel_spec
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def identity(row):
    return row


class UnknownActor:
    cache_bytes = 8 * 1024**2
    def __call__(self, row):
        return row


@pytest.mark.parametrize('kind,shared', [('function', 0), ('unknown', 0), ('lookup', 8 * 1024**2)])
def test_shared_facts_exclude_every_original_occurrence_auxiliary(kind, shared):
    from demiflow.operators.lookup import LanceLookup
    actor = (identity if kind == 'function' else UnknownActor() if kind == 'unknown' else
             LanceLookup({'uri': '/unopened/passive-only.lance', 'version': 1},
                         ('id',), None, 'matches', 1, 1024))
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    # A real baseline kernel needs no new config consumer: this test exercises
    # the 10-owned passive projection, independently of 04's field acceptance.
    baseline = compile_kernel_spec(MapOp(CallableSpec.create(identity)), program_ref=None, bounds=bounds)
    operation = MapOp(CallableSpec.create(actor))
    for record_bytes, request_bytes in ((0, 0), (8192, 0), (0, 65536), (8192, 65536)):
        fields, _ = operator_execution_fields(baseline, operation=operation,
            facts={'response_record_facts': (record_bytes, None), 'request_resource_bytes': request_bytes})
        assert fields.get('shared_instance_resident_bytes', 0) == shared
        assert fields.get('instance_resident_bytes', 0) == shared + record_bytes + request_bytes
        assert fields.get('shared_instance_resident_bytes', 0) <= fields.get('instance_resident_bytes', 0)
