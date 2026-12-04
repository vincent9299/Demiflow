"""A stored output is passive program data; only its actual reader opens it."""
from dataclasses import replace
import time
import pytest
from demiflow.data.sources import MaterializedSource
from demiflow.execution.outputs.dataflow_handles import StoredMaterializedHandle, MaterializedSourceReference
from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.sources.declarations import passive_source_declaration
from demiflow.execution.seal.plan import _base_code_identity_from_value
from demiflow.execution.seal.program_codec import encode, decode
from test_runtime_v3_x import make_bounds


def test_materialized_program_keeps_original_identity_without_opening_or_hooks(monkeypatch):
    from types import SimpleNamespace as NS
    from demiflow.execution.storage import objects
    def forbidden(*args, **kwargs):
        pytest.fail('Passive reconstruction cannot open a store or invoke a serialization hook')
    handle = object.__new__(StoredMaterializedHandle)
    handle._released = False
    handle._store = NS(root='/original/run/artifacts', store_id='store')
    handle._manifest_ref = ArtifactRef('a'*64, 12, 'store', 'a'*64,
        'application/vnd.demiflow.dataflow-sink-publication.v4')
    handle._rows, handle._bounds = 3, make_bounds()
    source = MaterializedSource(handle, row_count=3)
    expected = _base_code_identity_from_value('source', source)
    monkeypatch.setattr(StoredMaterializedHandle, '__getstate__', forbidden)
    monkeypatch.setattr(StoredMaterializedHandle, '__setstate__', forbidden)
    monkeypatch.setattr(objects, 'RunArtifactStore', forbidden)
    passive = passive_source_declaration(source)
    assert type(passive.handle) is MaterializedSourceReference
    assert _base_code_identity_from_value('source', passive) == expected
    raw, retained, peak = encode(passive, maximum=32<<20)
    restored = decode(raw, loading_bytes=peak, deadline=time.monotonic()+10,
        retained_bytes=retained, decode_peak_bytes=peak)
    assert restored == passive
    assert _base_code_identity_from_value('source', restored) == expected


@pytest.mark.parametrize('changes', [dict(store_id='other'), dict(row_count=-1), dict(bounds=None)])
def test_materialized_source_refuses_changed_location_before_read(changes, monkeypatch):
    from demiflow.execution.storage import objects
    monkeypatch.setattr(objects, 'RunArtifactStore', lambda **kw: pytest.fail('Invalid facts must precede IO'))
    value = MaterializedSourceReference('/original', 'store',
        ArtifactRef('a'*64, 1, 'store', 'a'*64, 'application/json'), 1, make_bounds())
    with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
        replace(value, **changes).rows()
