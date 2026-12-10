"""Source-owned publication facts never grant reads or bypass exact key checks."""
from dataclasses import replace

import lance
import pyarrow as pa
import pytest

from demiflow.data.sources import LanceSource
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.sources.snapshots import exact_scan_rows
from demiflow.lance.model import LanceScanSpec
from test_runtime_v3_s import FakeStore, make_bounds, make_snapshot


@pytest.mark.parametrize('options,expected', [
    ({}, True), ({'version': 1}, True), ({'version': 1, 'limit': 1}, True),
    ({'filter': 'id > 0'}, False), ({'columns': ('id',)}, False),
    ({'projection': (('id', 'id+1'),)}, False),
])
def test_actual_fixed_scan_proof_is_passive_and_preserves_subset_boundary(tmp_path, monkeypatch, options, expected):
    uri = str(tmp_path / 'source.lance')
    lance.write_dataset(pa.table({'id': [0, 1], 'value': ['a', 'b']}), uri)
    source = LanceSource(LanceScanSpec(uri, **options))
    snapshot = make_snapshot(source, FakeStore(), bounds=make_bounds())
    # Later writes do not silently rebase the already fixed snapshot.
    lance.write_dataset(pa.table({'id': [2], 'value': ['c']}), uri, mode='append')
    def forbidden(*args, **kwargs):
        pytest.fail('A passive source proof opened data')
    monkeypatch.setattr(lance, 'dataset', forbidden)
    assert exact_scan_rows(snapshot) is expected
    assert snapshot.immutable_identity['version'] == 1


def test_unproven_snapshot_fields_never_authorize_exact_publication(tmp_path):
    uri = str(tmp_path / 'source.lance')
    lance.write_dataset(pa.table({'id': [0]}), uri)
    snapshot = make_snapshot(LanceSource(LanceScanSpec(uri, version=1)), FakeStore(), bounds=make_bounds())
    assert exact_scan_rows(snapshot)
    for update in ({'version': True}, {'version': 0}, {'kind': 'task'}):
        fixed = {**thaw_json(snapshot.immutable_identity), **update}
        assert not exact_scan_rows(replace(snapshot, immutable_identity=fixed))
    for update in ({'version': 2}, {'version': True}, {'kind': 'vector'},
                   {'filter': 'id = 0'}, {'limit': True}, {'unproven_option': True}):
        fixed = thaw_json(snapshot.immutable_identity)
        fixed['query'].update(update)
        assert not exact_scan_rows(replace(snapshot, immutable_identity=fixed))
    assert not exact_scan_rows(replace(snapshot, immutable_identity=thaw_json(snapshot.immutable_identity), finite=False))
    assert not exact_scan_rows(replace(snapshot, immutable_identity=thaw_json(snapshot.immutable_identity), replay='attempt_only'))
    assert not exact_scan_rows(object())
