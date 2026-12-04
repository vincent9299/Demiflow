"""Finite local boundaries preserve the original manifest and global cursor."""
from copy import deepcopy
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.local_boundary import _freeze as freeze_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.worker.checkpoint_window import CheckpointWindow
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_finite_borrow import fixture, make_seal
from test_runtime_v3_finite_input_progress import reader


def boundary(drain):
    inputs, gaps = [], []
    for port, stream, coverage, gap in drain.checkpoint_inputs():
        inputs.append(dict(port=port, stream=stream, coverage=coverage))
        if gap is not None:
            gaps.append(dict(gap, downstream_boundary='f' * 64))
    return dict(inputs=inputs, gaps=gaps, pending_inputs=[])


@pytest.mark.parametrize('routing', ['rebalance', 'broadcast', 'hash', 'target'])
def test_original_finite_gap_survives_two_cold_cursors_without_new_material(tmp_path, routing):
    with store_fixture(tmp_path) as (_, store, _):
        services, spec = fixture(store, routing=routing)
        seal, refs, expected = make_seal(services, spec)
        original_refs = {document(artifact_reference_fields(ref)) for ref in refs}
        original_objects = set((store.root / store.store_id / 'objects').iterdir())
        drain, _, result = reader(services, spec)
        drain.adopt(spec.edge_id, seal)
        all_rows = []
        try:
            for _ in range(2):
                assert drain.step(max_records=3, deadline_ms=1000) == 3
                saved, proof = drain.snapshot(), boundary(drain)
                for item in proof['inputs']:
                    assert document(item['coverage']['manifest_ref']) in original_refs
                for gap in proof['gaps']:
                    material, = gap['recovery']['materials']
                    assert material['data_ref'] == gap['coverage']['manifest_ref']
                    assert gap['coverage']['ranges'] == [[material['frame_start'], material['frame_end']]]
                all_rows.extend(result)
                drain.close()
                drain, _, result = reader(services, spec)
                drain.restore(saved)
                drain.validate_checkpoint_boundary(freeze_json(proof))
            while drain.step(max_records=1, deadline_ms=1000):
                pass
            all_rows.extend(result)
            assert all_rows == expected
            assert set((store.root / store.store_id / 'objects').iterdir()) == original_objects
        finally:
            drain.close()


@pytest.mark.parametrize('fault', ['processed', 'gap', 'material', 'missing', 'port', 'pending'])
def test_finite_restore_rejects_cursor_or_material_mismatch_before_callback(tmp_path, fault):
    with store_fixture(tmp_path) as (_, store, _):
        services, spec = fixture(store, routing='rebalance')
        seal, refs, _ = make_seal(services, spec)
        drain, _, _ = reader(services, spec)
        drain.adopt(spec.edge_id, seal)
        drain.step(max_records=3, deadline_ms=1000)
        saved, proof = drain.snapshot(), deepcopy(boundary(drain))
        if fault == 'processed': proof['inputs'][0]['coverage']['ranges'] = [[0, 2]]
        elif fault == 'gap': proof['gaps'][0]['coverage']['ranges'][0][0] = 2
        elif fault == 'material': proof['gaps'][0]['recovery']['materials'][0]['data_ref'] = artifact_reference_fields(refs[-1])
        elif fault == 'missing': proof['gaps'].pop(0)
        elif fault == 'port': proof['inputs'][0]['port']['input_port'] = 'foreign'
        else: proof['pending_inputs'] = [proof['inputs'][0]]
        restored, _, rows = reader(services, spec)
        try:
            restored.restore(saved)
            with pytest.raises(DataflowError, match='Finite checkpoint'):
                restored.validate_checkpoint_boundary(proof)
            assert rows == []
        finally:
            drain.close(); restored.close()


def test_finite_business_window_reserves_before_read_and_never_counts_foreign_frames(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        services, spec = fixture(store, routing='rebalance')
        seal, _, expected = make_seal(services, spec)
        drain, runner, rows = reader(services, spec)
        events = []
        runner._send = lambda kind, value: events.append((kind, value))
        runner._checkpoint_window = CheckpointWindow(NS(admission_units=2,
            entries={('terminal', 'input'): NS(input_rows=1, outputs=(),
                terminal_rows=0, terminal_payload_bytes=0)}), wake=lambda: None)
        runner._reserve_checkpoint_entry = WorkerGraphRunner._reserve_checkpoint_entry.__get__(runner)
        drain.adopt(spec.edge_id, seal)
        try:
            assert drain.step(max_records=20, deadline_ms=1000) == 3
            assert rows == expected[:2]
            assert drain.snapshot()[spec.edge_id]['positions']['p0'] == 3
            scanned = drain._scanned
            assert drain.step(max_records=20, deadline_ms=1000) == 0
            assert drain._scanned == scanned
            assert len(events) == 1 and events[0][0] == 'checkpoint_pressure'
            window = runner._checkpoint_window
            window.capture('original-cut')
            window.acknowledge('original-cut')
            assert drain.step(max_records=20, deadline_ms=1000) > 0
            assert rows == expected
        finally:
            drain.close()


def test_finite_seal_cannot_authorize_local_capture_with_absent_durable_consumer():
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    execution = NS(_graph=NS(), _phase_capture_cohort=('active',),
        _physical=NS(checkpoint_storage_bytes=1024,
        stages=(NS(stage_id='stage', partitions=('active',)),), bounds=NS(max_partitions=1),
        exchanges=(NS(mode='finite_sealed'),)),
        _durable_residency=NS(can_drain_in_place=lambda: False))
    assert not DataflowExecution._local_checkpoint_ready(execution)


def test_finite_reader_needs_no_racing_live_frontier_after_its_fixed_capture():
    from demiflow.execution.action_driver.checkpoint_capture import CaptureRound
    stream = NS(mode='finite_sealed', producer_partitions=('p',), consumer_partitions=('c',))
    execution = NS(_physical=NS(exchanges=(stream,)), _works={'producer': NS(partition_id='p')})
    round = NS(chunk=False, execution=execution, cut=NS(work_specs={'consumer': NS(partition_id='c')}))
    # No endpoint/control send: the immutable finite gap is already complete.
    CaptureRound._forward(round, 'consumer', 'producer')


@pytest.mark.parametrize('fault', [None, 'missing', 'changed_ref', 'changed_stage', 'unconfirmed'])
def test_cold_incremental_forward_uses_original_validated_completion_coordinates(fault):
    from demiflow.execution.action_driver.checkpoint_capture import CaptureRound
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
    ref = ArtifactRef(store_id='store', key='f' * 64, digest='f' * 64, size_bytes=1, media_type='application/json')
    producer_id = compute_whole_work_id('action', 1, 'producer-stage', 'p')
    prior = {producer_id: ref}
    coordinates = {producer_id: (ref, 'producer-stage', 'p')}
    if fault == 'missing': coordinates.clear()
    elif fault == 'changed_ref': coordinates[producer_id] = (ArtifactRef(store_id='store', key='e' * 64, digest='e' * 64, size_bytes=1, media_type='application/json'), 'producer-stage', 'p')
    elif fault == 'changed_stage': coordinates[producer_id] = (ref, 'other-stage', 'p')
    elif fault == 'unconfirmed': prior.clear()
    sent = []
    execution = NS(_works={}, _action=NS(action_id='action'),
        _restore_image=NS(completed_work=prior), _completed_frontier_coordinates=coordinates,
        _physical=NS(plan_revision=1, stages=(NS(stage_id='producer-stage', partitions=('p',)),),
            exchanges=(NS(mode='memory_incremental', routing='forward',
                producer_partitions=('p',), consumer_partitions=('c',)),)),
        _endpoints={'receiver-allocation': NS(send_checkpoint_frontier=sent.append)})
    round = NS(chunk=False, execution=execution, completion_frontiers={producer_id: ref},
        registrations={'consumer': NS(capture_id='capture')},
        cut=NS(cut_id='cut', work_specs={'consumer': NS(partition_id='c')},
            work_assignments={'consumer': ('receiver-allocation', 'boot', 2)}))
    if fault is not None:
        with pytest.raises(DataflowError, match='Completed frontier'):
            CaptureRound._forward(round, 'consumer', producer_id)
        assert sent == []
    else:
        CaptureRound._forward(round, 'consumer', producer_id)
        assert sent[0]['completion_ref'] == artifact_reference_fields(ref)
        assert execution._works == {}
