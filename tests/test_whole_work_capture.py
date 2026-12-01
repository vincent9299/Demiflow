"""Live WorkerGraphRunner whole completion at its original business frontier."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution

from dataclasses import asdict
import json

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import ArtifactRef, WORK_COMPLETION_MEDIA
from demiflow.execution.contracts.dataflow_codec import decode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.exchange.dataflow_channels import CHANNEL_COMPLETION_MEDIA, read_completion_frontiers
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.storage.state_artifacts import StateArtifacts
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner


def plus_one(row):
    return {'result': row['input'] + 1}


def test_live_runner_holds_a_single_natural_completion(tmp_path, monkeypatch):
    original = WorkerGraphRunner.step
    retained = {}
    denied = set()
    physical_ports = set()

    def capture(self, **options):
        result = original(self, **options)
        reason = self._drained_reason
        if reason is None or self.partition in retained:
            return result
        outputs = self._emitted_eoi.copy()
        with self._condition:
            if not self._whole_drained():
                return result
            if outputs and 'missing-eoi' not in denied:
                self._emitted_eoi.clear()
                try:
                    with pytest.raises(DataflowError, match='missing original output EOI'):
                        self.capture_work_completion(reason=reason)
                finally:
                    self._emitted_eoi.update(outputs)
                denied.add('missing-eoi')
            if 'outstanding' not in denied:
                self._active_finishes['unconfirmed'] = iter(())
                try:
                    with pytest.raises(DataflowError, match='still owns active'):
                        self.capture_work_completion(reason=reason)
                finally:
                    del self._active_finishes['unconfirmed']
                denied.add('outstanding')

        try:
            ref = self.capture_work_completion(reason=reason)
        except DataflowError as exc:
            if exc.code == 'CAPACITY_PENDING':
                return result
            raise
        assert self.capture_work_completion(reason=reason) == ref
        raw = b''.join(self.services.store.read(ref, max_bytes=ref.size_bytes))
        work = decode_wire(raw, type_name='WorkCompletion', bounds=self.bounds)
        assert ref.media_type == WORK_COMPLETION_MEDIA and not work.operator_states
        assert {'cut_id', 'commit_id'}.isdisjoint(json.loads(raw)['payload'])
        assert not self.e._cancel_event.is_set()
        expected_owner = identity(['work-completion-owner-v1', work.run_id, work.action_id,
                                   work.allocation_id, work.boot_id, work.work_id, work.assignment_epoch])
        assert self._completion_owner == expected_owner
        with run.journal._connection() as db:
            assert db.execute('SELECT status FROM runtime_artifact_closures WHERE owner=?',
                              (expected_owner,)).fetchone() == ('complete',)
            assert db.execute('SELECT 1 FROM runtime_artifact_closure_members WHERE owner=? AND digest=?',
                              (expected_owner, ref.digest)).fetchone() == (1,)
        channels = read_completion_frontiers(work, physical=self.e._physical,
                                            store=self.services.store, bounds=self.e._physical.bounds)
        for name, channel in channels.items():
            if channel['emitted_eoi']:
                physical_ports.add('emitted-output')
            if channel['channel_state']['eoi']:
                physical_ports.add('received-input')
            ref_value = ArtifactRef(**dict(work.channels[name]['state_ref']))
            assert ref_value.media_type == CHANNEL_COMPLETION_MEDIA
        retained[self.partition] = (ref, work, expected_owner)
        return result

    monkeypatch.setattr(WorkerGraphRunner, 'step', capture)
    with RunContext.start(tmp_path / 'run') as run, _local_execution(workers=8, partitions=1, worker_mode='thread'):
        rows = data.from_items([{'input': 1}, {'input': 2}]).repartition(1).map(plus_one).take_all(
            max_rows=16, max_bytes=65536)
        assert rows == [{'result': 2}, {'result': 3}]
        assert denied == {'missing-eoi', 'outstanding'}
        assert physical_ports == {'emitted-output', 'received-input'}
        assert any(work.sources and all(cursor.end_of_input for cursor in work.sources)
                   for _, work, _ in retained.values())
        assert any(work.sinks for _, work, _ in retained.values())
        commitment = run.journal.execution_commits('action-1')[-1]
        assert commitment['status'] == 'acked'
        saved = StateArtifacts(run).read(commitment['prepared']['state']['dataflow-cut-v3'])['image']['payload']
        with run.journal._connection() as db:
            for ref, work, owner in retained.values():
                assert db.execute('SELECT status FROM runtime_artifact_closures WHERE owner=?',
                                  (owner,)).fetchone() == ('released',)
                assert db.execute('SELECT count(*) FROM runtime_artifact_closure_members WHERE owner=?',
                                  (owner,)).fetchone() == (0,)
                assert saved['completed_work'][work.work_id] == asdict(ref)
                assert asdict(ref) in saved['material_roots']


def test_legacy_consumption_preserves_empty_frontier_and_rejects_missing_channels():
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    assert runner._restore_consumed_deliveries([]) == {}
    with pytest.raises(DataflowError, match='lacks its original channels') as refused:
        runner._restore_consumed_deliveries([identity('old consumed delivery')])
    assert refused.value.code == 'INCOMPATIBLE_HISTORY'
