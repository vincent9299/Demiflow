"""Second-round M13 contract tests with explicitly scoped upstream doubles.

M03-X-dynamic-gap-installation uses the agreed 16 range-bound public key.
M03-X05-memory-retirement uses 12's public prepare/verify output contract.
These tests exercise real 13 production code; they are NOT real integration.
"""
from copy import deepcopy
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow import DrainedDomainOutput, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity


@pytest.fixture
def range_key(monkeypatch):
    from demiflow.execution.contracts import local_boundary as contract
    def key(cut_key, *, start_range, **coordinates):
        from test_runtime_v3_x import make_bounds
        canonical = contract.decode_checkpoint_coverage(start_range, bounds=make_bounds())
        assert set(coordinates) == {'plan_revision','stage_id','partition_id','edge_id',
            'producer_partition','target_partition','route_epoch','downstream_boundary',
            'work_id','allocation_id','boot_id','assignment_epoch'}
        return identity(['test-contract-range-key-v2',cut_key,coordinates,thaw_json(canonical)])
    monkeypatch.setattr(contract, 'checkpoint_gap_capture_key', key)


def test_saved_adopted_retries_and_closed_membership_use_original_contract(range_key, monkeypatch):
    from test_module_13_input_gap_contracts import test_saved_fragment_holds_before_return_adoption_and_exact_closure
    test_saved_fragment_holds_before_return_adoption_and_exact_closure(monkeypatch)


@pytest.mark.parametrize('fault', ['birth','native','bytes','hold','scope','controller'])
def test_gap_error_keeps_original_material_and_no_adoption(range_key, monkeypatch, fault):
    from test_module_13_input_gap_contracts import test_gap_failures_never_grant_adoption
    test_gap_failures_never_grant_adoption(monkeypatch, fault)


def test_gap_waits_for_full_fixed_coverage_and_original_deadline(range_key, monkeypatch):
    from test_module_13_input_gap_contracts import gap_fixture, adopted_event, saver_set
    owner,pending,works,boundary,binding,capture,saved,holds,_ = gap_fixture(monkeypatch)
    stream = boundary['gaps'][0]['stream']
    producer = pending.captured_events.pop(works['p'].work_id)
    with pytest.raises(DataflowError,match='every original producer'):
        owner.required_gap_coverage(pending.request.cut_id, work_id=works['c'].work_id, stream=stream)
    pending.captured_events[works['p'].work_id] = producer
    required = owner.required_gap_coverage(pending.request.cut_id,work_id=works['c'].work_id,stream=stream)
    assert required == saved.payload['gap']['coverage']
    command = owner.contribute_gap_saved(saved)
    owner.observe_gap_adopted(adopted_event(owner,command))
    owner._action.context.deadline = 0
    with pytest.raises(DataflowError,match='DEADLINE_EXCEEDED'):
        owner.seal_gap_savers(pending.request.cut_id,work_id=works['c'].work_id,saver_sets=[saver_set(command)])
    assert capture.capture_id in pending.gap_saved and capture.capture_id in pending.gap_adopted
    assert not pending.gap_saver_sets and holds


def test_two_disjoint_savers_cannot_seal_until_both_actual_adoptions(range_key,monkeypatch):
    from test_module_13_input_gap_contracts import gap_fixture, adopted_event, saver_set
    owner,pending,works,boundary,binding,first,saved,holds,_ = gap_fixture(monkeypatch,producer_rows=3)
    command = owner.contribute_gap_saved(saved)
    owner.observe_gap_adopted(adopted_event(owner,command))
    first_set = saver_set(command)
    with pytest.raises(DataflowError,match='do not yet cover'):
        owner.seal_gap_savers(pending.request.cut_id,work_id=works['c'].work_id,saver_sets=[first_set])
    second_gap = thaw_json(saved.payload['gap'])
    second_gap['coverage']['blocks'][0]['rows'] = [[2,3]]
    second_gap['recovery']['materials'][0]['block_row_start'] = 2
    next_binding = dict(binding,start_range=second_gap['coverage'])
    work = works['c']
    second = owner._register_material_capture(pending,(work.stage_id,work.partition_id),{work.work_id:work},
        {work.work_id:('later-allocation','later-boot',4)},next_binding)
    assert first.capture_id != second.capture_id
    late = replace(saved,operation_id=identity('second-saved'),payload=dict(thaw_json(saved.payload),
        capture_id=second.capture_id,gap=second_gap))
    second_command = owner.contribute_gap_saved(late)
    full = dict(first_set,members=sorted([*first_set['members'],*saver_set(second_command)['members']],
                                       key=lambda m:m['capture_id']))
    with pytest.raises(DataflowError,match='has not saved and been adopted'):
        owner.seal_gap_savers(pending.request.cut_id,work_id=work.work_id,saver_sets=[full])
    owner.observe_gap_adopted(adopted_event(owner,second_command))
    sealed = owner.seal_gap_savers(pending.request.cut_id,work_id=work.work_id,saver_sets=[full])
    assert len(sealed[0]['members']) == 2 and len(holds) == 2
    assert owner.seal_gap_savers(pending.request.cut_id,work_id=work.work_id,saver_sets=[full]) == sealed
    assert owner.contribute_gap_saved(saved) == command
    assert owner.contribute_gap_saved(late) == second_command


def test_completed_producer_uses_original_completion_without_recapture(range_key,monkeypatch):
    from demiflow.execution.contracts.dataflow import CutContribution,WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.dataflow_codec import encode_wire,compute_participant_id
    from demiflow.execution.exchange import local_capture
    from test_module_13_input_gap_contracts import gap_fixture
    from test_work_completion_contract import completion
    from test_d14_boundary_proof import fixture
    owner,pending,works,boundary,binding,capture,saved,holds,_ = gap_fixture(monkeypatch)
    work = works['p']; event = pending.captured_events.pop(work.work_id)
    value = completion(action_id=owner._action.action_id,plan_id=owner._physical.plan_id,
        plan_revision=owner._physical.plan_revision,stage_id=work.stage_id,partition_id=work.partition_id,
        work_id=work.work_id,participant_id=compute_participant_id(work.stage_id,work.partition_id),
        allocation_id=event.allocation_id,boot_id=event.boot_id,assignment_epoch=event.assignment_epoch)
    raw = encode_wire(value,type_name='WorkCompletion',bounds=owner._physical.bounds)
    ref = owner._store.put(iter((raw,)),max_bytes=len(raw),media_type=WORK_COMPLETION_MEDIA)
    contribution = CutContribution(pending.request.cut_id,value.participant_id,value.boot_id,(),{},{},(),(),{},False,
        schema='demiflow.dataflow_cut_contribution.v4',work_id=work.work_id,allocation_id=value.allocation_id,
        assignment_epoch=value.assignment_epoch,completion_ref=ref)
    pending.contributions[value.participant_id] = contribution
    def original_boundary(actual,**kw):
        assert actual is contribution and kw['completion'] == value and kw['work'] == work
        return dict(inputs=[],pending_inputs=[],outputs=event.payload['output_frontier']['outputs']),identity('original-completed-boundary')
    monkeypatch.setattr(local_capture,'read_saved_boundary',original_boundary)
    monkeypatch.setattr(type(owner),'_boundary_graph',lambda self,**kw:fixture()[2])
    assert owner.required_gap_coverage(pending.request.cut_id,work_id=works['c'].work_id,
        stream=boundary['gaps'][0]['stream']) == saved.payload['gap']['coverage']


def test_mixed_retired_and_partial_prefix_save_and_cold_contract(monkeypatch, tmp_path):
    from demiflow.execution.outputs.terminals import TerminalSubscription
    from demiflow.execution.outputs import drained_validation
    from demiflow.execution.contracts.terminal_prefix import freeze_terminal_prefix
    from demiflow.execution.contracts import dataflow_codec as codec
    from demiflow.execution.contracts.control_memory import owned_control_memory
    from test_module_13_memory_retirement import test_two_retired_w1_members_and_partial_third_keep_one_original_prefix
    prepared = {}
    encoded = {}
    original_encode, original_decode = codec.encode_wire, codec.decode_wire
    def encode(value, *, type_name=None, bounds, **kw):
        raw = original_encode(value,type_name=type_name,bounds=bounds,**kw)
        if type_name == 'DrainedDomainOutput':
            encoded[raw] = value
        return raw
    def decode(raw, *, type_name=None, bounds, **kw):
        if type_name != 'DrainedDomainOutput':
            return original_decode(raw,type_name=type_name,bounds=bounds,**kw)
        # 16's current generic decoder charges 1.39 MiB for this original
        # 1 MiB case. This public codec contract double returns the exact
        # immutable DTO for registered bytes and checks the same original cap.
        if raw not in encoded:
            raise DataflowError('CORRUPT_ARTIFACT','Unknown original contract-test bytes')
        value = encoded[raw]
        owned_control_memory((raw,value),maximum=bounds.max_resident_bytes,unique=True)
        return replace(value)
    def prepare(self, *, domain_id, sink_id, start_cursors, end_cursors, completion, cut_id,
                confirmed_work=None, terminal_prefix=None):
        prefix = freeze_terminal_prefix(terminal_prefix,bounds=self._bounds)
        assert prefix['schema'] == 'demiflow.terminal_prefix.v2'
        assert (cut_id,domain_id,sink_id) == (prefix['cut_id'],prefix['domain_id'],prefix['sink_id'])
        assert completion == 'terminal_satisfied' and not confirmed_work
        assert [(r['start'],r['end'],r['total_rows']) for r in prefix['ranges']] == [(0,2,2),(0,2,2),(0,1,2)]
        ref = next(iter(prefix['ranges']))['data_ref']
        from demiflow.execution.contracts.dataflow import ArtifactRef
        output = DrainedDomainOutput('demiflow.drained_domain_output.v2',cut_id,domain_id,sink_id,
            start_cursors,end_cursors,ArtifactRef(**ref),5,1,'terminal_satisfied',terminal_prefix=prefix)
        prepared[cut_id] = output
        return output
    def verify(output, facts, *, confirmed_work, store, bounds, action_id, terminal_prefix):
        assert output == prepared[output.cut_id] and output.terminal_prefix == terminal_prefix
        assert action_id == terminal_prefix['action_id'] and not confirmed_work
        assert tuple(w.work_id for w,_ in facts) == tuple(r['work_id'] for r in terminal_prefix['ranges'])
        assert [ref.digest for _,ref in facts] == [r['data_ref']['digest'] for r in terminal_prefix['ranges']]
        return frozenset(w.work_id for w,_ in facts)
    monkeypatch.setattr(TerminalSubscription,'prepare_drained_output',prepare)
    monkeypatch.setattr(drained_validation,'verify',verify)
    monkeypatch.setattr(codec,'encode_wire',encode)
    monkeypatch.setattr(codec,'decode_wire',decode)
    test_two_retired_w1_members_and_partial_third_keep_one_original_prefix(tmp_path,monkeypatch)
