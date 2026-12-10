"""Retire actual capture-event workspace before building successor controls."""
from types import SimpleNamespace as NS
from demiflow.execution.action_driver.checkpoint_capture import CaptureRound


def test_observation_queues_original_frontiers_for_later_control_turn():
    round = CaptureRound.__new__(CaptureRound)
    round.parked_frontiers = {}
    round.unstarted_frontiers = {}
    calls, held = [], []
    round.chunk = False
    round.cut = NS(cut_id='original-cut')
    round.registrations = {'producer': NS(capture_id='original-capture')}
    round.captured = {'consumer': 'consumer-frontier'}
    round.completion_frontiers = {}
    round.boundary_digests, round.input_boundaries = {}, {}
    round.gaps = NS(observe=lambda event:False, waiting=set(), _hold=held.append)
    facts = dict(output_frontier='producer-frontier', boundary_digest='original-boundary')
    round.execution = NS(_checkpoint=NS(observe_captured=lambda event:facts),
        _seal_captured_source_window=lambda event,value: calls.append((event,value)))
    round._forward = lambda *pair: (_ for _ in ()).throw(AssertionError('forward inside event handler'))
    event = NS(kind='checkpoint_captured', work_id='producer',
        payload=dict(cut_id='original-cut',capture_id='original-capture'))
    round.observe(event)
    assert round.captured['producer'] is facts['output_frontier']
    assert calls == [(event,facts)]
    assert round.gaps.waiting == {('producer','consumer'),('consumer','producer')}
    assert set(held) == round.gaps.waiting
    round.observe(event)  # Same original event does not multiply wakeups.
    assert len(held) == 2 and len(calls) == 2
