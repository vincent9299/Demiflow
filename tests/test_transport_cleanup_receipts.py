"""Late real consumer receipts do not notify a producer whose transport closed."""
import gc

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_terminal_subscription_lifetime import Terminal, _bounds, _record


def _late_consumer_receipts(monkeypatch, *, proof):
    terminal = Terminal(_bounds())
    pending = []
    acknowledge = terminal.exchange.acknowledge
    monkeypatch.setattr(terminal.exchange, 'acknowledge',
                        lambda *args, **kwargs: pending.append((args, kwargs)))
    closed = [False]
    terminal.producer.transport_cleanup_confirmed = lambda: closed[0] and proof
    def send(command):
        if closed[0]:
            raise DataflowError('FENCED', 'business command before thread activation')
        terminal.commands.append(command)
    terminal.producer.send_business = send
    try:
        key = terminal.deliver('original', [_record(0, {'id': 0})], native=False)
        rows = terminal.subscription.read(max_records=1, deadline_ms=500)
        assert len(rows) == 1
        rows = ()
        gc.collect()
        terminal.subscription.close()
        assert pending and pending[-1][1]['released'] is True
        # Real reads and reader closure happened; only their controller-facing
        # notifications were delayed. Close the actual producer transport.
        terminal.sender.close(cancelled=True)
        closed[0] = True
        monkeypatch.setattr(terminal.exchange, 'acknowledge', acknowledge)
        if proof:
            for args, kwargs in pending:
                acknowledge(*args, **kwargs)
        else:
            with pytest.raises(DataflowError, match='business command before thread activation'):
                for args, kwargs in pending:
                    acknowledge(*args, **kwargs)
        assert not terminal.commands
        assert terminal.exchange._inflight[key].consumed_rows == 1
        # A closed transport is not a durable ACK or a fabricated body-release
        # receipt. Keep the exact outstanding delivery until its real authority.
        assert not terminal.exchange.can_cut()
    finally:
        terminal.subscription.close()
        terminal.sender.close(cancelled=True)


def test_late_consumer_receipts_preserve_ownership_after_producer_cleanup(monkeypatch):
    _late_consumer_receipts(monkeypatch, proof=True)


def test_absent_cleanup_proof_cannot_hide_failed_original_notification(monkeypatch):
    _late_consumer_receipts(monkeypatch, proof=False)
