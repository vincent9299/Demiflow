"""Public physical holdings, full native parents, query pins and actual exit."""
import gc
from dataclasses import replace
import numpy as np
import pytest

from demiflow.execution.contracts.dataflow import describe_buffer_block
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.dataflow_transport import read_peer
from test_d11_transports import bounds, pair, record


@pytest.mark.parametrize('released', ['codec_pin', 'query'])
def test_finalizer_never_waits_for_peer_accounting_lock_and_keeps_pending_charge(bounds, monkeypatch, released):
    import threading
    from functools import partial
    from types import MappingProxyType
    from demiflow.execution.exchange import native_holdings
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    meter = FrameWorkspace(bounds.max_resident_bytes, lambda _: None)
    finalizing, peer_locked = threading.Event(), threading.Event()
    acquired, errors = [], []
    if released == 'codec_pin':
        original = native_holdings._SnapshotPin._release
        def observe(*args):
            if meter._lock._is_owned():
                finalizing.set()
            return original(*args)
        monkeypatch.setattr(native_holdings._SnapshotPin, '_release', staticmethod(observe))
    else:
        original = native_holdings._release_query
        def observe(*args):
            if meter._lock._is_owned():
                finalizing.set()
            return original(*args)
        monkeypatch.setattr(native_holdings, '_release_query', observe)
    a, b = pair(bounds, shared=True)
    a.bind_native_accounting(partial(meter.account_native, bounds=bounds), bounds=bounds)
    row = record({'array': np.arange(1024)})
    locator = a.put((row,), format='records', row_count=1, encoded_bytes=row.encoded_bytes,
        carriers=('local_channel',), deadline_ms=500)
    def provider_account():
        try:
            with a._lock:
                peer_locked.set()
                assert finalizing.wait(3)
                # Same peer -> meter direction as the real synchronous
                # accounting callback. A timeout lets the old broken version
                # unwind and fail deterministically without leaking threads.
                accepted = meter._lock.acquire(timeout=2)
                acquired.append(accepted)
                if accepted:
                    meter._lock.release()
        except BaseException as error:
            errors.append(error)
    thread = threading.Thread(target=provider_account)
    try:
        with meter.business_scope() if released == 'codec_pin' else meter._lock:
            snapshot = a.native_holdings(bounds=bounds)
            if released == 'codec_pin':
                facts = snapshot.holdings[0][1]
                body = facts.backing_bytes + facts.layout_bytes
                meter.claim('business', body + 4096,
                    native_basis=(MappingProxyType(dict(facts=facts, included_bytes=body)),))
                assert not a.try_release(locator['key'])
                del facts, snapshot
            thread.start()
            assert peer_locked.wait(3)
            if released == 'query':
                del snapshot
        thread.join(3)
        assert not thread.is_alive() and not errors and acquired == [True]
        assert not a._native_releases.empty()
        assert (a._snapshot_bytes if released == 'codec_pin' else a._query_bytes) > 0
        assert meter._native.body_bytes >= 8192
        assert a.try_release(locator['key'])
        assert a._native_releases.empty()
        assert a._snapshot_bytes == a._query_bytes == 0
        assert meter._native.body_bytes == 0
    finally:
        finalizing.set()
        if thread.ident is not None:
            thread.join(3)
        a.close(cancelled=True)
        b.close(cancelled=True)


@pytest.mark.parametrize('shared_parent', [False, True])
def test_same_owner_does_not_alias_distinct_original_buffer_blocks(bounds, shared_parent):
    from demiflow.execution.contracts.dataflow import restore_buffer_block
    from demiflow.execution.contracts.buffer_layout import retained_buffer_bytes
    owner = object()
    originals = [describe_buffer_block((record({'array': np.arange(128)}),), bounds=bounds)]
    originals.append(originals[0] if shared_parent else
        describe_buffer_block((record({'array': np.arange(128) + 10}),), bounds=bounds))
    rows = tuple(restore_buffer_block(block.layout, block.buffers, owner=owner, bounds=bounds)[0]
                 for block in originals)
    assert rows[0].inline.block is not rows[1].inline.block
    assert rows[0].inline.block.owner is rows[1].inline.block.owner
    combined = describe_buffer_block(rows, bounds=bounds)
    assert combined.resident_bytes == retained_buffer_bytes(
        tuple(view for block in originals for view in block.buffers))
    assert combined.resident_bytes == originals[0].resident_bytes * (1 if shared_parent else 2)


def test_snapshot_pins_full_parent_until_last_actual_borrow_exits(bounds):
    a, b = pair(bounds, shared=True)
    parent = np.arange(4096)
    parent.flags.writeable = False
    row = record({'array': parent[4000:4002]})
    template = describe_buffer_block((row,), bounds=bounds)
    native = replace(template, buffers=(memoryview(parent).cast('B')[32000:32016],),
        owner=parent, resident_bytes=parent.nbytes)
    wakes, released = [], []
    b.set_wakeup(lambda: wakes.append(True))
    locator = a.put(native, format='buffer_views', row_count=1, encoded_bytes=row.encoded_bytes,
        carriers=('local_channel',), deadline_ms=500)
    borrowed = read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b,
        deadline_ms=500, on_released=lambda: released.append(True))
    first = b.native_holdings(bounds=bounds)
    second = b.native_holdings(bounds=bounds)
    assert first == second and first.revision > 0 and len(first.holdings) == 1
    facts = first.holdings[0][1]
    assert facts.backing_bytes >= 4096 * 8 and facts.parent_spans and facts.layout_bytes > 0
    capture = borrowed.retain()
    assert b.native_holdings(bounds=bounds).revision > first.revision
    borrowed.close(); capture.close(); gc.collect()
    assert b.drain_releases() == 0 and not released and wakes
    del facts, first, second
    gc.collect()
    assert b.drain_releases() == 1 and released == [True]
    assert not b.native_holdings(bounds=bounds).holdings
    a.release(locator['key']); b.close(); a.close()


def test_published_query_prevents_early_close_and_respects_original_limits(bounds):
    a, b = pair(bounds, shared=True)
    row = record({'array': np.arange(1024)})
    locator = a.put((row,), format='records', row_count=1, encoded_bytes=row.encoded_bytes,
        carriers=('local_channel',), deadline_ms=500)
    first = a.native_holdings(bounds=bounds)
    assert first.holdings and not a.try_release(locator['key'])
    with pytest.raises(DataflowError): a.close(cancelled=True)
    with pytest.raises(DataflowError): a.native_holdings(bounds=replace(bounds, max_resident_bytes=1))
    with pytest.raises(DataflowError): a.native_holdings(bounds=replace(bounds, max_resident_bytes=bounds.max_resident_bytes+1))
    revision = first.revision
    del first
    gc.collect()
    with pytest.raises(DataflowError,match='physical release pump'):
        a.native_holdings(bounds=bounds)
    assert a.try_release(locator['key'])
    final = a.native_holdings(bounds=bounds)
    assert not final.holdings and final.revision > revision
    a.close(); b.close()


def test_actual_frame_workspace_retires_short_query_pin_before_last_owner_exit(bounds):
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    a,b=pair(bounds,shared=True)
    workspace=FrameWorkspace(bounds.max_resident_bytes,lambda _:None)
    workspace.register_native_owner('original-peer',bounds=bounds)
    b.bind_native_accounting(lambda owner,snapshot: workspace.update_native_holdings('original-peer',snapshot),bounds=bounds)
    row=record({'array':np.arange(1024)})
    locator=a.put((row,),format='records',row_count=1,encoded_bytes=row.encoded_bytes,
        carriers=('local_channel',),deadline_ms=500)
    borrowed=read_peer(locator,bounds=bounds,receiver=b.endpoint,transport=b,deadline_ms=500,on_released=lambda:None)
    try:
        workspace.update_native_holdings('original-peer',b.native_holdings(bounds=bounds))
        workspace.update_native_holdings('original-peer',b.native_holdings(bounds=bounds))
        borrowed.close();gc.collect()
        exited = b.drain_releases()
        if exited:
            # The public DTO itself has ordinary query cost until it exits.
            # The original callback/pump reports the actual empty projection.
            workspace.retire_native_owner('original-peer')
    finally:
        borrowed.close()
        del workspace
        gc.collect(); b.drain_releases(); a.release(locator['key']);b.close();a.close()
    assert exited == 1, 'FrameWorkspace retained the short query pin after its merge'


@pytest.mark.parametrize('mixed', [False, True])
def test_bound_account_observes_additions_before_exposure_and_real_last_exit(bounds, mixed):
    from functools import partial
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    a,b=pair(bounds,shared=True)
    meter=FrameWorkspace(bounds.max_resident_bytes,lambda _:None)
    account=partial(meter.account_native,bounds=bounds)
    a.bind_native_accounting(account,bounds=bounds)
    b.bind_native_accounting(account,bounds=bounds)
    empty=meter.native_bytes
    value = {'array': np.arange(1024)}
    if mixed:
        value['typed'] = (b'original bytes', frozenset({1, 2}))
    row = record(value)
    if mixed:
        assert describe_buffer_block((row,), bounds=bounds) is None
    locator=a.put((row,),format='records',row_count=1,encoded_bytes=row.encoded_bytes,
        carriers=('local_channel',),deadline_ms=500)
    published=meter.native_bytes
    assert published>empty
    root=read_peer(locator,bounds=bounds,receiver=b.endpoint,transport=b,deadline_ms=500,on_released=lambda:None)
    assert meter.native_bytes>published
    capture=root.retain();root.close();gc.collect()
    assert b.drain_releases()==0 and meter.native_bytes>published
    capture.close();gc.collect()
    assert b.drain_releases()==1
    a.drain_releases()  # Producer wake reports its physically released reader.
    assert meter.native_bytes==published
    a.release(locator['key'])
    assert meter.native_bytes==empty
    a.close();b.close()


def test_account_refusal_never_exposes_body_and_failed_removal_retries(bounds):
    # Contract seam for a failed 09 callback. The real PeerBuffers keeps its
    # original pending resources until physical cleanup, then retries removal.
    a,b=pair(bounds,shared=True)
    rejected, observed = [True], []
    def account(owner,snapshot):
        if snapshot.holdings and rejected[0]:
            raise DataflowError('CAPACITY_PENDING','original frame admission refused')
        observed.append((snapshot.revision,len(snapshot.holdings)))
    a.bind_native_accounting(account,bounds=bounds)
    row=record({'array':np.arange(1024)})
    with pytest.raises(DataflowError,match='admission refused'):
        a.put((row,),format='records',row_count=1,encoded_bytes=row.encoded_bytes,
            carriers=('local_channel',),deadline_ms=500)
    gc.collect()
    assert not observed[-1][1]
    # Cancellation performs the actual cleanup of a refused, unexposed put.
    a.close(cancelled=True);b.close()

    a,b=pair(bounds,shared=True)
    refused=[False];updates=[]
    def retry_account(owner,snapshot):
        if refused[0] and not snapshot.holdings:
            raise DataflowError('CAPACITY_PENDING','removal notification lost')
        updates.append((snapshot.revision,len(snapshot.holdings)))
    a.bind_native_accounting(retry_account,bounds=bounds)
    locator=a.put((row,),format='records',row_count=1,encoded_bytes=row.encoded_bytes,
        carriers=('local_channel',),deadline_ms=500)
    refused[0]=True
    with pytest.raises(DataflowError,match='notification lost'):
        a.release(locator['key'])
    # Q3 now admits the new query shell too: a refused account cannot
    # expose that new holding even after the actual body has been released.
    assert a.retained_bytes == 0
    with pytest.raises(DataflowError,match='notification lost'):
        a.native_holdings(bounds=bounds)
    refused[0]=False
    assert not a.native_holdings(bounds=bounds).holdings
    a.release(locator['key'])
    assert updates[-1][1]==0 and updates[-1][0]>updates[-2][0]
    a.close();b.close()


def test_output_seal_pins_generation_and_failed_account_retry(bounds):
    a,b=pair(bounds,shared=True)
    refuse=[False]
    def account(owner,snapshot):
        if refuse[0]:raise DataflowError('CAPACITY_PENDING','seal accounting retry')
    a.bind_native_accounting(account,bounds=bounds)
    output=a.allocate_output(128,deadline_ms=500)
    output.buffer[:]=bytes(128)
    snapshot=a.native_holdings(bounds=bounds)
    old_name=snapshot.holdings[0][0]
    layout=dict(schema='demiflow.buffer_layout.v1',records=[dict(value_index=1)],
        values=[dict(kind='bytes',buffer_index=0,offset=0,length=128),
                dict(kind='mapping',fields=[['payload',0]])],buffers=[dict(length=128,alignment=1)])
    with pytest.raises(DataflowError,match='query pins'):output.seal(layout)
    del snapshot;gc.collect()
    refuse[0]=True
    with pytest.raises(DataflowError,match='seal accounting retry'):output.seal(layout)
    refuse[0]=False
    body=output.seal(layout)
    assert body.buffers[0].readonly and bytes(body.buffers[0])==bytes(128)
    snapshot=a.native_holdings(bounds=bounds)
    assert snapshot.holdings[0][0]!=old_name
    del snapshot,body;gc.collect()
    output.close();a.close();b.close()


def test_real_frame_workspace_one_byte_short_rejects_before_publication(bounds):
    from functools import partial
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    row=record({'array':np.arange(1024)})
    a,b=pair(bounds,shared=True);observed=[]
    meter=FrameWorkspace(bounds.max_resident_bytes,lambda _:None)
    def account(owner,snapshot):
        meter.account_native(owner,snapshot,bounds=bounds)
        if snapshot.holdings:
            _,facts=snapshot.holdings[0]
            assert len(snapshot.holdings)==len(facts.parent_spans)==1
            # Real09's one-owner delta: owner/hold/block shells, span index
            # and proposal workspace, plus this same-instant11 residual.
            observed.append(facts.body_charge+facts.layout_bytes+snapshot.non_native_retained_bytes
                +3*512+256+256+3*128)
    a.bind_native_accounting(account,bounds=bounds)
    def publish(peer):
        return peer.put((row,),format='records',row_count=1,encoded_bytes=row.encoded_bytes,
            carriers=('local_channel',),deadline_ms=500)
    locator=publish(a);required=max(observed)
    a.release(locator['key']);a.close();b.close()
    assert required<bounds.max_resident_bytes
    for maximum in (required,required-1):
        a,b=pair(bounds,shared=True)
        meter=FrameWorkspace(maximum,lambda _:None)
        a.bind_native_accounting(partial(meter.account_native,bounds=bounds),bounds=bounds)
        before=meter.native_bytes
        try:
            if maximum==required:
                locator=publish(a)
                assert meter.native_bytes>before
                a.release(locator['key'])
            else:
                with pytest.raises(DataflowError,match='Native holding awaits'):publish(a)
            gc.collect();a.drain_releases()
            assert meter.native_bytes==before
        finally:
            a.close(cancelled=True);b.close()


def test_new_borrow_keeps_closing_native_charge_until_actual_cleanup_exits(bounds):
    import threading
    a, b = pair(bounds, shared=True)
    row = record({'array': np.arange(1024)})
    first = a.put((row,), format='records', row_count=1, encoded_bytes=row.encoded_bytes,
        carriers=('local_channel',), deadline_ms=500)
    usage = []
    b.bind_native_accounting(lambda owner, snapshot: usage.append(snapshot.non_native_retained_bytes),
        bounds=bounds)
    borrow = read_peer(first, bounds=bounds, receiver=b.endpoint, transport=b,
        deadline_ms=500, on_released=lambda: None)
    entry, = b._borrows.values()
    original = entry.cleanup
    entered, proceed = threading.Event(), threading.Event()
    failures = []
    first_close = [True]
    def cleanup():
        if first_close[0]:
            first_close[0] = False
            entered.set()
            assert proceed.wait(3)
            raise OSError('physical cleanup remains owned')
        original()
    entry.cleanup = cleanup
    borrow.close(); gc.collect()
    def drain():
        try:
            b.drain_releases()
        except OSError as error:
            failures.append(error)
    thread = threading.Thread(target=drain)
    thread.start()
    assert entered.wait(1)
    try:
        charge = entry.cleanup_resident_bytes
        assert charge > 0 and entry.draining
        with pytest.raises(DataflowError, match='physical cleanup'):
            b.native_holdings(bounds=bounds)
        before = set(b._buffers)
        with pytest.raises(DataflowError) as pending:
            b.put((row,), format='records', row_count=1, encoded_bytes=row.encoded_bytes,
                carriers=('local_channel',), deadline_ms=500)
        assert pending.value.retryable and pending.value.context['transport_publication_pending']
        assert set(b._buffers) == before
        second = a.put((row,), format='records', row_count=1, encoded_bytes=row.encoded_bytes,
            carriers=('local_channel',), deadline_ms=500)
        extra = read_peer(second, bounds=bounds, receiver=b.endpoint, transport=b,
            deadline_ms=500, on_released=lambda: None)
        assert usage[-1] >= charge  # Admission retains the original closing bytes.
    finally:
        proceed.set(); thread.join(3)
    assert not thread.is_alive() and len(failures) == 1
    assert not entry.closed and entry.cleanup_resident_bytes == charge
    with pytest.raises(DataflowError, match='physical cleanup'):
        b.native_holdings(bounds=bounds)
    extra.close(); gc.collect()
    b.drain_releases()
    assert entry.closed and entry.cleanup_resident_bytes == 0 and not b._borrows
    a.release(first['key']); a.release(second['key'])
    a.close(); b.close()


def test_last_borrowed_view_never_waits_for_peer_during_codec_cleanup(bounds):
    import threading

    sender, receiver = pair(bounds, shared=True)
    row = record({'array': np.arange(1024)})
    locator = sender.put((row,), format='records', row_count=1, encoded_bytes=row.encoded_bytes,
                         carriers=('local_channel',), deadline_ms=500)
    acks = []
    root = read_peer(locator, bounds=bounds, receiver=receiver.endpoint, transport=receiver,
                     deadline_ms=500, on_released=lambda: acks.append(1))
    # A codec can keep the final native child after its borrow root closes.
    child = [root.body[0].inline['array'][1:]]
    root.close()
    finished = threading.Event()

    def drop():
        child.clear()
        finished.set()

    worker = threading.Thread(target=drop)
    try:
        with receiver._lock:
            worker.start()
            assert finished.wait(3)
            assert not receiver._native_releases.empty()
            assert not acks
        worker.join(3)
        assert receiver.drain_releases() == 1 and acks == [1]
        assert receiver.drain_releases() == 0
        assert sender.try_release(locator['key'])
    finally:
        worker.join(3)
        receiver.close(cancelled=True)
        sender.close(cancelled=True)
