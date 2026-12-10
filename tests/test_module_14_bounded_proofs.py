"""Original binary bytes share recovery's remaining budget and absolute cutoff."""
from dataclasses import replace
import hashlib
import os
from pathlib import Path
from types import SimpleNamespace
import time

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.storage import artifact_proof as proof
from test_runtime_v3_c import make


def artifact(tmp_path):
    raw = b'\x80\x04\xff\x00' * 50000
    path = tmp_path / 'part.pkl'
    path.write_bytes(raw)
    return path, raw, hashlib.sha256(raw).hexdigest()


def bounded(resident):
    return replace(make('Bounds'), max_resident_bytes=resident)


@pytest.mark.parametrize('remaining_bounds', [False, True])
def test_remaining_window_streams_binary_without_double_counting(tmp_path, monkeypatch, remaining_bounds):
    path, raw, digest = artifact(tmp_path)
    verifier = proof.ArtifactProofs()
    run = SimpleNamespace(artifact_proof_verifier=lambda: verifier)
    held, remaining = 90000, 24000
    reads, real_read = [], os.read
    def read(fd, size):
        reads.append(size)
        return real_read(fd, size)
    monkeypatch.setattr(proof.os, 'read', read)
    assert proof.verify_artifact(run, path, len(raw), digest,
        bounds=bounded(remaining if remaining_bounds else held + remaining),
        retained=0 if remaining_bounds else held, deadline=time.monotonic() + 10) is None
    assert reads and 0 < max(reads) < remaining < 65536
    assert verifier.hashed_bytes == len(raw) and verifier.hits == 0
    assert path.read_bytes() == raw


@pytest.mark.parametrize('failure', ['budget', 'deadline'])
def test_refusal_before_open_keeps_cache_and_bytes(tmp_path, monkeypatch, failure):
    path, raw, digest = artifact(tmp_path)
    verifier = proof.ArtifactProofs()
    with monkeypatch.context() as patch:
        patch.setattr(proof.os, 'open', lambda *a, **kw: pytest.fail('refusal reached open'))
        with pytest.raises(DataflowError, match='BUDGET_EXCEEDED' if failure == 'budget' else 'DEADLINE_EXCEEDED'):
            verifier.verify(path, len(raw), digest, bounds=bounded(64 if failure == 'budget' else 1 << 20),
                deadline=time.monotonic() + (-1 if failure == 'deadline' else 10))
    assert not verifier.values and verifier.hashed_bytes == verifier.hits == 0
    assert path.read_bytes() == raw
    verifier.verify(path, len(raw), digest, bounds=bounded(24000), deadline=time.monotonic() + 10)


@pytest.mark.parametrize('phase', ['block', 'final_stat'])
def test_original_deadline_after_io_does_not_publish_success(tmp_path, monkeypatch, phase):
    path, raw, digest = artifact(tmp_path)
    verifier = proof.ArtifactProofs()
    clock = [time.monotonic()]
    deadline = clock[0] + 10
    real_read, real_stat = os.read, os.fstat
    read_calls, stat_calls = [], []
    def read(fd, count):
        read_calls.append(count)
        result = real_read(fd, count)
        if phase == 'block':
            clock[0] = deadline
        return result
    def fstat(fd):
        result = real_stat(fd)
        stat_calls.append(fd)
        if phase == 'final_stat' and len(stat_calls) == 2:
            clock[0] = deadline
        return result
    with monkeypatch.context() as patch:
        patch.setattr(proof.time, 'monotonic', lambda: clock[0])
        patch.setattr(proof.os, 'read', read)
        patch.setattr(proof.os, 'fstat', fstat)
        with pytest.raises(DataflowError, match='DEADLINE_EXCEEDED'):
            verifier.verify(path, len(raw), digest, bounds=bounded(24000), deadline=deadline)
    assert read_calls and not verifier.values and verifier.hashed_bytes == verifier.hits == 0
    assert path.read_bytes() == raw
    verifier.verify(path, len(raw), digest, bounds=bounded(24000), deadline=time.monotonic() + 10)


def test_replacement_during_hash_retains_responsibility_and_retry(tmp_path, monkeypatch):
    path, raw, digest = artifact(tmp_path)
    verifier = proof.ArtifactProofs()
    real_read, replaced = os.read, []
    def read(fd, count):
        result = real_read(fd, count)
        if not replaced:
            next_path = path.with_name('replacement')
            next_path.write_bytes(raw)
            next_path.replace(path)
            replaced.append(True)
        return result
    with monkeypatch.context() as patch:
        patch.setattr(proof.os, 'read', read)
        with pytest.raises(RecoveryContractError, match='changed while'):
            verifier.verify(path, len(raw), digest, bounds=bounded(24000), deadline=time.monotonic() + 10)
    assert not verifier.values and verifier.hashed_bytes == 0 and path.read_bytes() == raw
    verifier.verify(path, len(raw), digest, bounds=bounded(24000), deadline=time.monotonic() + 10)


def test_cache_hit_still_checks_budget_deadline_and_visible_inode(tmp_path, monkeypatch):
    path, raw, digest = artifact(tmp_path)
    verifier = proof.ArtifactProofs()
    verifier.verify(path, len(raw), digest)
    # Move only the clock used for the original timestamp granularity check.
    monkeypatch.setattr(proof.time, 'time_ns', lambda: 2**63 - 1)
    with monkeypatch.context() as patch:
        patch.setattr(proof.os, 'read', lambda *a: pytest.fail('stable cache reread the body'))
        verifier.verify(path, len(raw), digest, bounds=bounded(24000), deadline=time.monotonic() + 10)
        assert verifier.hits == 1 and verifier.hashed_bytes == len(raw)
        before = list(verifier.values)
        for options in (dict(bounds=bounded(64)), dict(deadline=time.monotonic() - 1)):
            with pytest.raises(DataflowError):
                verifier.verify(path, len(raw), digest, **options)
        assert list(verifier.values) == before and verifier.hits == 1
        real_lstat, calls = Path.lstat, []
        def lstat(value, *a, **kw):
            if value == path:
                calls.append(True)
                if len(calls) == 2:  # ancestor check, then final visible inode
                    replacement = path.with_name('replacement')
                    replacement.write_bytes(raw)
                    replacement.replace(path)
            return real_lstat(value, *a, **kw)
        patch.setattr(Path, 'lstat', lstat)
        with pytest.raises(RecoveryContractError, match='changed while'):
            verifier.verify(path, len(raw), digest, bounds=bounded(24000), deadline=time.monotonic() + 10)
        assert list(verifier.values) == before and verifier.hits == 1
    verifier.verify(path, len(raw), digest, bounds=bounded(24000), deadline=time.monotonic() + 10)
    assert verifier.hashed_bytes == 2 * len(raw)


def test_cache_metadata_is_in_remaining_window_and_eviction_refunds(tmp_path):
    verifier = proof.ArtifactProofs(capacity=2)
    for index in range(8):
        path = tmp_path / ('part-' + str(index))
        path.write_bytes(b'x')
        verifier.verify(path, 1, hashlib.sha256(b'x').hexdigest(), bounds=bounded(24000))
        assert len(verifier.values) <= 2
    # Both old entry shells and the new proof are resident; failure cannot
    # discard old proofs merely to make this caller's smaller window fit.
    before = list(verifier.values)
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        verifier.verify(path, 1, hashlib.sha256(b'x').hexdigest(), bounds=bounded(10000))
    assert list(verifier.values) == before and verifier.hashed_bytes == 8


def test_lock_wait_uses_same_deadline_and_does_not_open(tmp_path, monkeypatch):
    path, raw, digest = artifact(tmp_path)
    verifier = proof.ArtifactProofs()
    with verifier.lock:
        monkeypatch.setattr(proof.os, 'open', lambda *a, **kw: pytest.fail('waiting proof opened FD'))
        with pytest.raises(DataflowError, match='DEADLINE_EXCEEDED'):
            verifier.verify(path, len(raw), digest, bounds=bounded(24000), deadline=time.monotonic() + .01)
    assert not verifier.values
