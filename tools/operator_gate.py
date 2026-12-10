"""Verify D15 evidence issued by an independent operator-boundary verifier."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import subprocess


_TREE = re.compile(r'(?:[0-9a-f]{40}|[0-9a-f]{64})\Z')
_SHA256 = re.compile(r'[0-9a-f]{64}\Z')
_CHECK = re.compile(r'[a-z][a-z0-9_.-]{0,119}\Z')
_DOCUMENT_BYTES = 1 << 20
_EVIDENCE_BYTES = 128 << 20


def _require(condition, message):
    if not condition:
        raise ValueError('D15 operator gate: ' + message)


def _data(path, maximum):
    _require(path.is_file() and not path.is_symlink(), 'missing evidence file ' + path.name)
    with path.open('rb') as stream:
        raw = stream.read(maximum + 1)
    _require(0 < len(raw) <= maximum, 'invalid evidence file size ' + path.name)
    return raw


def _object(pairs):
    result = dict(pairs)
    _require(len(result) == len(pairs), 'duplicate JSON field')
    return result


def _document(raw, keys, message):
    value = json.loads(raw, object_pairs_hook=_object)
    _require(type(value) is dict and set(value) == set(keys), message)
    return value


def _checked_id(value, pattern, message):
    _require(type(value) is str and pattern.fullmatch(value), message)
    return value


def _evidence_digest(path, maximum):
    _require(path.is_file() and not path.is_symlink(), 'missing raw evidence ' + path.name)
    digest = hashlib.sha256()
    count = 0
    with path.open('rb') as stream:
        for part in iter(lambda: stream.read(1 << 16), b''):
            count += len(part)
            _require(count <= maximum, 'oversized raw evidence ' + path.name)
            digest.update(part)
    _require(count > 0, 'empty raw evidence ' + path.name)
    return digest.hexdigest(), count


def _verify_signature(policy_dir, receipt_dir, raw, *, openssl):
    public_key = policy_dir / 'verifier.pem'
    signature = receipt_dir / 'receipt.sig'
    _data(public_key, 1 << 16)
    _data(signature, 1 << 16)
    try:
        result = subprocess.run(
            [str(openssl), 'dgst', '-sha256', '-verify', str(public_key), '-signature', str(signature)],
            input=raw, capture_output=True, timeout=10,
        )
    except subprocess.TimeoutExpired as error:
        raise ValueError('D15 operator gate: verifier timed out') from error
    _require(result.returncode == 0, 'invalid independent verifier signature')


def verify_receipt(*, policy_dir: Path, base_tree: str, candidate_tree: str, openssl=Path('/bin/openssl')):
    """Bind all required checks and their raw evidence to the authorized policy and exact Git trees."""
    _checked_id(base_tree, _TREE, 'invalid base tree')
    _checked_id(candidate_tree, _TREE, 'invalid candidate tree')
    policy_dir = Path(policy_dir).resolve(strict=True)
    raw_policy = _data(policy_dir / 'policy.json', _DOCUMENT_BYTES)
    policy = _document(raw_policy, ('schema', 'required_checks'), 'invalid protected policy')
    _require(policy['schema'] == 'demiflow.operator-policy.v1', 'unknown protected policy schema')
    checks = policy['required_checks']
    _require(type(checks) is list and 0 < len(checks) <= 1024, 'protected policy has no bounded check set')
    required = {_checked_id(check, _CHECK, 'invalid required check identifier') for check in checks}
    _require(len(required) == len(checks), 'duplicate required check')

    receipt_dir = policy_dir / 'receipts' / base_tree / candidate_tree
    raw = _data(receipt_dir / 'receipt.json', _DOCUMENT_BYTES)
    _verify_signature(policy_dir, receipt_dir, raw, openssl=openssl)
    receipt = _document(raw, ('schema', 'policy_sha256', 'base_tree', 'candidate_tree', 'checks'),
                        'invalid signed receipt')
    _require(receipt['schema'] == 'demiflow.operator-receipt.v1', 'unknown signed receipt schema')
    _require(receipt['policy_sha256'] == hashlib.sha256(raw_policy).hexdigest(), 'protected policy digest mismatch')
    _require(receipt['base_tree'] == base_tree and receipt['candidate_tree'] == candidate_tree, 'signed Git tree mismatch')
    results = receipt['checks']
    _require(type(results) is dict and set(results) == required, 'signed check set differs from protected policy')
    remaining = _EVIDENCE_BYTES
    verified = set()
    for check, evidence in sorted(results.items()):
        _require(type(evidence) is dict and set(evidence) == {'status', 'evidence_sha256'},
                 'invalid signed result for ' + check)
        _require(evidence['status'] == 'passed', check + ' did not pass')
        digest = _checked_id(evidence['evidence_sha256'], _SHA256, 'invalid evidence digest for ' + check)
        if digest not in verified:
            observed, size = _evidence_digest(receipt_dir / 'evidence' / digest, remaining)
            _require(observed == digest, 'raw evidence changed for ' + check)
            verified.add(digest)
            remaining -= size
    return hashlib.sha256(raw).hexdigest()
