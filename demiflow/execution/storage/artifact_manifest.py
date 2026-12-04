"""Bounded immutable artifact pages, referenced by the existing commit journal.

Pages contain at most 1024 descriptors and 256 KiB. The small index authenticates
all page bytes in order; it never accumulates one path per output in control JSON.
"""
import hashlib
import json
from pathlib import Path
import uuid

from demiflow.execution.contracts.recovery_contract import RecoveryContractError, document
from demiflow.execution.storage.state_artifacts import atomic_bytes

FORMAT = 'paged-artifacts-v1'
PAGE_BYTES = 256 * 1024


class ArtifactManifest:
    def __init__(self, run, root):
        self.run = run
        self.root = Path(root) / ('pages-' + uuid.uuid4().hex)
        self.pages = self.items = 0
        self.digest = hashlib.sha256()
        self.reference = None

    def append(self, values):
        if self.reference is not None:
            raise RecoveryContractError('Cannot append to a sealed artifact manifest')
        if not values:
            return
        if len(values) > 1024:
            raise RecoveryContractError('Artifact page item ceiling exceeded')
        raw = document(values, PAGE_BYTES)
        if self.pages >= self.run.limits['max_artifacts']:
            raise RecoveryContractError('Artifact page count exceeds run budget')
        self._write(self.root / (str(self.pages) + '.json'), raw)
        self.digest.update(hashlib.sha256(raw).digest())
        self.pages += 1
        self.items += len(values)

    def _write(self, path, raw):
        self.run.allocate_artifact(path, size=len(raw))
        with self.run.journal.publication_guard(self.run.fence):
            atomic_bytes(path, raw)
        self.run.release_temporaries([path.with_name(path.name + ".staging")])

    def seal(self):
        if self.reference is None:
            raw = document(dict(format=FORMAT, pages=self.pages, items=self.items,
                                digest=self.digest.hexdigest()), 4096)
            path = self.root / 'index.json'
            self._write(path, raw)
            self.reference = dict(format=FORMAT, path=str(path.relative_to(self.run.directory)),
                                  bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
        return dict(self.reference)


def _read(path, maximum, *, size=None, digest=None):
    from .reading import _held_carrier
    from ..contracts.errors import PlanContractError
    path = Path(path)
    raw = bytearray()
    try:
        with _held_carrier(path.parent, path.name, lambda: None) as (fd, before):
            import os
            actual = before.st_size
            if actual > maximum or size is not None and actual != size:
                raise RecoveryContractError('Artifact manifest size differs')
            while len(raw) <= actual:
                chunk = os.read(fd, min(65536, actual + 1 - len(raw)))
                if not chunk:
                    break
                raw.extend(chunk)
                del chunk
    except PlanContractError as exc:
        raise RecoveryContractError('Artifact manifest is unsafe or changed') from exc
    if len(raw) != actual or digest is not None and hashlib.sha256(raw).hexdigest() != digest:
        raise RecoveryContractError('Artifact manifest checksum differs')
    return raw


def manifest_pages(directory, reference, *, maximum=65536):
    if type(reference) is not dict or set(reference) != {'format', 'path', 'bytes', 'sha256'} or reference['format'] != FORMAT:
        raise RecoveryContractError('Invalid artifact manifest reference')
    relative = Path(reference['path'])
    if relative.is_absolute() or '..' in relative.parts or not relative.parts or relative.parts[0] != 'materializations':
        raise RecoveryContractError('Artifact manifest escapes its run')
    index = Path(directory) / relative
    value = json.loads(_read(index, 4096, size=reference['bytes'], digest=reference['sha256']))
    if (set(value) != {'format', 'pages', 'items', 'digest'} or value['format'] != FORMAT
            or type(value['pages']) is not int or not 0 <= value['pages'] <= maximum
            or type(value['items']) is not int or not 0 <= value['items'] <= maximum * 1024):
        raise RecoveryContractError('Invalid artifact page index')
    digest, count = hashlib.sha256(), 0
    for number in range(value['pages']):
        path = index.parent / (str(number) + '.json')
        raw = _read(path, PAGE_BYTES)
        page = json.loads(raw)
        document(page, PAGE_BYTES)
        if type(page) is not list or not 1 <= len(page) <= 1024:
            raise RecoveryContractError('Artifact manifest page exceeds item ceiling')
        count += len(page)
        digest.update(hashlib.sha256(raw).digest())
        yield str(path.relative_to(directory)), page
    if digest.hexdigest() != value['digest'] or count != value['items']:
        raise RecoveryContractError('Artifact manifest page sequence differs')


def entries(run, value):
    if type(value) is list:
        if len(value) > 1024:
            raise RecoveryContractError('Artifact reference count exceeds page ceiling')
        yield from value
    else:
        for _, page in manifest_pages(run.directory, value, maximum=run.limits['max_artifacts']):
            yield from page


def prepared_references(directory, prepared, *, state_limit, artifact_limit):
    """Validate the original prepared pages lazily, in their original order."""
    remaining = artifact_limit * 4
    def references(value, depth=0):
        nonlocal remaining
        if depth > 32:
            raise RecoveryContractError('Prepared reference nesting exceeds budget')
        if type(value) is dict:
            path = value.get('path')
            if type(path) is str:
                remaining -= 1
                if remaining < 0:
                    raise RecoveryContractError('Prepared artifact count exceeds budget')
                yield path
                if value.get('format') == 'paged-artifacts-v1':
                    for page_path, page in manifest_pages(directory, value, maximum=artifact_limit):
                        remaining -= 1
                        if remaining < 0:
                            raise RecoveryContractError('Prepared artifact count exceeds budget')
                        yield page_path
                        yield from references(page, depth + 1)
                if 'state_id' in value:
                    relative = Path(path)
                    if relative.is_absolute() or '..' in relative.parts or (not relative.parts) or (relative.parts[0] != 'state'):
                        raise RecoveryContractError('State artifact escapes its owner')
                    raw_state = _read(directory / relative, state_limit, size=value['bytes'], digest=value['sha256'])
                    yield from references(json.loads(raw_state), depth + 1)
            for child in value.values():
                yield from references(child, depth + 1)
        elif type(value) is list:
            for child in value:
                yield from references(child, depth + 1)
    return references(prepared)
