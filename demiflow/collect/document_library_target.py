"""Document publication logic for the common fixed-batch WriteOp adapter.

The library's original SQLite transaction decides each business receipt. This
module does not create an execution journal, replay authority or worker pool.
"""
from dataclasses import asdict, dataclass
import json
import math
from types import MappingProxyType

from demiflow.data.datasink import Datasink
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import json_encoding_shape, raw_workspace
from .document_library import DocumentLibrary

TARGET_SCHEMA = 'demiflow.document-library-target.v1'


def external_content_declarations(identity):
    """Project the sealed document destination without constructing or opening it.

    The compiler and common publication adapter pass the original target
    identity. Only its closed, canonical declaration is accepted. This returns
    the existing persistent local-store declaration; it grants no access and
    does not resolve aliases, inspect paths, or execute a destination hook.
    """
    from .flow_contract import local_object_location
    from demiflow.objects import validate_external_content_declaration
    mappings = (dict, MappingProxyType)
    keys = {'schema', 'library', 'request', 'batch_rows', 'max_bytes',
            'max_document_bytes', 'max_receipt_bytes', 'index_cache_mb'}
    library_keys = {'index_path', 'object_directory', 'policy', 'max_age_s',
                    'lock_timeout_s', 'parser_versions', 'max_alias_hops'}
    try:
        if (type(identity) not in mappings or set(identity) != keys
                or identity['schema'] != TARGET_SCHEMA):
            raise ValueError('Unknown sealed document target')
        library = identity['library']
        if type(library) not in mappings or set(library) != library_keys:
            raise ValueError('Unknown sealed document library')
        for name in ('index_path', 'object_directory'):
            local_object_location(library[name], (), 'sha256_prefix2')
        if library['index_path'] == library['object_directory']:
            raise ValueError('Document index and content directory must differ')
        if type(library['policy']) is not str or library['policy'] not in ('reuse', 'refresh'):
            raise ValueError('Unknown document reuse policy')
        for name in ('max_age_s', 'lock_timeout_s'):
            value = library[name]
            if name == 'max_age_s' and value is None:
                continue
            if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
                raise ValueError('Document time limits must be positive and finite')
        versions = library['parser_versions']
        if (type(versions) not in (tuple, list) or not versions
                or any(type(value) is not str or not value for value in versions)
                or tuple(versions) != tuple(sorted(set(versions)))):
            raise ValueError('Document parser versions are not canonical')
        if type(library['max_alias_hops']) is not int or library['max_alias_hops'] < 1:
            raise ValueError('Invalid document alias bound')
        if type(identity['request']) is not str or not 0 < len(identity['request']) <= 1024:
            raise ValueError('Invalid document request column')
        for name in keys - {'schema', 'library', 'request'}:
            value = identity[name]
            if type(value) is not int or not 0 < value < 2**31:
                raise ValueError('Invalid document publication bound')
        if identity['batch_rows'] > 65536:
            raise ValueError('Document membership exceeds its fixed format')
        return (validate_external_content_declaration({
            'provider': 'local_sha256_v1', 'retention': 'provider_persistent',
            'store_identity': {'directory': library['object_directory'],
                'read_domain': 'host', 'domain_id': None, 'store_id': 'raw',
                'layout': 'sha256_prefix2'}}),)
    except (KeyError, TypeError, ValueError, OverflowError) as error:
        raise DataflowError('CORRUPT_ARTIFACT',
                            'Document content declaration differs from its sealed target') from error


@dataclass(frozen=True)
class DocumentLibraryTarget(Datasink):
    """Passive destination for one original, atomic document-index batch.

    ``request`` names each input row's import request. ``batch_rows`` fixes the
    original business membership before ``when`` selects rows; run batching
    cannot regroup it. Content and receipt limits reject oversized values.
    ``index_cache_mb`` bounds SQLite's configured page cache, not total RSS.
    Preparation is serial inside the admitted publication phase. Only batch
    scope is supported; lost outcomes require the original confirmed receipt.
    """
    library: DocumentLibrary
    request: str
    batch_rows: int = 1
    max_bytes: int = 2 * 1024**2
    max_document_bytes: int = 8 * 1024**2
    max_receipt_bytes: int = 64 * 1024
    index_cache_mb: int = 8

    def __post_init__(self):
        if type(self.library) is not DocumentLibrary:
            raise TypeError('DocumentLibraryTarget requires an exact passive DocumentLibrary')
        if type(self.request) is not str or not self.request or len(self.request) > 1024:
            raise ValueError('DocumentLibraryTarget request must be a bounded column name')
        for name in ('batch_rows', 'max_bytes', 'max_document_bytes', 'max_receipt_bytes', 'index_cache_mb'):
            value = getattr(self, name)
            if type(value) is not int or not 0 < value < 2**31:
                raise ValueError(name + ' must be a positive finite integer')
        if self.batch_rows > 65536:
            raise ValueError('batch_rows exceeds the fixed member format')

    def recovery_identity(self):
        """Return only immutable destination and bounded preparation facts."""
        value = asdict(self)
        value['library']['parser_versions'] = list(self.library.parser_versions)
        return dict(schema=TARGET_SCHEMA, **value)

    def write(self, blocks, context):
        """Reject direct callbacks: the approved WriteOp adapter owns dispatch."""
        raise DataflowError('UNSUPPORTED_CAPABILITY',
                            'DocumentLibraryTarget requires the common fixed-batch publication adapter')


def document_target(identity):
    """Reconstruct the exact passive declaration, without opening its paths."""
    keys = {'schema', 'library', 'request', 'batch_rows', 'max_bytes',
            'max_document_bytes', 'max_receipt_bytes', 'index_cache_mb'}
    if type(identity) is not dict or set(identity) != keys or identity['schema'] != TARGET_SCHEMA:
        raise DataflowError('CORRUPT_ARTIFACT', 'Document target has an unknown sealed shape')
    args = {key: value for key, value in identity.items() if key != 'schema'}
    try:
        args['library'] = DocumentLibrary(**args['library'])
        target = DocumentLibraryTarget(**args)
    except (TypeError, ValueError) as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'Document target differs from its passive contract') from exc
    if target.recovery_identity() != identity:
        raise DataflowError('CORRUPT_ARTIFACT', 'Document target paths or policy changed')
    return target


def validate_document_receipt(value, maximum):
    """Check the closed business shape before committing or reading history.

    Import receipts contain a fixed collection of strings, object references
    and an empty attempts list. Arbitrary metadata containers are not silently
    admitted as document receipts or stripped from historical records.
    """
    if type(value) is not dict:
        raise DataflowError('CORRUPT_ARTIFACT', 'Document receipt must be a mapping')
    status = value.get('status')
    if status == 'ok':
        fields = {'url', 'final_url', 'content_type', 'retrieved_at', 'document_ref',
                  'raw_ref', 'status', 'reason', 'attempts', 'acquisition'}
    elif status == 'redirect_registered':
        fields = {'url', 'final_url', 'status', 'reason', 'attempts', 'acquisition'}
    elif status == 'invalid_document':
        fields = {'status', 'reason', 'attempts'} | ({'url'} if 'url' in value else set())
    else:
        raise DataflowError('CORRUPT_ARTIFACT', 'Unknown document receipt status')
    if set(value) != fields or value['attempts'] != [] or type(value['attempts']) is not list:
        raise DataflowError('CORRUPT_ARTIFACT', 'Document receipt fields differ from the original format')
    for name in fields - {'document_ref', 'raw_ref', 'acquisition', 'attempts'}:
        if type(value[name]) is not str:
            raise DataflowError('CORRUPT_ARTIFACT', 'Document receipt text has an invalid shape')
    for name in ('document_ref', 'raw_ref'):
        if name in value:
            from demiflow.objects import ObjectRef
            ref = value[name]
            if type(ref) is not dict or set(ref) != {'uri', 'sha256'}:
                raise DataflowError('CORRUPT_ARTIFACT', 'Document receipt object reference has an invalid shape')
            ObjectRef(**ref)
    if 'acquisition' in value:
        acquisition = value['acquisition']
        if (type(acquisition) is not dict or set(acquisition) !=
                {'kind', 'origin', 'source_id', 'revision', 'registered_at'}
                or any(type(text) is not str for text in acquisition.values())
                or acquisition['kind'] not in {'download', 'import'}
                or acquisition['origin'] not in {'download', 'import'}):
            raise DataflowError('CORRUPT_ARTIFACT', 'Document receipt acquisition has an invalid shape')
    _, encoded, _ = json_encoding_shape(value)
    if encoded > maximum:
        raise DataflowError('BUDGET_EXCEEDED', 'Document receipt exceeds its sealed byte limit')
    return value


def receipt_shape_bound(maximum):
    """Bound the approved closed shape, independently of observed small rows.

    At most four maps, one empty list, and 23 string fields/keys exist above.
    Each tagged Record string adds 16 bytes and each map entry adds punctuation;
    4096 covers their fixed tags, keys and native container headers. Unicode
    bodies occupy at most four bytes per encoded byte. This is not a bound for
    arbitrary JSON: validate_document_receipt enforces the closed shape first.
    """
    if type(maximum) is not int or not 0 < maximum < 2**31:
        raise DataflowError('INVALID_CONTRACT', 'Receipt bound requires a finite byte limit')
    payload, native = maximum + 4096, 4 * maximum + 8192
    # The closed receipt has fewer than 32 typed nodes. These are the original
    # _typed_shape per-node/container/entry ceilings, plus the finite Record
    # source-position/outer metadata (scope hash and one uint64 ordinal).
    tree = 32 * (256 + 64 + 16 + 80 + 64) + 2 * payload
    codec = max(2 * native, native + tree + 2 * (payload + 512) + 16384)
    return dict(payload_bytes=payload, resident_bytes=native, codec_workspace=codec)


def publish_document_batch(target, prepared, *, check_stop, admit):
    """Publish only after all old/new receipts fit the admitted original scope.

    ``prepared`` is the selected, bounded list in original member order.
    ``admit`` checks additional coexistence against the caller's same memory
    grant. SQL lengths and JSON workspace are checked before fetching/decoding
    historical bodies. No lookup result is used as a commit-idempotency claim.
    """
    from .document_index import publish_prepared, _BYTES, _KEYS, _ROWS
    if type(target) is not DocumentLibraryTarget or type(prepared) is not list or not 0 < len(prepared) <= target.batch_rows:
        raise DataflowError('INVALID_CONTRACT', 'Publication differs from its fixed selected batch')
    limit = target.max_receipt_bytes
    for item in prepared:
        validate_document_receipt(item['receipt'], limit)
    retained = json_encoding_shape(prepared)[0]
    results = len(prepared) * receipt_shape_bound(limit)['resident_bytes']
    # Three bounded string sets coexist: old SQL receipts/targets, window
    # keys, and newly encoded receipts. Each has at most _BYTES UTF-8 bytes
    # and may occupy four-byte Unicode storage. Result dictionaries are
    # charged separately above; key/row indexes and sorted lists retain their
    # bounded container slots. This is the original publisher's format bound.
    index_workspace = 3 * 4 * _BYTES + 1024 * (_KEYS + _ROWS)
    baseline = retained + results + target.index_cache_mb * 1024**2 + index_workspace
    admit(baseline)
    if all(item['kind'] == 'failure' for item in prepared):
        # Invalid input has no library effect. Preserve its actual row receipt
        # without creating an empty index or a publisher connection.
        return [item['receipt'] for item in prepared]
    db = target.library._db()
    try:
        db.execute('PRAGMA cache_size=-' + str(target.index_cache_mb * 1024))
        with db:
            db.execute('BEGIN IMMEDIATE')
            for item in prepared:
                check_stop()
                if item['kind'] == 'document':
                    locations = (('documents', 'id', item['identity']),)
                elif item['kind'] == 'redirect':
                    locations = (('redirects', 'url', url) for url in item['urls'])
                else:
                    continue
                for table, key, value in locations:
                    # Identifiers are closed local constants; only values bind.
                    row = db.execute('SELECT length(CAST(receipt AS BLOB)) FROM ' + table +
                                     ' WHERE ' + key + '=?', (value,)).fetchone()
                    if row is None:
                        continue
                    if table == 'redirects':
                        target_bytes, = db.execute('SELECT length(CAST(target_url AS BLOB)) FROM redirects WHERE url=?', (value,)).fetchone()
                        if type(target_bytes) is not int or not 0 < target_bytes <= limit:
                            raise DataflowError('BUDGET_EXCEEDED', 'Existing redirect target exceeds the sealed byte limit')
                    if type(row[0]) is not int or not 0 < row[0] <= limit:
                        raise DataflowError('BUDGET_EXCEEDED', 'Existing document receipt exceeds the sealed byte limit')
                    admit(baseline + 5 * row[0])
                    text, = db.execute('SELECT receipt FROM ' + table + ' WHERE ' + key + '=?', (value,)).fetchone()
                    raw = text.encode('utf-8')
                    admit(baseline + 4 * len(raw) + raw_workspace(raw, typed=False))
                    saved = json.loads(raw)
                    validate_document_receipt(saved, limit)
                    del text, raw, saved
            output = publish_prepared(db, prepared, target.library._publish_one)
            if len(output) != len(prepared):
                raise DataflowError('CORRUPT_ARTIFACT', 'Document publisher changed selected row count')
            for receipt in output:
                validate_document_receipt(receipt, limit)
            # This validation still precedes the original SQLite commit.
            return output
    finally:
        db.close()


def document_publication_workspace(target, *, input_bytes):
    """Static phase peak for the approved fixed membership, never a new grant.

    Original typed input bounds carry prepared aliases. Each closed receipt
    has a separate bounded result list; SQLite's existing bounded index window
    and cache coexist with it. Preparation uses either bounded plain text or a
    normalized document whose JSON structural ceiling is independently finite.
    """
    from demiflow.execution.contracts.record_codec import frozen_payload_memory_bound, json_metadata_memory_bound
    from .document_index import _BYTES, _KEYS, _ROWS
    shape = receipt_shape_bound(target.max_receipt_bytes)
    row_native, row_tree = frozen_payload_memory_bound(input_bytes)
    # Prepared rows retain normalized aliases and receipt identities. Tenfold
    # JSON typing is the existing worst-case scalar/container format bound.
    prepared = target.batch_rows * (8 * row_native + shape['resident_bytes'] + 8192)
    parse = max(16 * target.max_bytes + 1024 * (target.max_bytes // 2 + 1) + 4096,
                6 * target.max_document_bytes + json_metadata_memory_bound(target.max_document_bytes))
    prepare_peak = prepared + 8 * row_native + row_tree + parse + target.max_bytes
    index = 3 * 4 * _BYTES + 1024 * (_KEYS + _ROWS) + target.index_cache_mb * 1024**2
    result_peak = prepared + target.batch_rows * shape['resident_bytes'] + index + shape['codec_workspace']
    return max(prepare_peak, result_peak)
