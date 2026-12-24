"""Record codec implementation."""
from __future__ import annotations

import hashlib
from typing import Any

import io
from .scalar_values import check_size

import struct
from dataclasses import dataclass

from dataclasses import asdict

import base64

import json
import math
import sys
import re
from collections.abc import Mapping
from types import MappingProxyType
from demiflow.execution.contracts.dataflow import (
    ArtifactRef, ExternalContent, DomainProof, BlockPartition, MAX_RECORD_MATERIAL_REFS,
    Record, SourceCursor, WorkChunk, TransferBlock, _FrozenRowList, _FrozenRowSet,
    thaw_record_value, validate_record_material_refs,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, document, identifier


ARROW_BATCH_MEDIA = 'application/vnd.demiflow.arrow-batch.v1'

MAPPED_ARROW_MEDIA = 'application/vnd.demiflow.mapped-arrow-batch.v1'

ARROW_MEDIA_TYPES = frozenset({ARROW_BATCH_MEDIA, MAPPED_ARROW_MEDIA})


RECORD_ENCODING = "demiflow.record.v3"

RECORD_MEDIA_TYPE = "application/vnd.demiflow.record.v3"

SEGMENT_MEDIA_TYPE = "application/vnd.demiflow.segment.v3"

SEAL_MEDIA_TYPE = "application/vnd.demiflow.seal.v3"

STATE_MEDIA_TYPE = "application/vnd.demiflow.channel_state.v3"

PAYLOAD_SCHEMA = "demiflow.record_payload.v3"

_CODEC_VERSION = 3
_MATERIAL_CODEC_VERSION = 4
_EXTERNAL_MATERIAL_CODEC_VERSION = 5
_REF_FIELDS = {"digest", "size_bytes", "store_id", "key", "media_type"}

_MAX_DEPTH = 32

_MAX_NODES = 65536

_SHA256 = re.compile(r"[0-9a-f]{64}\Z")

_DATA_MEDIA_TYPES = frozenset({RECORD_MEDIA_TYPE, SEGMENT_MEDIA_TYPE, SEAL_MEDIA_TYPE,
                               STATE_MEDIA_TYPE, "application/octet-stream", *ARROW_MEDIA_TYPES})

def _fail(code, message):
    raise DataflowError(code, message)

def _ident(value, label):
    try:
        return identifier(value)
    except RecoveryContractError as exc:
        _fail("INVALID_CONTRACT", label + " is not a valid identifier")

def _digest(value, label):
    if type(value) is not str or _SHA256.fullmatch(value) is None:
        _fail("INVALID_CONTRACT", label + " must be a sha256 hex digest")
    return value

def _nonneg_int(value, label):
    if type(value) is not int or value < 0:
        _fail("INVALID_CONTRACT", label + " must be a nonnegative int")
    return value

def _document(value, label):
    try:
        return document(value)
    except RecoveryContractError as exc:
        _fail("INVALID_CONTRACT", label + " exceeds the Json document budget")

def _validate_tree(value, *, max_bytes):
    """Frontier walk: depth/node/leaf budgets are checked before encoding."""
    pending = [(value, 0)]
    nodes = 0
    minimum_bytes = 0
    while pending:
        item, depth = pending.pop()
        nodes += 1
        if nodes > _MAX_NODES or depth > _MAX_DEPTH:
            _fail("BUDGET_EXCEEDED", "record structure exceeds depth/node budget")
        kind = type(item)
        minimum_bytes += 1
        if isinstance(item, Mapping):
            if len(item) > _MAX_NODES:
                _fail("BUDGET_EXCEEDED", "record mapping exceeds budget")
            for key, child in item.items():
                if type(key) is not str:
                    _fail("INVALID_CONTRACT", "record mapping keys must be strings")
                minimum_bytes += len(key.encode("utf-8"))
                if len(key.encode("utf-8")) > max_bytes:
                    _fail("BUDGET_EXCEEDED", "record key exceeds byte budget")
                pending.append((child, depth + 1))
        elif kind in (list, tuple, _FrozenRowList, set, frozenset, _FrozenRowSet):
            if len(item) > _MAX_NODES:
                _fail("BUDGET_EXCEEDED", "record container exceeds budget")
            pending.extend((child, depth + 1) for child in item)
        elif kind is str:
            minimum_bytes += len(item.encode("utf-8"))
            if len(item.encode("utf-8")) > max_bytes:
                _fail("BUDGET_EXCEEDED", "record string exceeds byte budget")
        elif kind is bytes:
            minimum_bytes += len(item)
            if len(item) > max_bytes:
                _fail("BUDGET_EXCEEDED", "record bytes exceed byte budget")
        elif kind is int:
            minimum_bytes += item.bit_length() // 8
            if item.bit_length() > 8 * max_bytes:
                _fail("BUDGET_EXCEEDED", "record integer exceeds byte budget")
        elif kind is float:
            pass
        elif item is None or kind is bool:
            pass
        else:
            from demiflow.execution.contracts.scalar_values import scalar_node
            try:
                scalar = scalar_node(item, max_bytes=max_bytes)
            except OverflowError as exc:
                raise DataflowError('BUDGET_EXCEEDED', str(exc)) from exc
            except ValueError as exc:
                raise DataflowError('INVALID_CONTRACT', str(exc)) from exc
            if scalar is not None:
                minimum_bytes += len(_codec_dumps(scalar))
                if minimum_bytes > max_bytes:
                    _fail("BUDGET_EXCEEDED", "record values exceed aggregate byte budget")
                continue
            from demiflow.execution.contracts.array_values import numpy_value, validate_array
            if numpy_value(item) is not None:
                try:
                    validate_array(item)
                except ValueError as exc:
                    raise DataflowError('INVALID_CONTRACT', str(exc)) from exc
                minimum_bytes += int(item.nbytes)
                if minimum_bytes > max_bytes:
                    _fail('BUDGET_EXCEEDED', 'NumPy payload exceeds row byte budget')
                continue
            _fail("INVALID_CONTRACT",
                  "record payload carries a non-data object: " + kind.__name__)
        if minimum_bytes > max_bytes:
            _fail("BUDGET_EXCEEDED", "record values exceed aggregate byte budget")

def _encode_value(value):
    kind = type(value)
    if value is None:
        return {"t": "null"}
    if kind is bool:
        return {"t": "bool", "v": value}
    if kind is int:
        return {"t": "int", "v": value}
    if kind is float:
        return {"t": "float", "v": value}
    if kind is str:
        return {"t": "str", "v": value}
    if kind is bytes:
        return {"t": "bytes", "v": base64.b64encode(value).decode("ascii")}
    if kind in (list, _FrozenRowList):
        return {"t": "list", "v": [_encode_value(child) for child in value]}
    if kind is tuple:
        return {"t": "tuple", "v": [_encode_value(child) for child in value]}
    if kind in (set, frozenset, _FrozenRowSet):
        children = [_encode_value(child) for child in value]
        children.sort(key=_codec_dumps)
        return {'t': 'frozenset' if kind is frozenset else 'set', 'v': children}
    from demiflow.execution.contracts.scalar_values import scalar_node
    scalar = scalar_node(value, max_bytes=sys.maxsize)
    if scalar is not None:
        return scalar
    if isinstance(value, Mapping):
        # The typed map is an ordered entry array. Preserve Python field order
        # so an untyped row can later infer its original Arrow column order.
        # Historical sorted entry arrays still decode/re-encode byte-for-byte;
        # control JSON and semantic identity keep their separate canonical sort.
        return {"t": "map", "v": [[key, _encode_value(child)] for key, child in value.items()]}
    from demiflow.execution.contracts.array_values import numpy_value, validate_array
    if numpy_value(value) is not None:
        import numpy as np
        try:
            validate_array(value)
        except ValueError as exc:
            raise DataflowError('INVALID_CONTRACT', str(exc)) from exc
        return {'t': 'numpy_scalar' if isinstance(value, np.generic) else 'numpy_array',
                'dtype': value.dtype.str, 'shape': list(value.shape),
                'v': base64.b64encode(value.tobytes(order='C')).decode('ascii')}
    _fail("INVALID_CONTRACT", "record payload carries a non-data object: " + kind.__name__)

def _canonical_decoded_value(value, node, canonical):
    # Only normalizing leaves and unordered containers need a reconstructed
    # tagged value. Ordered containers and exact primitive leaves preserve
    # their input representation by construction in the decoder below.
    if canonical and not _same_codec_tree(_encode_value(value), node):
        _fail('CORRUPT_ARTIFACT', 'record document bytes are not canonical')
    return value


def _decode_value(node, _depth=0, _count=None, *, _canonical=False):
    if _count is None:
        _count = [0]
    _count[0] += 1
    if _depth > _MAX_DEPTH or _count[0] > _MAX_NODES:
        _fail('CORRUPT_ARTIFACT', 'record codec exceeds depth/node budget')
    if type(node) is not dict or "t" not in node:
        _fail("CORRUPT_ARTIFACT", "record codec node is malformed")
    tag = node["t"]
    if type(tag) is not str:
        _fail("CORRUPT_ARTIFACT", "record codec tag must be a string")
    if tag == "null":
        if set(node) != {'t'}:
            _fail('CORRUPT_ARTIFACT', 'record codec null has unexpected fields')
        return None
    if tag in {'bool', 'int', 'float', 'str', 'bytes', 'list', 'tuple', 'map', 'set', 'frozenset'}:
        if set(node) != {'t', 'v'}:
            _fail('CORRUPT_ARTIFACT', 'record codec node has unexpected fields')
    if tag in ("bool", "int", "float", "str"):
        value = node.get("v")
        expected = {"bool": bool, "int": int, "float": float, "str": str}[tag]
        if type(value) is not expected:
            _fail("CORRUPT_ARTIFACT", "record codec leaf type mismatch")
        return float("nan") if expected is float and math.isnan(value) else value
    if tag == "bytes":
        value = node.get("v")
        if type(value) is not str:
            _fail("CORRUPT_ARTIFACT", "record codec bytes leaf malformed")
        try:
            decoded = base64.b64decode(value, validate=True)
        except ValueError as exc:
            raise DataflowError("CORRUPT_ARTIFACT", "record codec bytes are not base64") from exc
        return _canonical_decoded_value(decoded, node, _canonical)
    if tag in ('numpy_scalar', 'numpy_array'):
        import numpy as np
        try:
            if set(node) != {'t', 'dtype', 'shape', 'v'}:
                raise ValueError('Malformed NumPy node')
            dtype, shape = np.dtype(node['dtype']), node['shape']
            if (dtype.hasobject or dtype.fields is not None or dtype.kind not in 'biufcSUVmM'
                    or dtype.itemsize <= 0 or type(shape) is not list or len(shape) > 32
                    or any(type(n) is not int or n < 0 for n in shape)
                    or tag == 'numpy_scalar' and shape):
                raise ValueError('Unsupported NumPy dtype/shape')
            raw = base64.b64decode(node['v'], validate=True)
            if math.prod(shape) * dtype.itemsize != len(raw):
                raise ValueError('NumPy shape differs from payload bytes')
            array = np.frombuffer(raw, dtype=dtype).reshape(shape)
            value = array[()] if tag == 'numpy_scalar' else array
        except (ValueError, TypeError, OverflowError) as exc:
            raise DataflowError('CORRUPT_ARTIFACT', 'Invalid NumPy data payload') from exc
        return _canonical_decoded_value(value, node, _canonical)
    from demiflow.execution.contracts.scalar_values import SCALAR_TAGS, decode_scalar
    if tag in SCALAR_TAGS:
        try:
            value = decode_scalar(node)
        except (ValueError, TypeError, OverflowError) as exc:
            raise DataflowError('CORRUPT_ARTIFACT', 'Invalid scalar data payload') from exc
        return _canonical_decoded_value(value, node, _canonical)
    if tag in ("list", "tuple", "map", "set", "frozenset"):
        value = node.get("v")
        if type(value) is not list:
            _fail("CORRUPT_ARTIFACT", "record codec container malformed")
        if tag == "map":
            result = {}
            for pair in value:
                if type(pair) is not list or len(pair) != 2 or type(pair[0]) is not str:
                    _fail("CORRUPT_ARTIFACT", "record codec map entry malformed")
                if pair[0] in result:
                    _fail("CORRUPT_ARTIFACT", "record codec map has duplicate keys")
                result[pair[0]] = _decode_value(pair[1], _depth + 1, _count, _canonical=_canonical)
            return result
        unordered = tag in ('set', 'frozenset')
        children = [_decode_value(child, _depth + 1, _count,
            _canonical=_canonical and not unordered) for child in value]
        if tag in ('set', 'frozenset'):
            try:
                result = set(children) if tag == 'set' else frozenset(children)
            except TypeError as exc:
                raise DataflowError('CORRUPT_ARTIFACT', 'Unhashable set member') from exc
            if len(result) != len(children):
                _fail('CORRUPT_ARTIFACT', 'Set payload has duplicate members')
            return _canonical_decoded_value(result, node, _canonical)
        return children if tag == "list" else tuple(children)
    _fail("CORRUPT_ARTIFACT", "record codec tag is unsupported")

def _codec_json_default(value):
    # Tagged payloads already contain ordinary JSON leaves. Only immutable
    # control mappings need conversion; traversing/copying every scalar again
    # multiplies encoding cost at every transport and spill boundary. JSON's
    # tuple handling preserves the same historical array bytes.
    if isinstance(value, Mapping):
        return dict(value)
    raise TypeError('Object of type ' + type(value).__name__ + ' is not JSON serializable')

_CODEC_ENCODER = json.JSONEncoder(sort_keys=True, ensure_ascii=False,
    separators=(",", ":"), allow_nan=True, default=_codec_json_default)

_RECORD_PREFIXES = {key: ('"' + key + '":').encode('ascii')
                    for key in ('bp', 'eb', 'mr', 'p', 'r', 's', 'sp', 'v')}

def _codec_dumps(value):
    if value is None:
        return b'null'
    if type(value) is bool:
        return b'true' if value else b'false'
    if type(value) is int:
        return str(value).encode('ascii')
    return _CODEC_ENCODER.encode(value).encode("utf-8")

def _codec_loads(raw):
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise DataflowError("CORRUPT_ARTIFACT", "record codec bytes are not valid Json") from exc

def _encode_payload(row, *, max_bytes):
    _validate_tree(row, max_bytes=max_bytes)
    raw = _codec_dumps(_encode_value(row))
    if len(raw) > max_bytes:
        _fail("BUDGET_EXCEEDED", "encoded record exceeds the row byte budget")
    return raw

def _decode_payload(raw, *, max_bytes):
    if len(raw) > max_bytes:
        _fail("BUDGET_EXCEEDED", "encoded record exceeds the row byte budget")
    node = _codec_loads(raw)
    value = _decode_value(node)
    if value is None:
        _fail("CORRUPT_ARTIFACT", "record payload must decode to a non-null data value")
    if _codec_dumps(_encode_value(value)) != raw:
        _fail("CORRUPT_ARTIFACT", "record codec bytes are not canonical")
    return value

def _ref_document(ref):
    return {"digest": ref.digest, "size_bytes": ref.size_bytes, "store_id": ref.store_id,
            "key": ref.key, "media_type": ref.media_type}

def _validate_artifact_ref(ref, label):
    if not isinstance(ref, ArtifactRef):
        _fail("INVALID_CONTRACT", label + " must be an ArtifactRef")
    _digest(ref.digest, label + " digest")
    _nonneg_int(ref.size_bytes, label + " size_bytes")
    _ident(ref.store_id, label + " store_id")
    if type(ref.key) is not str or not ref.key:
        _fail("INVALID_CONTRACT", label + " key must be a nonempty relative store key")
    if (ref.key.startswith("/") or ".." in ref.key.split("/") or "?" in ref.key
            or "://" in ref.key or "@" in ref.key):
        _fail("INVALID_CONTRACT", label + " key is not a clean relative store key")
    if type(ref.media_type) is not str or not ref.media_type:
        _fail("INVALID_CONTRACT", label + " media_type is required")
    return ref

def _validate_record(record):
    if not isinstance(record, Record):
        _fail("INVALID_CONTRACT", "value must be a Record")
    _digest(record.record_id, "record_id")
    _nonneg_int(record.sequence, "record sequence")
    _nonneg_int(record.encoded_bytes, "record encoded_bytes")
    if (record.inline is None) == (record.payload_ref is None):
        _fail("INVALID_CONTRACT", "record must carry exactly one of inline/payload_ref")
    if not isinstance(record.source_position, Mapping):
        _fail("INVALID_CONTRACT", "source_position must be a Json mapping")
    validate_record_material_refs(record.material_refs)
    _document(thaw_record_value(record.source_position), "source_position")
    parents = record.source_position.get('parent_record_ids', ())
    if type(parents) not in (list, tuple):
        _fail('INVALID_CONTRACT', 'parent_record_ids must be a sequence')
    for parent in parents:
        _digest(parent, 'parent_record_id')
    if record.schema_ref is not None:
        from demiflow.execution.contracts.record_schema import SCHEMA_MEDIA_TYPE
        _validate_artifact_ref(record.schema_ref, 'schema_ref')
        if record.schema_ref.media_type != SCHEMA_MEDIA_TYPE:
            _fail('INVALID_CONTRACT', 'schema_ref must use the Arrow schema encoding')
    if record.payload_ref is not None:
        _validate_artifact_ref(record.payload_ref, "payload_ref")
        if record.payload_ref.media_type not in _DATA_MEDIA_TYPES:
            _fail("INVALID_CONTRACT", "payload_ref media_type is not a data encoding")
        if record.payload_ref.media_type not in ARROW_MEDIA_TYPES and record.encoded_bytes != record.payload_ref.size_bytes:
            _fail("INVALID_CONTRACT", "record encoded_bytes misreports the ref payload size")
    return record

def _encode_record_document(record, *, max_bytes, payload_max_bytes=None):
    """Self-contained transfer document: provenance sidecar + exactly one payload."""
    doc = _record_metadata(record)
    payload_raw = None
    if record.inline is not None:
        payload_limit = max_bytes if payload_max_bytes is None else min(max_bytes, payload_max_bytes)
        _validate_tree(record.inline, max_bytes=payload_limit)
        payload = _encode_value(record.inline)
        payload_raw = _codec_dumps(payload)
        if len(payload_raw) > payload_limit:
            _fail("BUDGET_EXCEEDED", "encoded record exceeds the row byte budget")
        if record.encoded_bytes != len(payload_raw):
            _fail("INVALID_CONTRACT", "record encoded_bytes misreports the inline payload size")
        record._body_facts.typed_bytes = len(payload_raw)
        doc["p"] = payload
    return _record_document_bytes(doc, payload_raw=payload_raw, max_bytes=max_bytes)

def _record_document_bytes(doc, *, payload_raw, max_bytes):
    # Reuse the already sized canonical payload. Serializing the whole document
    # again duplicates the widest field's JSON encoding at every spool/channel.
    # The sorted keys and separators are exactly the original wire format.
    parts, size = [b'{'], 2
    for index, key in enumerate(sorted(doc)):
        value = payload_raw if key == 'p' and payload_raw is not None else _codec_dumps(doc[key])
        prefix = _RECORD_PREFIXES.get(key)
        if prefix is None:
            prefix = _codec_dumps(key) + b':'
        size += len(prefix) + len(value) + bool(index)
        if size > max_bytes:
            _fail('BUDGET_EXCEEDED', 'encoded record document exceeds the row byte budget')
        if index:
            parts.append(b',')
        parts.extend((prefix, value))
    parts.append(b'}')
    return b''.join(parts)

def _same_codec_tree(left, right):
    """Data-only equality used before canonical encoding; NaN stays supported."""
    if type(left) is not type(right):
        return False
    if type(left) is dict:
        return left.keys() == right.keys() and all(_same_codec_tree(left[k], right[k]) for k in left)
    if type(left) is list:
        return len(left) == len(right) and all(_same_codec_tree(a, b) for a, b in zip(left, right))
    if type(left) is float and math.isnan(left):
        return math.isnan(right)
    return left == right

def _record_document_materials(doc):
    if type(doc) is not dict or type(doc.get("v")) is not int or doc["v"] not in (_CODEC_VERSION, _MATERIAL_CODEC_VERSION, _EXTERNAL_MATERIAL_CODEC_VERSION):
        _fail("CORRUPT_ARTIFACT", "record document version is unsupported")
    required = {"v", "sp", "eb", "p", "r"}
    if doc["v"] in (_MATERIAL_CODEC_VERSION, _EXTERNAL_MATERIAL_CODEC_VERSION):
        required.add("mr")
    if set(doc) - {"s", "bp"} != required:
        _fail("CORRUPT_ARTIFACT", "record document key set is unsupported")
    if "mr" not in doc:
        return ()
    refs = doc["mr"]
    if type(refs) is not list or not refs:
        _fail("CORRUPT_ARTIFACT", "record material sidecar is malformed")
    if len(refs) > MAX_RECORD_MATERIAL_REFS:
        _fail("BUDGET_EXCEEDED", "record material sidecar exceeds its reference budget")
    try:
        if doc['v'] == _EXTERNAL_MATERIAL_CODEC_VERSION:
            from .dataflow_codec import decode_record_material_reference
            materials = tuple(decode_record_material_reference(ref) for ref in refs)
            if not any(type(ref) is ExternalContent for ref in materials):
                _fail('CORRUPT_ARTIFACT', 'external record version requires an external dependency')
        else:
            materials = tuple(_decode_ref(ref) for ref in refs)
        return validate_record_material_refs(materials)
    except DataflowError as exc:
        if exc.code in {'BUDGET_EXCEEDED', 'CORRUPT_ARTIFACT'}:
            raise
        raise DataflowError('CORRUPT_ARTIFACT', 'Invalid record material descriptor') from exc


def _decode_ref(doc):
    if type(doc) is not dict or set(doc) != _REF_FIELDS:
        _fail("CORRUPT_ARTIFACT", "record document ref is malformed")
    return ArtifactRef(**doc)


def record_dependency_refs(doc):
    """Read only the declared record envelope edges, never the business tree."""
    material_refs = _record_document_materials(doc)
    if (doc["p"] is None) == (doc["r"] is None):
        _fail("CORRUPT_ARTIFACT", "record document must carry exactly one payload")
    return (tuple(_decode_ref(doc[field]) for field in ("r", "s") if doc.get(field) is not None),
            material_refs)


def _decode_record_document(raw, *, record_id, sequence, max_bytes,
                            payload_max_bytes=None, metadata_max_bytes=None, _validate_only=False):
    if len(raw) > max_bytes:
        _fail("BUDGET_EXCEEDED", "encoded record document exceeds the row byte budget")
    doc = _codec_loads(raw)
    material_refs = _record_document_materials(doc)
    block_partition = None
    if "bp" in doc:
        try:
            block_partition = BlockPartition(**doc["bp"])
        except (TypeError, ValueError) as exc:
            raise DataflowError("CORRUPT_ARTIFACT", "record block partition is malformed") from exc
    schema_ref = None
    if "s" in doc:
        try:
            schema_ref = ArtifactRef(**doc["s"])
        except (TypeError, ValueError) as exc:
            raise DataflowError("CORRUPT_ARTIFACT", "record schema ref is malformed") from exc
        from demiflow.execution.contracts.record_schema import SCHEMA_MEDIA_TYPE
        if schema_ref.media_type != SCHEMA_MEDIA_TYPE:
            _fail("CORRUPT_ARTIFACT", "record schema ref has the wrong encoding")
    if (doc["p"] is None) == (doc["r"] is None):
        _fail("CORRUPT_ARTIFACT", "record document must carry exactly one payload")
    if type(doc["sp"]) is not dict or type(doc["eb"]) is not int or doc["eb"] < 0:
        _fail("CORRUPT_ARTIFACT", "record document provenance is malformed")
    # The already-checked raw envelope can be much smaller than its external
    # payload. Its document workspace cannot replace the original row limit.
    # Inline bytes still fit max_bytes above and their own canonical size below.
    payload_limit = max_bytes if payload_max_bytes is None else payload_max_bytes
    if payload_max_bytes is not None and doc['eb'] > payload_limit:
        _fail('BUDGET_EXCEEDED', 'encoded payload exceeds max_row_bytes bound')
    metadata_size = None
    if metadata_max_bytes is not None:
        metadata_size, _ = _json_shape({**doc, 'p': None}, metadata_max_bytes)
    if doc["p"] is not None:
        payload_size = None
        if payload_max_bytes is not None and metadata_size is not None:
            # Canonical bytes below prove this exact subtraction: the metadata
            # query already measured the whole document with a four-byte null
            # in place of p. Reject an oversized payload before reconstruction;
            # no payload sizing walk or second payload encoding is needed.
            payload_size = len(raw) - metadata_size + 4
            if payload_size > payload_limit:
                _fail('BUDGET_EXCEEDED', 'encoded payload exceeds max_row_bytes bound')
            if payload_size < 0 or payload_size != doc['eb']:
                _fail('CORRUPT_ARTIFACT', 'record document payload size mismatch')
        row = _decode_value(doc["p"], _canonical=payload_max_bytes is not None)
        if row is None:
            _fail("CORRUPT_ARTIFACT", "record document payload must be a non-null data value")
        typed_workspace = None
        if payload_size is not None:
            if _codec_dumps(doc) != raw:
                _fail('CORRUPT_ARTIFACT', 'record document bytes are not canonical')
        elif payload_max_bytes is None:
            payload_raw = _encode_payload(row, max_bytes=payload_limit)
        else:
            # The original decoder already checked canonical normalization
            # while visiting each value. Do not construct and compare a second
            # complete tagged tree for these same ordered containers/leaves.
            _, _, typed_workspace = _typed_shape(row, payload_limit, need='typed')
            payload_raw = _codec_dumps(doc['p'])
            if len(payload_raw) > payload_limit:
                _fail('BUDGET_EXCEEDED', 'encoded payload exceeds max_row_bytes bound')
        if payload_size is None:
            payload_size = len(payload_raw)
            if payload_size != doc["eb"]:
                _fail("CORRUPT_ARTIFACT", "record document payload size mismatch")
            if _record_document_bytes(doc, payload_raw=payload_raw, max_bytes=max_bytes) != raw:
                _fail("CORRUPT_ARTIFACT", "record document bytes are not canonical")
        result = Record(record_id=record_id, source_position=doc["sp"], payload_ref=None,
                        inline=False if _validate_only else row, encoded_bytes=doc["eb"], sequence=sequence, schema_ref=schema_ref,
                        block_partition=block_partition, material_refs=material_refs)
        if _validate_only:
            # The complete payload has passed the same decoder, normalization,
            # structure and byte checks above. Validate its original shell
            # through Record without freezing a body nobody will consume.
            # This private temporary shell must never escape as business data.
            _validate_record(result)
            return None
        # Canonical validation above already established this exact frozen
        # body's typed representation. Native container sizes are measured later.
        result._body_facts.typed_bytes = payload_size
        result._body_facts.typed_workspace_bytes = typed_workspace
        return result
    ref_doc = doc["r"]
    if _record_document_bytes(doc, payload_raw=None, max_bytes=max_bytes) != raw:
        _fail("CORRUPT_ARTIFACT", "record document bytes are not canonical")
    ref = _decode_ref(ref_doc)
    _validate_artifact_ref(ref, "record document ref")
    if ref.media_type not in _DATA_MEDIA_TYPES:
        _fail("INVALID_CONTRACT", "record document ref media_type is not a data encoding")
    if ref.media_type not in ARROW_MEDIA_TYPES and doc["eb"] != ref.size_bytes:
        _fail("CORRUPT_ARTIFACT", "record document ref size mismatch")
    result = Record(record_id=record_id, source_position=doc["sp"], payload_ref=ref,
                  inline=None, encoded_bytes=doc["eb"], sequence=sequence, schema_ref=schema_ref,
                  block_partition=block_partition, material_refs=material_refs)
    if _validate_only:
        _validate_record(result)
        return None
    return result


def record_encoded_bytes(raw, *, maximum, frame_maximum=None):
    """Read the canonical control prefix without decoding the business payload.

    Record documents sort keys: optional ``bp`` precedes ``eb``; the potentially
    large typed payload ``p`` follows it. Full decoding still verifies canonical
    bytes, IDs, provenance, schema and the declared payload size after admission.
    """
    if type(raw) is not bytes or len(raw) > (maximum if frame_maximum is None else frame_maximum):
        raise DataflowError('BUDGET_EXCEEDED', 'terminal record frame exceeds its row bound')
    try:
        cursor = len(b'{"eb":')
        if raw.startswith(b'{"bp":'):
            end = raw.find(b'},"eb":', 6, 1024)
            if end < 0:
                raise ValueError('block header exceeds its bounded control prefix')
            BlockPartition(**json.loads(raw[6:end + 1]))
            cursor = end + len(b'},"eb":')
        elif not raw.startswith(b'{"eb":'):
            raise ValueError('record size is not in the canonical header')
        end = raw.find(b',', cursor, cursor + 32)
        digits = raw[cursor:end]
        if end < 0 or not digits or not digits.isdigit():
            raise ValueError('invalid record size')
        size = int(digits)
        if size > maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'terminal payload exceeds its row bound')
        return size
    except (ValueError, TypeError, UnicodeError, IndexError) as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'invalid terminal record header') from exc


def _frame_budget_error(message):
    raise DataflowError('BUDGET_EXCEEDED', message)

def resident_limit(bounds, resident_bytes=None):
    return min(bounds.max_resident_bytes,
               bounds.max_resident_bytes if resident_bytes is None else resident_bytes)

def document_limit(bounds):
    return min(bounds.max_row_bytes + bounds.max_control_bytes, bounds.max_resident_bytes)

def line_limit(bounds):
    # A valid document contains no literal control characters: only quotes and
    # backslashes grow when it is enclosed in the existing outer JSON string.
    return min(2 * document_limit(bounds) + bounds.max_control_bytes + 32,
               bounds.max_resident_bytes)


def frame_storage_bound(record_count, payload_bytes, *, bounds,
                        metadata_bytes=None, outer_metadata_bytes=None):
    """Upper bytes of the existing JSONL frames, without encoding business data.

    ``payload_bytes`` is the cumulative typed-payload bound, not native backing
    bytes. The two metadata limits are per row and must be proved by the owner
    of that row's closed source-position/ref fields. Omission uses the actual
    codec's control ceiling. The document's quotes/backslashes can each gain
    one byte in frame_parts; no compression or JSON size multiplier is guessed.
    """
    for name, value in (('record_count', record_count), ('payload_bytes', payload_bytes)):
        if type(value) is not int or value < 0:
            _fail('INVALID_CONTRACT', name + ' requires a nonnegative integer')
    metadata_bytes = bounds.max_control_bytes if metadata_bytes is None else metadata_bytes
    outer_metadata_bytes = bounds.max_control_bytes if outer_metadata_bytes is None else outer_metadata_bytes
    for value in (metadata_bytes, outer_metadata_bytes):
        if type(value) is not int or not 0 <= value <= bounds.max_control_bytes:
            _fail('INVALID_CONTRACT', 'frame metadata bound exceeds the original control limit')
    if not record_count:
        if payload_bytes:
            _fail('INVALID_CONTRACT', 'empty frames cannot contain payload bytes')
        return 0
    payload_bytes = min(payload_bytes, record_count * bounds.max_row_bytes)
    # frame_parts: prefix + escaped document + '\",' + metadata without '{'
    # + newline. The document's null payload placeholder is not subtracted.
    framing = len(b'{"document":"') + 2 - 1 + 1
    return min(record_count * line_limit(bounds),
               2 * (payload_bytes + record_count * metadata_bytes)
               + record_count * (outer_metadata_bytes + framing))


def json_metadata_memory_bound(encoded_bytes):
    """Structural upper bound for _json_shape's resident metadata charge.

    Every visited node and every map key consumes at least one encoded byte.
    Map/list headers and entry charges below are the constants used by
    _json_shape itself; Unicode bodies occupy at most four bytes per encoded
    byte. This is a format bound, not a typical expansion estimate.
    """
    if type(encoded_bytes) is not int or encoded_bytes < 0:
        _fail('INVALID_CONTRACT', 'metadata size requires a nonnegative integer')
    if not encoded_bytes:
        return 0
    nodes = min(_MAX_NODES, encoded_bytes)
    key_header = sys.getsizeof('\U0010ffff')
    return nodes * (256 + 32 + key_header) + 4 * encoded_bytes


def metadata_structure_bound(value):
    """Resident ceiling for a closed template, without Python alias discounts.

    Unlike metadata_bytes (a live owner's measurement), every leaf occurrence
    counts independently. Reusing one maximum int/string/ref while constructing
    a passive template must not imply aliases in a later decoded snapshot.
    Dict/proxy tables and list/tuple slots cover the original frozen and parsed
    containers; only closed primitive platform metadata is accepted here.
    """
    from types import MappingProxyType
    count = 0
    scalar_types = (str, bytes, int, float, bool, type(None))
    def visit(item, depth):
        nonlocal count
        count += 1
        if count > 262144 or depth > 32:
            _fail('BUDGET_EXCEEDED', 'metadata bound exceeds its closed structural window')
        kind = type(item)
        if kind in scalar_types:
            return sys.getsizeof(item)
        if kind is dict or kind is MappingProxyType:
            amount = 256 + 64 * len(item)
            for key, child in item.items():
                amount += visit(key, depth + 1) + visit(child, depth + 1)
            return amount
        if kind is tuple or kind is list:
            amount = 128 + 16 * len(item)
            for child in item:
                amount += visit(child, depth + 1)
            return amount
        _fail('INVALID_CONTRACT', 'metadata bound requires a closed platform template')
    try:
        return visit(value, 0)
    finally:
        visit = None


def frozen_payload_memory_bound(payload_bytes, *, record_count=1):
    """Return (native, typed-tree) bounds for an independently frozen row.

    Each typed value occupies at least the 12-byte null descriptor. Frozen
    mappings/lists are freshly built and NumPy values are detached by
    freeze_array, so a caller cannot smuggle a large deleted dict or parent
    ndarray through this proof. BufferRowRef/shared Arrow parents are outside
    this helper: their original full backing needs its own owner proof.
    """
    if (type(payload_bytes) is not int or payload_bytes < 0
            or type(record_count) is not int or record_count <= 0):
        _fail('INVALID_CONTRACT', 'payload size requires a nonnegative integer')
    if not payload_bytes:
        return 0, 0
    # For a bundle, sum(floor(payload_i / 12) + 1) is bounded
    # by floor(sum(payload_i) / 12) + record_count. Count every row shell.
    nodes = min(record_count * _MAX_NODES, payload_bytes // 12 + record_count)
    # A primitive array has <=32 dimensions. Include a pointer-sized pair of
    # shape/stride objects per dimension, in addition to the object shell.
    # Fresh frozen-set tables have <8 slots per member at 16 bytes per slot;
    # map keys and container pointers are separate entries in this sum.
    shell = max(sys.getsizeof(frozenset()), sys.getsizeof({}),
                sys.getsizeof(memoryview(b'')) + 64 * sys.getsizeof(0))
    native = nodes * (shell + 128 + sys.getsizeof('\U0010ffff')) + 4 * payload_bytes
    # _typed_shape: 256/node, <=64/container, <=16/entry, <=80/map
    # entry, <=64/set entry; array/base64 bodies add at most 2*payload.
    tree = nodes * (256 + 64 + 16 + 80 + 64) + 2 * payload_bytes
    return native, tree

_JSON_STRING_ESCAPE = re.compile(r'["\\\x00-\x1f]')

def _string_size(value):
    if value.isascii():
        # Ordinary keys, ids and strings need no escaping. One native scan
        # avoids 34 full scans and both generators without encoding a copy.
        if _JSON_STRING_ESCAPE.search(value) is None:
            return len(value) + 2
        # Keep native count loops for escape-heavy strings: a Python loop over
        # every matching character is slower and needs one match per escape.
        escaped = sum(value.count(char) for char in '"\\\b\f\n\r\t')
        controls = sum(value.count(chr(n)) for n in range(32) if n not in (8, 9, 10, 12, 13))
        return len(value) + 2 + escaped + 5 * controls
    size = 2
    for offset, char in enumerate(value):
        n = ord(char)
        if 0xD800 <= n <= 0xDFFF:
            # Size-only consumers keep the original UTF-8 encoder rejection.
            raise UnicodeEncodeError('utf-8', value, offset, offset + 1, 'surrogates not allowed')
        size += (2 if char in '"\\\b\f\n\r\t' else 6 if n < 32
                 else 1 if n < 128 else 2 if n < 2048 else 3 if n < 65536 else 4)
    return size

def _json_shape(value, maximum, *, depth=0, count=None):
    """Exact UTF-8 JSON length and conservative object charge, without dumps."""
    count = [0] if count is None else count
    count[0] += 1
    if depth > 32 or count[0] > 65536:
        _frame_budget_error('record metadata exceeds depth/node budget')
    kind = type(value)
    # Most metadata nodes are exact scalar identities/counters. They cannot
    # be mappings, so avoid a structural Mapping check at every leaf.
    if kind is str:
        if len(value) > maximum: _frame_budget_error('record metadata exceeds control byte budget')
        size, resident = _string_size(value), sys.getsizeof(value)
    elif kind is int:
        if value.bit_length() > maximum * 4: _frame_budget_error('record integer exceeds byte budget')
        size, resident = len(str(value)), sys.getsizeof(value)
    elif kind is float:
        size, resident = len(json.dumps(value, allow_nan=True)), sys.getsizeof(value)
    elif kind is bool:
        size, resident = (4 if value else 5), sys.getsizeof(value)
    elif value is None:
        size, resident = 4, 16
    elif isinstance(value, Mapping):
        size, resident = 2 + max(0, len(value) - 1), 256 + 32 * len(value)
        for key, child in value.items():
            if type(key) is not str:
                raise DataflowError('INVALID_CONTRACT', 'record metadata keys must be strings')
            n, m = _json_shape(child, maximum, depth=depth + 1, count=count)
            size += _string_size(key) + 1 + n
            resident += sys.getsizeof(key) + m
            if size > maximum: _frame_budget_error('record metadata exceeds control byte budget')
    elif kind in (list, tuple):
        size, resident = 2 + max(0, len(value) - 1), 64 + 16 * len(value)
        for child in value:
            n, m = _json_shape(child, maximum, depth=depth + 1, count=count)
            size, resident = size + n, resident + m
            if size > maximum: _frame_budget_error('record metadata exceeds control byte budget')
    else:
        raise DataflowError('INVALID_CONTRACT', 'record metadata must be data-only JSON')
    if size > maximum: _frame_budget_error('record metadata exceeds control byte budget')
    return size, resident

def json_encoding_shape(value, *, max_bytes=None):
    """Python tree cost, exact compact UTF-8 length and Unicode text width."""
    def width(item):
        if type(item) is str:
            if item.isascii():
                return 1
            return max((1 if ord(c) < 256 else 2 if ord(c) <= 65535 else 4 for c in item), default=1)
        if type(item) is dict:
            return max((max(width(key), width(child)) for key, child in item.items()), default=1)
        if type(item) in (list, tuple):
            return max(map(width, item), default=1)
        return 1
    if max_bytes is not None and (type(max_bytes) is not int or max_bytes < 0):
        raise DataflowError('INVALID_CONTRACT', 'JSON byte bound must be a nonnegative integer')
    encoded, resident = _json_shape(value, sys.maxsize if max_bytes is None else max_bytes)
    return resident, encoded, width(value)

def json_copy_workspace(value):
    """UTF-8 input, decoded Python text and newly reconstructed containers."""
    resident, encoded, width = json_encoding_shape(value)
    return encoded + width * encoded + resident

def payload_memory_shape(value, maximum):
    """Bound the original encoded payload, native holding and typed-tree workspace.

    This passive query shares the codec's exact closed grammar and structural
    limits; it neither encodes a copy nor grants memory to its caller.
    """
    if type(maximum) is not int or maximum <= 0:
        raise DataflowError('INVALID_CONTRACT', 'Payload shape requires a positive original byte bound')
    return _typed_shape(value, maximum)


def _typed_shape(value, maximum, *, depth=0, count=None, need="all"):
    """Measure only requested parts of the original tagged format, without encoding.

    The tuple is (encoded bytes, native holding, typed-tree workspace); unused
    components are None. Native holding alone does not establish a row limit.
    """
    if need not in ('native', 'encoded', 'typed', 'all'):
        raise DataflowError('INVALID_CONTRACT', 'unknown record measurement need')
    encoded, held, temporary = need != 'native', need in ('native', 'all'), need in ('typed', 'all')
    from .buffer_layout import BufferRowRef, native_row_shape
    if type(value) is BufferRowRef:
        return native_row_shape(value, maximum, depth=depth, count=count, need=need)
    count = [0] if count is None else count
    count[0] += 1
    if depth > _MAX_DEPTH or count[0] > _MAX_NODES:
        _frame_budget_error('record structure exceeds depth/node budget')
    kind = type(value)
    native, tree, size = sys.getsizeof(value) if held else None, 256 if temporary else None, None
    if value is None:
        if encoded: size = 12
    elif kind in (bool, int, float, str):
        if encoded:
            tag = {bool:'bool', int:'int', float:'float', str:'str'}[kind]
            n, _ = _json_shape(value, maximum)
            size = 13 + len(tag) + n
    elif kind is bytes:
        if encoded:
            n = 4 * ((len(value) + 2) // 3)
            size = 20 + n
            if temporary: tree += n + 64
    elif isinstance(value, Mapping):
        if encoded: size = 18 + max(0, len(value) - 1)
        if temporary: tree += 64 + 16 * len(value)
        for key, child in value.items():
            if type(key) is not str:
                raise DataflowError('INVALID_CONTRACT', 'record mapping keys must be strings')
            n, m, t = _typed_shape(child, maximum, depth=depth + 1, count=count, need=need)
            if encoded:
                size += 3 + _string_size(key) + n
                if size > maximum: _frame_budget_error('encoded record exceeds the row byte budget')
            if held: native += sys.getsizeof(key) + m
            if temporary: tree += 80 + t
    elif kind in (list, tuple, _FrozenRowList, set, frozenset, _FrozenRowSet):
        if encoded:
            tag = ('tuple' if kind is tuple else 'frozenset' if kind is frozenset
                   else 'set' if kind in (set, _FrozenRowSet) else 'list')
            size = 15 + len(tag) + max(0, len(value) - 1)
        if temporary: tree += 64 + 16 * len(value)
        for child in value:
            n, m, t = _typed_shape(child, maximum, depth=depth + 1, count=count, need=need)
            if encoded: size += n
            if held: native += m
            if temporary: tree += t
        if temporary and kind in (set, frozenset, _FrozenRowSet): tree += size + 64 * len(value)
    else:
        from .array_values import numpy_value, validate_array
        if numpy_value(value) is not None:
            try:
                validate_array(value)
            except ValueError as exc:
                raise DataflowError('INVALID_CONTRACT', str(exc)) from exc
            n = int(value.nbytes)
            if held: native += n
            if encoded:
                if n > maximum: _frame_budget_error('NumPy payload exceeds row byte budget')
                import numpy as np
                tag = 'numpy_scalar' if isinstance(value, np.generic) else 'numpy_array'
                node = {'t':tag, 'dtype':value.dtype.str, 'shape':tuple(value.shape), 'v':''}
                size = _json_shape(node, maximum)[0] + 4 * ((n + 2) // 3)
                if temporary: tree += size + n
        else:
            from .scalar_values import scalar_node, _TYPES, _timezone_node
            if kind not in _TYPES:
                raise DataflowError('INVALID_CONTRACT', 'record payload carries a non-data object')
            try:
                if encoded:
                    node = scalar_node(value, max_bytes=maximum)
                    size, scalar_tree = _json_shape(node, maximum)
                    if temporary: tree = scalar_tree
                elif hasattr(value, 'tzinfo'):
                    # Validate the same closed timezone domain. In particular,
                    # native-only Decimal measurement never creates its text.
                    _timezone_node(value.tzinfo, sys.maxsize)
            except OverflowError as exc:
                raise DataflowError('BUDGET_EXCEEDED', str(exc)) from exc
            except ValueError as exc:
                raise DataflowError('INVALID_CONTRACT', str(exc)) from exc
    if encoded and size > maximum:
        _frame_budget_error('encoded record exceeds the row byte budget')
    return size, native, tree


def record_body_facts(record, bounds, *, need):
    """Fill requested facts for this exact frozen body, never shell or grant data.

    Unchanged-body clones share this private cache. Every caller still admits
    current metadata, coexistence and resource bounds independently.
    """
    if type(record) is not Record or need not in ('native', 'encoded', 'typed', 'all'):
        raise DataflowError('INVALID_CONTRACT', 'record facts require a validated Record and measurement need')
    if record.encoded_bytes > bounds.max_row_bytes:
        _frame_budget_error('encoded record exceeds the row byte budget')
    facts = record._body_facts
    if record.inline is None:
        return facts
    native = need in ('native', 'all') and facts.native_bytes is None
    typed = need in ('typed', 'all') and facts.typed_workspace_bytes is None
    encoded = need != 'native' and facts.typed_bytes is None
    if native or typed or encoded:
        measure = ('all' if native and (typed or encoded) else 'native' if native
                   else 'typed' if typed else 'encoded')
        n, m, t = _typed_shape(record.inline, bounds.max_row_bytes, need=measure)
        # Publication of each immutable integer is independent. Concurrent
        # first readers may repeat a pure measurement, but never publish a grant.
        if m is not None: facts.native_bytes = m
        if n is not None: facts.typed_bytes = n
        if t is not None: facts.typed_workspace_bytes = t
    if need != 'native':
        if facts.typed_bytes > bounds.max_row_bytes:
            _frame_budget_error('encoded record exceeds the row byte budget')
        if facts.typed_bytes != record.encoded_bytes:
            raise DataflowError('INVALID_CONTRACT', 'record encoded_bytes misreports the inline payload size')
    return facts


def _body_facts_bytes(record):
    facts = record._body_facts
    return sys.getsizeof(facts) + sum(sys.getsizeof(value) for value in
        (facts.native_bytes, facts.typed_bytes, facts.typed_workspace_bytes) if value is not None)


def _record_native_bytes(record, bounds):
    facts = record_body_facts(record, bounds, need='native')
    return (facts.native_bytes or 0) + _body_facts_bytes(record)

from contextvars import ContextVar
from contextlib import contextmanager

_codec_workspace_hook = ContextVar('demiflow_codec_workspace_hook', default=None)
_codec_workspace_available = ContextVar('demiflow_codec_workspace_available', default=None)


@contextmanager
def codec_workspace_scope(callback, *, available=None):
    """Optional in-process physical accounting; no wire value or authority.

    The original codec still computes and checks its actual peak. A Worker may
    atomically compose it with concurrent admitted use of that same grant.
    callback(peak, retained, maximum, *, native_basis) receives a required
    immutable tuple of original facts and their exact included formula terms.
    Copies and ordinary metadata remain in peak minus those terms. The caller
    owns scope lifetime, including lazy iteration, native pins and real I/O.
    Optional ``available()`` reports this same owner's remaining byte window
    for bounded readers choosing their physical buffers. It grants nothing;
    all actual codec peaks still pass through ``callback``.
    """
    token = _codec_workspace_hook.set(callback)
    window = _codec_workspace_available.set(available)
    try:
        yield
    finally:
        _codec_workspace_available.reset(window)
        _codec_workspace_hook.reset(token)


def codec_workspace_limit(maximum):
    """Narrow a reader's buffer limit to the active owner's remaining grant.

    No active window preserves the caller's original limit. This passive
    query neither reserves bytes nor replaces actual codec admission.
    """
    if type(maximum) is not int or not 0 <= maximum < 2**63:
        _fail('INVALID_CONTRACT', 'Codec workspace limit requires finite nonnegative bytes')
    current = _codec_workspace_available.get()
    if current is None:
        return maximum
    remaining = current()
    if type(remaining) is not int or not 0 <= remaining < 2**63:
        _fail('INVALID_CONTRACT', 'Codec workspace owner returned invalid remaining bytes')
    return min(maximum, remaining)


def _native_basis(value, bounds, *, maximum=None):
    """Project only actual BufferRowRef terms in the original native formula.

    native_row_shape includes the complete backing and layout even for a
    transport borrow. included_bytes describes that formula, not a new body
    charge: the consumer unions the original facts (including their borrow).
    Unknown ordinary/NumPy buffers retain their full existing codec charge.
    A second copy or a second appearance in the formula is never discounted.
    """
    from types import MappingProxyType
    from .buffer_layout import BufferRowRef, buffer_block_holding_facts
    maximum = bounds.max_resident_bytes if maximum is None else maximum
    result={}; pending=[(iter((value,)),0)]; count=0
    while pending:
        iterator,depth=pending[-1]
        try:item=next(iterator)
        except StopIteration:
            pending.pop();continue
        count+=1
        if count>_MAX_NODES or depth>_MAX_DEPTH:
            _frame_budget_error('native basis exceeds original record structure')
        if type(item) is BufferRowRef:
            block=item.block
            if id(block) not in result:
                if 128+1024*(len(result)+1)>maximum:
                    _frame_budget_error('native basis metadata exceeds original resident window')
                facts=buffer_block_holding_facts(block)
                amount=block.resident_bytes+block._layout_resident_bytes
                if amount:
                    result[id(block)]=MappingProxyType(dict(facts=facts,included_bytes=amount))
        elif isinstance(item,Mapping):
            pending.append((iter(item.values()),depth+1))
        elif type(item) in (list,tuple,_FrozenRowList,set,frozenset,_FrozenRowSet):
            pending.append((iter(item),depth+1))
    return tuple(result.values())


def _admit(peak, maximum, *, retained=0, native_basis=()):
    included=sum(item['included_bytes'] for item in native_basis)
    if included>peak:
        raise DataflowError('INVALID_CONTRACT','Native basis exceeds its original codec formula')
    # Closed basis shells, pointer frontier and pinned facts coexist with the
    # original codec formula. They are new metadata, never a native deduction.
    peak += (128+1024*len(native_basis)) if native_basis else 0
    hook = _codec_workspace_hook.get()
    if (peak if hook is None else peak-included) > maximum:
        raise DataflowError('BUDGET_EXCEEDED',
            f'record frame codec workspace exceeds original resident budget ({peak} > {maximum})',
            context={'codec_workspace_bytes': peak, 'resident_limit_bytes': maximum})
    if hook is not None:
        hook(peak, retained, maximum, native_basis=native_basis)
    return peak

def admit_workspace(size, bounds, *, resident_bytes=None, retained=0):
    """Check a caller-owned reader/metadata peak against the original grant."""
    _admit(size + retained, resident_limit(bounds, resident_bytes), retained=retained)

_METADATA_SCALARS = (str, bytes, int, float, bool, type(None))
_METADATA_DTOS = (ArtifactRef, ExternalContent, DomainProof, SourceCursor, WorkChunk, TransferBlock)
_METADATA_SEQUENCES = (tuple, list, frozenset)


def metadata_bytes(value):
    """Retained size of platform-owned finite/index metadata, without copying.

    This deliberately does not measure business objects or invoke their hooks.
    References alias immutable strings, so identity de-duplicates those leaves.
    """
    seen = set()
    # Reuse fixed schema types; every measurement keeps its own owner walk.
    scalar_types = _METADATA_SCALARS
    dto_types = _METADATA_DTOS
    sequence_types = _METADATA_SEQUENCES
    def visit(item):
        key = id(item)
        if key in seen:
            return 0
        seen.add(key)
        if len(seen) > 262144:
            _frame_budget_error('finite metadata exceeds its bounded node count')
        kind = type(item)
        if kind in scalar_types:
            return sys.getsizeof(item)
        if kind in dto_types:
            return sys.getsizeof(item) + visit(vars(item))
        if isinstance(item, dict):
            size = dict.__sizeof__(item) + 64
            for k, v in item.items():
                size += visit(k) + visit(v)
            # A validation capability only adds its tuples. Referenced service,
            # assignment and bounds are pre-existing owners, not copied state.
            proof = getattr(item, '_proof', None)
            if proof is not None:
                size += tuple.__sizeof__(proof) + tuple.__sizeof__(proof[-1]) + 64
            return size
        if kind is MappingProxyType:
            # A frozen platform mapping hides its backing dictionary. Bound
            # its table without copying it merely to measure that table.
            size = 256 + 64 * len(item)
            for k, v in item.items():
                size += visit(k) + visit(v)
            return size
        if kind in sequence_types:
            size = sys.getsizeof(item)
            for child in item:
                size += visit(child)
            return size
        raise DataflowError('INVALID_CONTRACT', 'finite metadata must contain only closed platform data')
    try:
        return visit(value)
    finally:
        # Measurement has no future consumer. Its recursive closure must not
        # retain the bounded identity set until a later cyclic-GC collection.
        visit = None
        seen.clear()

def decode_metadata(raw, bounds, *, resident_bytes=None, retained=0):
    _admit(retained + raw_workspace(raw, typed=False), resident_limit(bounds, resident_bytes), retained=retained)
    return json.loads(raw)

def _record_metadata(record):

    metadata = {'v':_CODEC_VERSION, 'sp':record.source_position, 'eb':record.encoded_bytes, 'p':None,
                'r':None if record.payload_ref is None else _ref_document(record.payload_ref)}
    if record.schema_ref is not None: metadata['s'] = _ref_document(record.schema_ref)
    if record.block_partition is not None: metadata['bp'] = asdict(record.block_partition)
    if record.material_refs:
        from .dataflow_codec import encode_record_material_reference
        metadata['v'] = (_EXTERNAL_MATERIAL_CODEC_VERSION
                         if any(type(ref) is ExternalContent for ref in record.material_refs)
                         else _MATERIAL_CODEC_VERSION)
        metadata['mr'] = [encode_record_material_reference(ref) for ref in record.material_refs]
    return metadata

def record_material_resident_bytes(record):
    return metadata_bytes(record.material_refs) if record.material_refs else 0

def retained_record_bytes(record, bounds):
    native = _record_native_bytes(record, bounds)
    from .buffer_layout import BufferRowRef, buffer_block_resident_charge
    if type(record.inline) is BufferRowRef:
        # Only current ownership is projected. The native shape and physical
        # BufferBlock size stay complete for thaw/copy/codec admissions.
        block = record.inline.block
        native -= block.resident_bytes - buffer_block_resident_charge(block)
    return (native + sys.getsizeof(record) + sys.getsizeof(vars(record))
            + _json_shape(record.source_position, bounds.max_control_bytes)[1]
            + metadata_bytes((record.record_id, record.sequence, record.encoded_bytes,
                              record.payload_ref, record.schema_ref))
            + record_material_resident_bytes(record)
            + (0 if record.block_partition is None else
               _json_shape(asdict(record.block_partition), bounds.max_control_bytes)[1]))

def _retained_block_overlap(block, blocks, spans):
    """Remove only proven shared layout/body already in this local holding."""
    from .buffer_layout import buffer_block_resident_charge
    key = (id(block), id(block.owner))
    charge = buffer_block_resident_charge(block)
    if key in blocks:
        return charge + block._layout_resident_bytes
    blocks.add(key)
    if not charge:
        return 0
    incoming = block._retained_spans
    if len(spans) + len(incoming) > _MAX_NODES:
        _frame_budget_error('retained native parents exceed their structural bound')
    before = sum(stop - start for start, stop in spans)
    incoming_size = sum(stop - start for start, stop in incoming)
    merged = []
    for start, stop in sorted((*spans, *incoming)):
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(stop, merged[-1][1]))
        else:
            merged.append((start, stop))
    spans[:] = merged
    added = sum(stop - start for start, stop in merged) - before
    # Any caller-declared resident excess (e.g. another retained owner) remains
    # charged to its block. Address equality never invents a remote free pin.
    return min(charge, incoming_size - added)


def retained_records_bytes(records, bounds):
    """Measure current rows, retaining each proven native parent exactly once.

    Different layouts may retain the same complete native parent. The cached
    spans come only from validated BufferBlocks and live original buffer owners;
    ordinary business arrays do not acquire alias-based budget exemptions.
    Every distinct block layout and every Record shell remains charged.
    """
    from .buffer_layout import BufferRowRef
    from .dataflow import Record
    if type(records) not in (list, tuple) or len(records) > bounds.max_pending_events:
        _frame_budget_error('record collection exceeds its original row bound')
    total, blocks, spans = sys.getsizeof(records), set(), []
    for record in records:
        if type(record) is not Record:
            _frame_budget_error('record collection requires original Record values')
        total += retained_record_bytes(record, bounds)
        value = record.inline
        if type(value) is BufferRowRef:
            total -= _retained_block_overlap(value.block, blocks, spans)
            if value.field_map is not None:
                total += metadata_bytes(value.field_map)
    return total


def record_holding_components(records, *, bounds):
    """Return native facts and complete ordinary bytes for these original rows.

    Only exact BufferRowRef formula terms are represented by native facts;
    Record shells, body-fact caches, identity fields and field maps stay in the
    residual. Ordinary business arrays receive no alias-based discount. The
    caller owns the returned pins and adds its own containers/metadata.
    """
    from .buffer_layout import BufferRowRef, buffer_block_holding_facts
    from .dataflow import Record
    if type(records) not in (tuple, list) or len(records) > bounds.max_pending_events:
        _frame_budget_error('record holdings exceed the original row bound')
    facts, residual = {}, sys.getsizeof(records)
    for record in records:
        if type(record) is not Record:
            _frame_budget_error('record holdings require original Records')
        size = retained_record_bytes(record, bounds)
        if type(record.inline) is BufferRowRef:
            row = record.inline
            fact = buffer_block_holding_facts(row.block)
            # These exact terms were included by retained_record_bytes above.
            # The body charge respects an original transport borrow; layout
            # remains native even when that body charge is zero.
            size -= fact.body_charge + fact.layout_bytes
            if row.field_map is not None:
                size += metadata_bytes(row.field_map)
            facts[fact.identity] = fact
        if size < 0:
            _fail('INVALID_CONTRACT', 'Record holding terms exceed original formula')
        residual += size
    return tuple(facts.values()), residual


def arrow_row_hydration_bound(batch, index, *, bounds):
    """Prove ordinary Arrow row conversion before to_pylist allocates it.

    Supported primitive/list/struct row_upper includes at least 16 encoded
    bytes per scalar and 32 per container. json_metadata_memory_bound charges
    every byte as a possible node, including Unicode and map keys. Three such
    trees cover Arrow's Python row, the immutable Record body and conversion
    workspace; a fixed 64 KiB covers scalar/array wrappers. Unsupported types
    are refused here, never hydrated first and measured afterwards.
    """
    upper = row_upper(batch, index)
    if upper is None:
        _fail('UNSUPPORTED_CAPABILITY', 'Source capture has no bounded Arrow hydration proof')
    return 65536 + 3 * json_metadata_memory_bound(upper)


def retained_record_suffix_sizes(records, bounds):
    """Keep every full native parent charged until its last pending row exits."""
    from .buffer_layout import BufferRowRef
    from .dataflow import Record
    if type(records) not in (list, tuple) or len(records) > bounds.max_pending_events:
        _frame_budget_error('record collection exceeds its original row bound')
    sizes, blocks, spans = [], set(), []
    for record in reversed(records):
        if type(record) is not Record:
            _frame_budget_error('record collection requires original Record values')
        amount = retained_record_bytes(record, bounds)
        value = record.inline
        if type(value) is BufferRowRef:
            amount -= _retained_block_overlap(value.block, blocks, spans)
            if value.field_map is not None:
                amount += metadata_bytes(value.field_map)
        sizes.append(amount)
    return tuple(reversed(sizes))


def admit_row_copies(value, bounds, *, resident_bytes, retained=0):
    """Admit input and frozen copy; encoding workspace belongs to actual encoding."""
    _typed_shape(value, bounds.max_row_bytes, need='encoded')
    _, native, _ = _typed_shape(value, bounds.max_row_bytes, need='native')
    _admit(retained + 2 * native, resident_limit(bounds, resident_bytes), retained=retained,
           native_basis=_native_basis(value,bounds,maximum=resident_limit(bounds,resident_bytes)))
    return native

def admit_encoded_record(record, raw, bounds, *, resident_bytes=None, retained=0):
    """Re-admit a same-invocation validated document after other owners grew."""
    if type(raw) is not bytes or len(raw) > document_limit(bounds):
        _frame_budget_error('record document exceeds its frame bound')
    native = _record_native_bytes(record, bounds)
    native += record_material_resident_bytes(record)
    _, metadata = _json_shape(_record_metadata(record), bounds.max_control_bytes)
    _admit(retained + native + metadata + len(raw) + 4096, resident_limit(bounds, resident_bytes), retained=retained,
           native_basis=_native_basis(record.inline,bounds,maximum=resident_limit(bounds,resident_bytes)))

def encode_document(record, bounds, *, resident_bytes=None, payload_limit=None, retained=0):

    maximum = bounds.max_row_bytes if payload_limit is None else min(bounds.max_row_bytes, payload_limit)
    facts = record_body_facts(record, bounds, need='all')
    if record.inline is not None:
        size, native, tree = facts.typed_bytes, facts.native_bytes, facts.typed_workspace_bytes
    else:
        size, native, tree = record.encoded_bytes, 0, 0
    native += _body_facts_bytes(record) + record_material_resident_bytes(record)
    if type(size) is not int or size < 0 or size > maximum:
        _frame_budget_error('encoded record exceeds the row byte budget')
    meta_size, meta_memory = _json_shape(_record_metadata(record), bounds.max_control_bytes)
    doc_size = meta_size + (size - 4 if record.inline is not None else 0)
    if doc_size > document_limit(bounds): _frame_budget_error('record document exceeds its frame bound')
    # Existing row + tagged tree + encoded payload + joined document. Strings
    # in the tagged tree alias the immutable row; native charges them once.
    _admit(retained + native + tree + meta_memory + 2 * doc_size + 512,
           resident_limit(bounds, resident_bytes), retained=retained, native_basis=_native_basis(record.inline,bounds,maximum=resident_limit(bounds,resident_bytes)))
    _validate_record(record)
    return _encode_record_document(record, max_bytes=document_limit(bounds),
                                    payload_max_bytes=maximum)

_JSON_TOKENS = re.compile(rb'["{}\[\],:]')
# Consume ordinary quoted spans in C. Escapes retain the original constant
# space scan: a repeated-regex group could allocate a large backtracking stack
# before admission. Decoding still owns grammar validation, including EOF.
_JSON_SPANS = re.compile(rb'"[^"\\]*("|\Z)|["{}\[\],:]')

def raw_workspace(raw, *, typed=True):
    """Bound JSON parse/reconstruction before loading any attacker-sized tree."""
    return _raw_workspace(raw, typed=typed, max_depth=128)


def _raw_workspace(raw, *, typed, max_depth, max_structure=262144):
    # Object/list headers dominate tiny numeric containers; strings dominate
    # wide rows. Scan bytes without a text copy and count structural tokens only
    # outside strings. Escapes may shrink, never expand beyond four-byte Unicode.
    objects = arrays = strings = string_bytes = colons = commas = numbers = number_bytes = 0
    decoded_string_bytes = 0
    ascii_only = raw.isascii()
    depth = 0
    # Fixed, bounded lexical context: identify binary leaf v spans without
    # loading their strings or the JSON tree. Last/duplicate fields remain
    # conservatively charged; field order and escaped tag spellings are safe.
    if typed:
        from array import array
        flags = bytearray(128)
        binary_spans = array('Q', [0]) * 128
    extra = 0
    cursor = 0
    # Plain quoted spans are consumed by the regexp itself. Reuse its cursor
    # instead of restarting a search for every token. Escaped strings retain
    # the original explicit cursor because their quote scan can skip matches.
    tokens = _JSON_SPANS.finditer(raw) if 92 not in raw else None
    while True:
        token = next(tokens, None) if tokens is not None else _JSON_SPANS.search(raw, cursor)
        if token is None: break
        start = cursor
        position = token.start()
        while start < position and raw[start] in b' \t\r\n': start += 1
        if start < position:
            numbers += 1
            number_bytes += position - start
        byte = raw[position]
        cursor = position + 1
        if byte == 34:
            strings += 1
            start = cursor
            end = token.start(1)
            if end < 0:
                while True:
                    end = raw.find(b'"', cursor)
                    if end < 0: end = len(raw); break
                    slash = end - 1
                    while slash >= start and raw[slash] == 92: slash -= 1
                    if (end - slash - 1) % 2 == 0: break
                    cursor = end + 1
            string_bytes += end - start
            if ascii_only:
                decoded_span = end - start
                escape = raw.find(b'\\', start, end)
                while escape >= 0 and escape + 1 < end:
                    unicode_escape = raw[escape + 1] == 117 and escape + 6 <= end
                    # ASCII JSON escapes shrink to one character; a Unicode escape
                    # needs at most four bytes in a decoded string. Count their
                    # surviving representation, not the encoded escape twice.
                    decoded_span -= 2 if unicode_escape else 1
                    escape = raw.find(b'\\', escape + (6 if unicode_escape else 2), end)
                decoded_string_bytes += decoded_span
            if typed and depth and flags[depth - 1] & 1:
                index = depth - 1
                flag = flags[index]
                token_value = b''
                if flag & (16 | 2) and end - start <= 72:
                    token_value = raw[start:end]
                    if b'\\u' in token_value:
                        try: token_value = json.loads(raw[start - 1:end + 1]).encode('ascii')
                        except (ValueError, UnicodeError): token_value = b''
                if flag & 16:  # Object key, before the colon.
                    flags[index] = (flag & 9) | (2 if token_value == b't' else 4 if token_value == b'v' else 0)
                elif flag & 2 and token_value in (b'bytes', b'numpy_array', b'numpy_scalar'):
                    flags[index] |= 8
                elif flag & 4:
                    binary_spans[index] = max(binary_spans[index], end - start)
            cursor = end + 1
        elif byte in (123, 91):
            objects += byte == 123
            arrays += byte == 91
            if depth >= max_depth: _frame_budget_error('record frame exceeds codec depth bound')
            if typed:
                flags[depth] = 17 if byte == 123 else 0
                binary_spans[depth] = 0
            depth += 1
        elif byte in (125, 93):
            if depth:
                depth -= 1
                if typed and flags[depth] & 8: extra += binary_spans[depth]
        elif byte == 58: colons += 1
        else:
            commas += 1
            if typed and depth and flags[depth - 1] & 1:
                flags[depth - 1] = (flags[depth - 1] & 9) | 16
    if objects + arrays + strings + colons + commas > max_structure:
        _frame_budget_error('record frame structure exceeds codec workspace bound')
    text = len(raw) + 64 if ascii_only else 4 * len(raw) + 80
    # Dict/list tables and scalar slots are distinct. Counting every colon
    # and comma as another full object double charges keys already in leaves.
    # 48 bytes per value slot covers a pointer and a small decoded number;
    # long integers are additionally covered by the original raw byte spans.
    containers = objects * 192 + arrays * 64 + (colons + commas) * 16
    containers += numbers * 40 + number_bytes
    leaves = strings * 64 + (decoded_string_bytes if ascii_only else 4 * string_bytes)
    # Parsing, row reconstruction/freeze and canonical validation are separate
    # peaks. Include two mutable/frozen container trees and a canonical buffer.
    parsed = len(raw) + text + containers + leaves
    if not typed:
        return max(parsed, 2 * len(raw) + containers + leaves) + 512
    # Binary decoding retains the decoded bytes/ndarray while canonical
    # validation builds a second base64 bytes + text pair. Charge a further
    # full string span for that closed codec family, before JSON allocation.
    return max(parsed, 3 * len(raw) + containers + leaves,
               len(raw) + 2 * containers + leaves) + extra + 2048

def read_chunk_bytes(bounds, resident_bytes=None):
    return max(1, min(4096, bounds.max_row_bytes, resident_limit(bounds, resident_bytes) // 32))

def admit_document(raw, bounds, *, resident_bytes=None, retained=0):
    if type(raw) is not bytes or len(raw) > document_limit(bounds):
        _frame_budget_error('record document exceeds its frame bound')
    workspace = raw_workspace(raw)
    _admit(retained + workspace, resident_limit(bounds, resident_bytes), retained=retained)
    return workspace

def decode_document(raw, *, record_id, sequence, bounds, resident_bytes=None, retained=0,
                    check_workspace=None):

    workspace = admit_document(raw, bounds, resident_bytes=resident_bytes, retained=retained)
    if check_workspace is not None:
        # The caller's collection/read-window check and our codec admission
        # share one measurement; both still precede every parse/allocation.
        check_workspace(workspace)
    record = _decode_record_document(raw, record_id=record_id, sequence=sequence,
        max_bytes=document_limit(bounds), payload_max_bytes=bounds.max_row_bytes,
        metadata_max_bytes=bounds.max_control_bytes)
    return _validate_record(record)


def validate_record_document(raw, *, record_id, sequence, bounds, resident_bytes=None, retained=0):
    """Fully validate original record bytes without retaining a frozen row.

    Uses the same pre-allocation workspace, typed decoder, canonical checks
    and metadata constructor as normal reads. No row or authority is returned.
    """
    admit_document(raw, bounds, resident_bytes=resident_bytes, retained=retained)
    _decode_record_document(raw, record_id=record_id, sequence=sequence,
        max_bytes=document_limit(bounds), payload_max_bytes=bounds.max_row_bytes,
        metadata_max_bytes=bounds.max_control_bytes, _validate_only=True)

class _RecordFrameParts:
    """One invocation's original fragments, optionally written as one small row.

    The default iterator keeps the original 512-byte encoding workspace. Only
    the terminal's current owner can admit the additional single-row peak after
    a block switch has flushed; this carries no reusable allocation or cache.
    """
    __slots__ = ('_record', '_bounds', '_raw', '_suffix', '_size', '_native',
                 '_metadata', '_chunks', '_started')

    def __init__(self, record, bounds, raw, suffix, size, native, metadata):
        self._record, self._bounds = record, bounds
        self._raw, self._suffix, self._size = raw, suffix, size
        self._native, self._metadata = native, metadata
        self._started = False
        self._chunks = self._original_chunks(raw, suffix)

    @staticmethod
    def _original_chunks(raw, suffix):
        yield b'{"document":"'
        for offset in range(0, len(raw), 512):
            yield raw[offset:offset + 512].replace(b'\\', b'\\\\').replace(b'"', b'\\"')
        yield suffix

    def __iter__(self):
        return self

    def __next__(self):
        self._started = True
        if self._chunks is None:
            raise StopIteration
        try:
            return next(self._chunks)
        except StopIteration:
            self.close()
            raise

    def coalesce(self, record, bounds, *, size, max_write_bytes, admit):
        if (self._started or self._chunks is None or self._record is not record
                or self._bounds is not bounds or type(self._raw) is not bytes
                or size != self._size or size > min(16384, max_write_bytes)):
            return None
        # Count original native/provenance objects and document, held suffix,
        # both replace/concatenation temporaries and the final joined row.
        # This conservatively covers the previous fragment too. No large
        # escape/join allocation occurs until the current owner returns True.
        workspace = self._native + len(self._raw) + self._metadata + 3 * size + 4096
        if not admit(workspace, record):
            return None
        _admit(workspace, resident_limit(bounds, None), native_basis=_native_basis(record.inline,bounds))
        escaped = raw = None
        try:
            escaped = self._raw.replace(b'\\', b'\\\\').replace(b'"', b'\\"')
            raw = b'{"document":"' + escaped + self._suffix
            if len(raw) != size:
                raise DataflowError('CORRUPT_ARTIFACT', 'record frame differs from measured size')
            self.close()
            return raw
        finally:
            # An error may preserve this frame through its traceback. Keep
            # no additional escaped/joined copies beyond the admitted call.
            del escaped, raw

    def close(self):
        chunks, self._chunks = self._chunks, None
        if chunks is not None:
            chunks.close()
        self._record = self._raw = self._suffix = None

def coalesce_frame_parts(parts, record, bounds, *, size, max_write_bytes, admit):
    """Coalesce only the original unconsumed frame after its owner's admission.

    Ineligible streams and denied admission return None without advancing or
    closing the stream. No replacement encoding or reusable grant is created.
    """
    if (type(parts) is not _RecordFrameParts or type(size) is not int or size < 0
            or type(max_write_bytes) is not int or max_write_bytes < 0):
        return None
    return parts.coalesce(record, bounds, size=size, max_write_bytes=max_write_bytes, admit=admit)

def frame_parts(record, bounds, *, resident_bytes=None, target=None, raw=None, retained=0, newline=True):
    """Return exact size and a one-use bounded stream of the OLD JSONL bytes."""
    if raw is None:
        raw = encode_document(record, bounds, resident_bytes=resident_bytes, retained=retained)
    else:
        admit_encoded_record(record, raw, bounds, resident_bytes=resident_bytes, retained=retained)
    from demiflow.execution.contracts.recovery_contract import document
    metadata = {'record_id':record.record_id, 'sequence':record.sequence}
    if target is not None: metadata['target'] = target
    meta_size, meta_memory = _json_shape(metadata, bounds.max_control_bytes)
    # The iterator pins the original Record as well as its outer frame shell.
    meta_memory += _json_shape(_record_metadata(record), bounds.max_control_bytes)[1]
    escaped = len(raw) + raw.count(b'\\') + raw.count(b'"')
    size = len(b'{"document":"') + escaped + 2 + meta_size - 1 + int(newline)
    if size > line_limit(bounds): _frame_budget_error('record JSONL frame exceeds its frame bound')
    native = _record_native_bytes(record, bounds)
    native += record_material_resident_bytes(record)
    # At most two escape replacements and the previous yielded fragment
    # coexist. Small documents never allocate a full 512-byte slice.
    escape_workspace = 1024 + 6 * min(512, len(raw))
    _admit(retained + native + len(raw) + meta_memory + escape_workspace,
           resident_limit(bounds, resident_bytes), retained=retained,
           native_basis=_native_basis(record.inline,bounds,maximum=resident_limit(bounds,resident_bytes)))
    suffix = b'",' + document(metadata, bounds.max_control_bytes)[1:] + (b'\n' if newline else b'')
    return size, _RecordFrameParts(record, bounds, raw, suffix, size, native, meta_memory)

def encode_frame(record, bounds, *, resident_bytes=None, target=None, retained=0):
    size, chunks = frame_parts(record, bounds, resident_bytes=resident_bytes, target=target, retained=retained)
    try:
        # Fragments already own the measured body/metadata and encoded document.
        # Escaped pieces and the joined frame coexist until the iterator closes.
        # Join materializes one bounded fragment list plus the final bytes.
        # Include the still-held source document and each fragment's header
        # and list slot instead of charging a full escape buffer per tiny row.
        fragments = 2 + (len(chunks._raw) + 511) // 512
        workspace = (2 * size + len(chunks._raw) + 64 * fragments + 1024
                     + chunks._native + chunks._metadata)
        _admit(retained + workspace, resident_limit(bounds, resident_bytes), retained=retained,
               native_basis=_native_basis(record.inline,bounds,maximum=resident_limit(bounds,resident_bytes)))
        return b''.join(chunks)
    finally:
        chunks.close()

def _frame_fields_match(item, expected, finite):
    # None is used only by the read-only dependency consumer: the original
    # record carriers permit the closed optional routing field. Execution
    # readers retain their exact finite/non-finite field sets.
    return (type(item) is dict and (set(item) == expected or
            finite is None and set(item) == expected | {'target'} and type(item['target']) is str))


def decode_frame(line, bounds, *, resident_bytes=None, retained=0, finite=False, newline=True):
    if (type(line) is not bytes or len(line) > line_limit(bounds)
            or newline and not line.endswith(b'\n')):
        _frame_budget_error('stored record frame exceeds its bound or is truncated')
    fast = _decode_canonical_outer(line, bounds, resident_bytes=resident_bytes, retained=retained, finite=finite)
    if fast is not None:
        return fast
    _admit(retained + raw_workspace(line, typed=False), resident_limit(bounds, resident_bytes), retained=retained)
    try:
        item = json.loads(line)
    except (ValueError, UnicodeError) as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'invalid record frame JSON') from exc
    expected = {'record_id','sequence','document'} | ({'target'} if finite else set())
    if (not _frame_fields_match(item, expected, finite)
            or type(item['document']) is not str):
        raise DataflowError('CORRUPT_ARTIFACT', 'invalid record frame fields')
    metadata = {key:value for key,value in item.items() if key != 'document'}
    _json_shape(metadata, bounds.max_control_bytes)
    raw_size = len(item['document']) if item['document'].isascii() else 4 * len(item['document'])
    _admit(retained + len(line) + sys.getsizeof(item['document']) + raw_size + 1024,
           resident_limit(bounds, resident_bytes), retained=retained)
    raw = item.pop('document').encode('utf-8')
    if len(raw) > document_limit(bounds): _frame_budget_error('record document exceeds its frame bound')
    return raw, item

_OUTER_SPECIAL = re.compile(rb'["\\]')

def _decode_native_outer(line, bounds, *, resident_bytes, retained, finite):
    """Use the native string decoder only when its copies fit the same grant.

    The delimiter is a candidate, never proof of a JSON boundary. Loading the
    whole quoted slice must confirm exactly one string; unsupported spellings
    and insufficient conservative room keep the existing precise reader.
    """
    prefix = b'{"document":"'
    if not line.startswith(prefix):
        return None
    end = line.find(b'","record_id":', len(prefix))
    if end < 0:
        return None
    quoted_size = end - len(prefix) + 2  # Includes both JSON quotes.
    tail_size = len(line) - end - 1  # The original suffix plus its opening '{'.
    if tail_size > bounds.max_control_bytes + 1:
        return None
    maximum = resident_limit(bounds, resident_bytes)
    # json.loads(bytes) can retain quoted bytes Q, a 4Q Unicode input and a
    # 4Q decoded Unicode string together. Ten Q plus fixed slack covers that
    # peak, then the smaller string->UTF-8 peak. The original line stays live.
    # Four T only admits constructing the tail, not parsing its object tree.
    base = retained + len(line) + 10 * quoted_size + 4096
    if base + 4 * tail_size > maximum:
        return None
    try:
        _admit(base + 4 * tail_size, maximum, retained=retained)
    except DataflowError as error:
        if error.code != 'BUDGET_EXCEEDED':
            raise
        return None  # Even the bounded tail is allocated only after admission.
    tail = b'{' + line[end + 2:]
    workspace = raw_workspace(tail, typed=False)
    if base + workspace > maximum:
        return None
    try:
        _admit(base + workspace, maximum, retained=retained)
    except DataflowError as error:
        if error.code != 'BUDGET_EXCEEDED':
            raise
        # The original caller's live owners may leave less room than this
        # codec's own grant. No quoted string/body has been allocated yet;
        # the canonical decoder will admit its smaller actual peak afresh.
        return None
    quoted = line[len(prefix) - 1:end + 1]
    try:
        decoded = json.loads(quoted)
    except (ValueError, UnicodeError):
        return None
    del quoted
    if type(decoded) is not str:
        return None
    try:
        raw = decoded.encode('utf-8')
    except UnicodeError:
        return None
    del decoded
    if len(raw) > document_limit(bounds):
        _frame_budget_error('record document exceeds its frame bound')
    # The admitted tail workspace includes its input, text and object tree;
    # the original line and decoded business document remain resident too.
    try:
        item = json.loads(tail)
    except (ValueError, UnicodeError) as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'invalid record frame metadata') from exc
    expected = {'record_id', 'sequence'} | ({'target'} if finite else set())
    if not _frame_fields_match(item, expected, finite):
        raise DataflowError('CORRUPT_ARTIFACT', 'invalid record frame fields')
    _json_shape(item, bounds.max_control_bytes)
    return raw, item

def _decode_canonical_outer(line, bounds, *, resident_bytes, retained, finite):
    """Unescape the old canonical document string without a full text copy.

    Older noncanonical-but-valid outer JSON retains its original parser path.
    This fast path only accepts the exact writer prefix and its two escapes;
    the inner typed codec still performs all original canonical validation.
    """
    native = _decode_native_outer(line, bounds, resident_bytes=resident_bytes, retained=retained, finite=finite)
    if native is not None:
        return native
    prefix = b'{"document":"'
    if not line.startswith(prefix): return None
    start = cursor = len(prefix)
    decoded_size = 0
    while True:
        match = _OUTER_SPECIAL.search(line, cursor)
        if match is None: return None
        index = match.start()
        decoded_size += index - cursor
        if line[index] == 34:
            end = index
            break
        if index + 1 >= len(line) or line[index + 1] not in (34, 92): return None
        decoded_size += 1
        cursor = index + 2
    if decoded_size > document_limit(bounds): _frame_budget_error('record document exceeds its frame bound')
    if line[end + 1:end + 2] != b',': return None
    tail_size = len(line) - end - 2
    if tail_size + 1 > bounds.max_control_bytes + 1:
        _frame_budget_error('record metadata exceeds control byte budget')
    # A bytearray and its returned bytes coexist; suffix metadata is bounded
    # independently and parsed before exposing any business document.
    _admit(retained + len(line) + 2 * decoded_size + 4 * tail_size + 2048,
           resident_limit(bounds, resident_bytes), retained=retained)
    tail = b'{' + line[end + 2:]
    _admit(retained + len(line) + 2 * decoded_size + raw_workspace(tail, typed=False),
           resident_limit(bounds, resident_bytes), retained=retained)
    try: item = json.loads(tail)
    except (ValueError, UnicodeError) as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'invalid record frame metadata') from exc
    expected = {'record_id','sequence'} | ({'target'} if finite else set())
    if not _frame_fields_match(item, expected, finite):
        raise DataflowError('CORRUPT_ARTIFACT', 'invalid record frame fields')
    _json_shape(item, bounds.max_control_bytes)
    del tail
    output = bytearray(decoded_size)
    cursor, offset = start, 0
    view = memoryview(line)
    destination = memoryview(output)
    while cursor < end:
        match = _OUTER_SPECIAL.search(line, cursor, end)
        index = end if match is None else match.start()
        count = index - cursor
        destination[offset:offset + count] = view[cursor:index]
        offset += count
        if index == end: break
        output[offset] = line[index + 1]
        offset += 1
        cursor = index + 2
    return bytes(output), item


_MAGIC = b'DFARROW1'

_HEADER = struct.Struct('!I')

_MAX_ROWS = 256

def is_arrow_record(record):
    return record.payload_ref is not None and record.payload_ref.media_type in ARROW_MEDIA_TYPES

def _arrow_error(message):
    raise DataflowError('CORRUPT_ARTIFACT', message)

_INTEGER_UPPER = 48

def _binary_upper(n, size):
    return 32 * n + 4 * ((size + 2) // 3)

def _value_upper(array, *, depth=0):
    """Typed-row JSON upper bound from Arrow types/buffers, never Python rows.

    Unknown types and oversized structures use the original exact row codec.
    Scalar conversions below are only list offsets / aggregate validity bits.
    """
    import pyarrow as pa
    import pyarrow.compute as pc
    n, kind = len(array), array.type
    if depth > 24 or n > 65536:
        return None
    if pa.types.is_null(kind):
        return 16 * n
    if pa.types.is_boolean(kind) or pa.types.is_integer(kind):
        return _INTEGER_UPPER * n
    if pa.types.is_floating(kind):
        if n and pc.any(pc.invert(pc.is_finite(array))).as_py():
            return None  # Preserve the original nonfinite validation.
        return 64 * n
    if pa.types.is_string(kind) or pa.types.is_large_string(kind):
        return 32 * n + 6 * array.nbytes
    if pa.types.is_binary(kind) or pa.types.is_large_binary(kind) or pa.types.is_fixed_size_binary(kind):
        return _binary_upper(n, array.nbytes)
    if pa.types.is_struct(kind):
        total = 32 * n
        for index, field in enumerate(kind):
            value = _value_upper(array.field(index), depth=depth + 1)
            if value is None:
                return None
            total += n * (len(json.dumps(field.name, ensure_ascii=False).encode()) + 8) + value
        return total
    if pa.types.is_list(kind) or pa.types.is_large_list(kind):
        first = array.offsets[0].as_py()
        last = array.offsets[-1].as_py()
        value = _value_upper(array.values.slice(first, last - first), depth=depth + 1)
        return None if value is None else 32 * n + value
    if pa.types.is_fixed_size_list(kind):
        child = array.values.slice(array.offset * kind.list_size, n * kind.list_size)
        value = _value_upper(child, depth=depth + 1)
        return None if value is None else 32 * n + value
    return None

def _row_upper(fields):
    total = 32
    for field, value in fields:
        if value is None:
            return None
        total += len(json.dumps(field.name, ensure_ascii=False).encode()) + 8 + value
    return total

def row_upper(batch, index):
    return _row_upper((field, _value_upper(column.slice(index, 1)))
                      for field, column in zip(batch.schema, batch.columns))

def fixed_row_upper(schema):
    """Bound an unprojected flat Arrow row without allocating any value buffers."""
    import pyarrow as pa
    if schema.metadata or len(schema) + 1 > _MAX_NODES:
        return None
    def upper(field):
        if field.metadata:
            return None
        kind = field.type
        if pa.types.is_boolean(kind) or pa.types.is_integer(kind):
            return _INTEGER_UPPER
        if pa.types.is_fixed_size_binary(kind):
            return _binary_upper(1, kind.byte_width + 1)  # include a possible validity byte
        return None  # Unknown length, nested structure or value-dependent conversion.
    return _row_upper((field, upper(field)) for field in schema)

def _resident_budget(bounds, assignment=None):
    resident = bounds.max_resident_bytes
    if assignment is not None:
        stages = getattr(assignment, 'stages', ())
        for stage in stages:
            resident = min(resident, stage.profile.requests['memory_bytes'])
    return resident

def _window(bounds, assignment=None):
    resident = _resident_budget(bounds, assignment)
    # Source input + IPC encoding + authenticated read + prior yielded batch,
    # and downstream row conversion may coexist. Keep explicit finite headroom.
    return max(0, min(bounds.max_batch_bytes // 8, resident // 32))

def arrow_payload_budget(bounds, assignment=None):
    """Return the original encoded window and resident ceiling, without IO."""
    return _window(bounds, assignment), _resident_budget(bounds, assignment)

@dataclass(frozen=True)
class ArrowPayload:
    ref: object
    encoded_bytes: int

_UTF8_STRING_ESCAPE = re.compile(rb'["\\\x00-\x1f]')

def _mapped_value_size(value, maximum, depth=1, count=None):
    """Measure one original Arrow scalar with the same row structure budget."""
    import pyarrow as pa
    count = [1] if count is None else count
    count[0] += 1
    if count[0] > _MAX_NODES or depth > _MAX_DEPTH:
        raise DataflowError('BUDGET_EXCEEDED', 'record structure exceeds depth/node budget')
    if not value.is_valid:
        return 12
    dtype = value.type
    if pa.types.is_binary(dtype) or pa.types.is_large_binary(dtype) or pa.types.is_fixed_size_binary(dtype):
        return 20 + 4 * ((value.as_buffer().size + 2) // 3)
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        # Count JSON escapes in UTF-8; regular expression scanning stays in C
        # for unescaped long strings. json_string_size uses the same escapes.
        buf = memoryview(value.as_buffer()).cast('B')
        size = len(buf) + 2
        for match in _UTF8_STRING_ESCAPE.finditer(buf):
            char = buf[match.start()]
            size += 1 if char in b'\"\\\b\f\n\r\t' else 5
        return 16 + size
    if pa.types.is_struct(dtype):
        return _mapped_mapping_size(((field.name, value[field.name]) for field in dtype), maximum, depth, count)
    if pa.types.is_list(dtype) or pa.types.is_large_list(dtype) or pa.types.is_fixed_size_list(dtype):
        values = value.values
        return 19 + max(0, len(values) - 1) + sum(_mapped_value_size(v, maximum, depth + 1, count) for v in values)
    return _typed_shape(value.as_py(), maximum, need="encoded")[0]


def _mapped_mapping_size(fields, maximum, depth=0, count=None):
    count = [1] if count is None else count
    size = 18
    for ordinal, (name, value) in enumerate(fields):
        size += int(ordinal > 0) + 3 + _string_size(name) + _mapped_value_size(value, maximum, depth + 1, count)
    return size


def mapped_row_bytes(batch, index, maximum):
    """Exact tagged-row size without constructing a row or copying binary values."""
    return _mapped_mapping_size(((field.name, column[index]) for field, column
        in zip(batch.schema, batch.columns)), maximum)

def mapped_member(record_id, position):
    from demiflow.execution.contracts.dataflow_codec import _thaw_json as thaw_control_json
    from demiflow.execution.contracts.recovery_contract import identity
    return identity([record_id, thaw_control_json(position)])

def _uncompressed_ipc(buffer, bounds):
    """Inspect bounded IPC messages before Arrow can allocate decoded arrays.

    Our writer emits schema + one uncompressed record batch, no dictionaries.
    The FlatBuffer check reads only Message.header and RecordBatch.compression
    slots; a compressed/custom carrier is not part of this MIME contract.
    """
    import pyarrow as pa
    source = pa.BufferReader(buffer)
    messages = pa.ipc.MessageReader.open_stream(source)
    schema, record = messages.read_next_message(), messages.read_next_message()
    if schema.type != 'schema' or record.type != 'record batch':
        _arrow_error('Arrow carrier requires schema and one record batch')
    try:
        messages.read_next_message()
    except StopIteration:
        pass
    else:
        _arrow_error('Arrow carrier contains extra IPC messages')
    # Arrow stops at its EOS marker even when the object has another body
    # after it. The original artifact contract covers the entire IPC body.
    if source.tell() != buffer.size:
        _arrow_error('Arrow carrier contains trailing bytes')
    for message in (schema, record):
        if message.metadata.size > min(65536, bounds.max_control_bytes):
            _arrow_error('Arrow IPC metadata exceeds decode bound')
    metadata = memoryview(record.metadata)
    def field(table, index):
        if not 0 <= table <= len(metadata)-4:
            _arrow_error('invalid Arrow IPC table')
        vtable = table - struct.unpack_from('<i', metadata, table)[0]
        if not 0 <= vtable <= len(metadata)-4:
            _arrow_error('invalid Arrow IPC vtable')
        size = struct.unpack_from('<H', metadata, vtable)[0]
        slot = 4 + 2*index
        if slot + 2 > size:
            return None
        offset = struct.unpack_from('<H', metadata, vtable+slot)[0]
        return table+offset if offset else None
    try:
        root = struct.unpack_from('<I', metadata, 0)[0]
        pointer = field(root, 2)  # org.apache.arrow.flatbuf.Message.header
        if pointer is None:
            _arrow_error('Arrow IPC message lacks record header')
        table = pointer + struct.unpack_from('<I', metadata, pointer)[0]
        if field(table, 3) is not None:  # RecordBatch.compression
            _arrow_error('compressed Arrow IPC is not an admitted batch carrier')
    except (struct.error, IndexError) as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'invalid Arrow IPC record header') from exc


def _error(message):
    return DataflowError('BUDGET_EXCEEDED', 'batch conversion admission: ' + message)

def is_lance_blob_type(dtype):
    """A single known native extension; arbitrary user hooks remain refused."""
    if type(dtype).__module__ != 'lance.blob' or type(dtype).__name__ != 'BlobType':
        return False
    from lance.blob import BlobType
    if type(dtype) is not BlobType:
        return False
    import pyarrow as pa
    fields = tuple(dtype.storage_type)
    expected = (('data', pa.large_binary()), ('uri', pa.string()),
                ('position', pa.uint64()), ('size', pa.uint64()))
    return (len(fields) in (2, 4)
            and all(field.name == name and field.type == kind
                    for field, (name, kind) in zip(fields, expected))
            and all(field.nullable for field in fields[:2]))

def _blob_storage_value(value):
    # Match the native blob constructor without reading a URI or copying bytes.
    if value is None or type(value) is dict:
        return value
    if type(value) is bytes:
        return {'data':value, 'uri':None, 'position':None, 'size':None}
    if type(value) is str:
        return {'data':None, 'uri':value, 'position':None, 'size':None}
    raise TypeError('Lance blob value requires bytes, URI, native storage dict or None')

def _builtin_storage(dtype):
    """Known native storage layouts; never invoke a user extension hook."""
    import pyarrow as pa
    known = tuple(getattr(pa, name) for name in (
        'JsonType', 'UuidType', 'Bool8Type', 'FixedShapeTensorType', 'OpaqueType')
                  if hasattr(pa, name))
    return dtype.storage_type if type(dtype) in known or is_lance_blob_type(dtype) else None

def _binary_size(value):
    if type(value) is bytes or type(value) is str and value.isascii():
        return len(value)
    if type(value) is str:
        # Exact UTF-8 length without allocating a temporary encoded payload.
        return sum(1 if ord(char) < 128 else 2 if ord(char) < 2048 else
                   3 if ord(char) < 65536 else 4 for char in value)
    raise TypeError('Arrow string/binary conversion requires str or bytes')

def writer_metadata_bytes(value):
    return sum(128 + 4 * (len(key) + len(item)) for key, item in (value or {}).items())

def writer_type_bytes(dtype, bounds, *, depth=0, count=None):
    """Schema/IPC descriptors only; array buffers have their own accounting."""
    count = [0] if count is None else count
    count[0] += 1
    if depth > min(16, bounds.max_depth) or count[0] > bounds.max_nodes:
        raise _error('native writer schema exceeds structural budget')
    import pyarrow as pa
    # Includes FlatBuffer field/type, validity/data buffer descriptors, record
    # message framing and alignment. Schema names/metadata are counted below.
    size = 512
    if isinstance(dtype, pa.BaseExtensionType):
        storage = _builtin_storage(dtype)
        if storage is None:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'unbounded writer extension metadata')
        size += writer_type_bytes(storage, bounds, depth=depth+1, count=count)
    elif pa.types.is_dictionary(dtype):
        size += writer_type_bytes(dtype.index_type, bounds, depth=depth+1, count=count)
        size += writer_type_bytes(dtype.value_type, bounds, depth=depth+1, count=count)
    else:
        for index in range(dtype.num_fields):
            field = dtype.field(index)
            size += 4 * len(field.name) + writer_metadata_bytes(field.metadata)
            size += writer_type_bytes(field.type, bounds, depth=depth+1, count=count)
    return size

@dataclass(frozen=True)
class _Column:
    count: int
    values: object  # Re-iterable factory over existing values; no flattened copy.
    implicit_nulls: int = 0

class _Admission:
    def __init__(self, rows, bounds, reserved_bytes=0, *, resident_workspace=False, writer_copies=0,
                 writer_metadata=False):
        if type(reserved_bytes) is not int or reserved_bytes < 0:
            raise DataflowError('INVALID_CONTRACT', 'conversion reserve must be a nonnegative integer')
        if (type(resident_workspace) is not bool or type(writer_copies) is not int or writer_copies < 0
                or type(writer_metadata) is not bool):
            raise DataflowError('INVALID_CONTRACT', 'invalid conversion workspace contract')
        self.maximum = bounds.max_resident_bytes - reserved_bytes
        if not resident_workspace:
            self.maximum = min(bounds.max_batch_bytes, self.maximum)
        self.writer_copies = writer_copies
        self.writer_metadata = writer_metadata
        self.writer_overhead = io.DEFAULT_BUFFER_SIZE + 2048 if writer_metadata else 0
        self.buffers = self.builder = 0
        self.depth = min(16, bounds.max_depth)
        self.max_types = bounds.max_nodes
        self.types = self.visits = 0
        self.retained = sys.getsizeof(rows)
        for row in rows:
            self.retained += check_size(row, bounds.max_row_bytes)
            self.check(0)
        self.check(0)

    def check(self, extra):
        if self.retained + extra + self.writer_copies * self.buffers + self.writer_overhead > self.maximum:
            raise _error('input and conversion workspace exceed byte budget')

    def visit(self, depth):
        self.visits += 1
        if depth > self.depth or self.visits > max(1, self.maximum // 8):
            raise _error('value traversal exceeds structural budget')

    def buffer(self, size):
        if size < 0 or size > self.maximum:
            raise _error('declared buffer exceeds byte budget')
        if size:
            # Arrow builders grow geometrically, with 64-byte minimum alignment.
            # Reserve the old allocation, its replacement and final compaction
            # per buffer, including fixed-width allocations for null values.
            capacity = 1 << (max(64, size) - 1).bit_length()
            self.buffers += capacity
            self.builder += capacity * 3
        self.check(self.builder)

    def arrow(self, column, dtype, depth=0):
        import pyarrow as pa
        self.types += 1
        if depth > self.depth or self.types > self.max_types:
            raise _error('Arrow type traversal exceeds structural budget')
        self.builder += 256  # bounded builder/type bookkeeping per array
        self.check(self.builder)
        n = column.count
        if pa.types.is_null(dtype):
            return
        if isinstance(dtype, pa.BaseExtensionType):
            storage = _builtin_storage(dtype)
            if storage is not None:
                # Keep known native storage declarations, including empty
                # and null-only typed columns, on the real constructor.
                if is_lance_blob_type(dtype):
                    original = column
                    column = _Column(n, lambda: (_blob_storage_value(value)
                                                  for value in original.values()), column.implicit_nulls)
                    # Native blob_array holds five pointer lists, a null mask,
                    # optional Blob wrappers and per-column constructor lists.
                    self.builder += 512 * n
                    self.check(self.builder)
                self.arrow(column, storage, depth + 1)
                return
            raise DataflowError('UNSUPPORTED_CAPABILITY',
                'batch conversion admission cannot bound Arrow extension type ' + str(dtype))
        self.buffer((n + 7) // 8)
        if pa.types.is_run_end_encoded(dtype):
            # No compression-rate assumption: at most one run per logical row.
            self.arrow(_Column(n, lambda: iter(()), n), dtype.run_end_type, depth + 1)
            self.arrow(column, dtype.value_type, depth + 1)
            return
        if pa.types.is_string_view(dtype) or pa.types.is_binary_view(dtype):
            if self.writer_metadata:
                # A view can own a distinct variadic data buffer per value;
                # IPC includes each descriptor, even for nested view columns.
                self.writer_overhead += 64 * n
                self.check(self.builder)
            self.buffer((max(32, n) if n else 0) * 16)
            # StringHeapBuilder packs non-inline (>12-byte) values into 32KiB
            # blocks, or one larger block for an oversized value. Account for
            # each old block and its compacted replacement before the next one.
            held = allocated = span = used = peak = blocks = 0
            for value in column.values():
                self.visit(depth)
                if value is None:
                    continue
                size = _binary_size(value)
                if size <= 12:
                    continue
                if size > span - used:
                    if allocated and used < span:
                        compact = ((used + 63) // 64) * 64
                        peak = max(peak, held + compact)
                        held += compact - allocated
                    span, used = max(32768, size), 0
                    allocated = ((span + 63) // 64) * 64
                    held += allocated
                    blocks += 1
                    peak = max(peak, held)
                used += size
                self.check(self.builder + peak + blocks * 64)
            if allocated and used < span:
                peak = max(peak, held + ((used + 63) // 64) * 64)
                held += ((used + 63) // 64) * 64 - allocated
            self.buffers += held
            self.builder += peak + blocks * 64
            self.check(self.builder)
            return
        if pa.types.is_dictionary(dtype):
            self.buffer((max(32, n) if n else 0) * dtype.index_type.bit_width // 8)
            self.buffer(n * 64)  # dictionary memo/index; never assume duplicates
            self.arrow(column, dtype.value_type, depth + 1)
            return
        try:
            bits = dtype.bit_width
        except (ValueError, AttributeError):
            bits = None
        if bits is not None:
            # Primitive builders have kMinBuilderCapacity=32. Fixed binary
            # builders reserve the byte width directly (not 32 huge values).
            capacity = n if pa.types.is_fixed_size_binary(dtype) else max(32, n) if n else 0
            self.buffer((capacity * bits + 7) // 8)
            return
        if any(test(dtype) for test in (pa.types.is_string, pa.types.is_large_string,
                                       pa.types.is_binary, pa.types.is_large_binary)):
            width = 8 if pa.types.is_large_string(dtype) or pa.types.is_large_binary(dtype) else 4
            # BinaryBuilder reserves offsets for the actual input length;
            # primitive builders' minimum of 32 values does not apply here.
            self.buffer((n + 1) * width)
            size = capacity = peak = 0
            for value in column.values():
                self.visit(depth)
                if value is None:
                    continue
                size += _binary_size(value)
                if size > capacity:
                    # Pinned Arrow BufferBuilder::GrowByFactor doubles the
                    # previous capacity or uses this larger request, then
                    # aligns to 64 bytes. A large first value is not rounded
                    # up to a power of two. Old/new coexist during realloc.
                    grown = ((max(size, 2 * capacity) + 63) // 64) * 64
                    peak = max(peak, capacity + grown)
                    capacity = grown
                self.check(self.builder + peak)
            compact = ((size + 63) // 64) * 64
            if compact < capacity:
                peak = max(peak, capacity + compact)
            self.buffers += compact
            self.builder += peak
            self.check(self.builder)
            return
        if pa.types.is_struct(dtype):
            for index, field in enumerate(dtype):
                def values(index=index, name=field.name):
                    for value in column.values():
                        if value is None:
                            yield None
                        elif type(value) is dict:
                            yield value.get(name)
                        elif type(value) in (tuple, list):
                            yield value[index] if index < len(value) else None
                        else:
                            raise TypeError('Arrow struct conversion requires dict or tuple')
                self.arrow(_Column(n, values, column.implicit_nulls), field.type, depth + 1)
            return
        if pa.types.is_map(dtype):
            self.buffer((n + 1) * 4)
            def pairs():
                for value in column.values():
                    if value is not None:
                        yield from value.items() if type(value) is dict else value
            count = 0
            for _ in pairs():
                self.visit(depth)
                count += 1
            self.arrow(_Column(count, lambda: (pair[0] for pair in pairs())), dtype.key_type, depth + 1)
            self.arrow(_Column(count, lambda: (pair[1] for pair in pairs())), dtype.item_type, depth + 1)
            return
        if (pa.types.is_list(dtype) or pa.types.is_large_list(dtype) or pa.types.is_fixed_size_list(dtype)
                or pa.types.is_list_view(dtype) or pa.types.is_large_list_view(dtype)):
            fixed = pa.types.is_fixed_size_list(dtype)
            if pa.types.is_list_view(dtype) or pa.types.is_large_list_view(dtype):
                width = 8 if pa.types.is_large_list_view(dtype) else 4
                self.buffer(n * width)  # offsets
                self.buffer(n * width)  # sizes (views have no trailing offset)
            elif not fixed:
                self.buffer((n + 1) * (8 if pa.types.is_large_list(dtype) else 4))
            count = implicit = 0
            if fixed:
                implicit = column.implicit_nulls * dtype.list_size
            for value in column.values():
                self.visit(depth)
                if value is None:
                    if fixed:
                        implicit += dtype.list_size
                elif type(value) in (tuple, list):
                    count += len(value)
                else:
                    raise TypeError('Arrow list conversion requires list or tuple')
            def children():
                for value in column.values():
                    if value is not None:
                        yield from value
            if fixed:
                # Even a malformed short explicit value must not make a large
                # declared child allocation invisible before Arrow rejects it.
                implicit += max(0, n * dtype.list_size - count - implicit)
            self.arrow(_Column(count + implicit, children, implicit), dtype.value_type, depth + 1)
            return
        raise DataflowError('UNSUPPORTED_CAPABILITY',
            'batch conversion admission cannot bound Arrow layout ' + str(dtype))

    def boxed(self, value, depth=0):
        """Conservative Python object output, including Pandas nested objects."""
        self.visit(depth)
        if value is None:
            return 16
        if type(value) in (bool, int, float):
            return max(128, sys.getsizeof(value))
        if type(value) in (str, bytes):
            return sys.getsizeof(value) + 64
        if type(value) in (list, tuple, set, frozenset):
            size = 128 + 8 * len(value)
            for child in value:
                size += self.boxed(child, depth + 1)
                self.check(size)
            return size
        if type(value) is dict:
            size = 256 + 64 * len(value)
            for key, child in value.items():
                size += self.boxed(key, depth + 1) + self.boxed(child, depth + 1)
                self.check(size)
            return size
        # check_size already admitted the closed temporal/Decimal scalar domain.
        return 256 + check_size(value, self.maximum)

    def numpy(self, column):
        import numpy as np
        def value_shape(value, depth=0):
            self.visit(depth)
            if type(value) in (list, tuple):
                shape, dtype = common(iter(value), depth + 1)
                return (len(value), *shape), dtype
            if value is None or type(value) in (dict, set, frozenset):
                return (), np.dtype('object')
            if type(value) is bool:
                return (), np.dtype('bool')
            if type(value) is int:
                kind = 'int64' if -(2**63) <= value < 2**63 else 'uint64' if 0 <= value < 2**64 else 'object'
                return (), np.dtype(kind)
            if type(value) is float:
                return (), np.dtype('float64')
            if type(value) is str:
                return (), np.dtype('U' + str(max(1, len(value))))
            if type(value) is bytes:
                return (), np.dtype('S' + str(max(1, len(value))))
            return (), np.dtype('object')
        def common(values, depth):
            shape = dtype = None
            for value in values:
                child_shape, child_dtype = value_shape(value, depth)
                if shape is not None and child_shape != shape:
                    raise ValueError('setting an array element with a sequence: inhomogeneous shape')
                shape = child_shape
                dtype = child_dtype if dtype is None else np.promote_types(dtype, child_dtype)
            return shape or (), dtype if dtype is not None else np.dtype('float64')
        shape, dtype = common(column.values(), 0)
        count = column.count
        for dimension in shape:
            count *= dimension
        size = count * dtype.itemsize
        # Source column references, final ndarray and a conversion/cast buffer.
        # String promotion is included in dtype.itemsize, not average row width.
        return 256 + 8 * column.count + 2 * size

    def typed_boxed(self, value, dtype, depth=0):
        """Pandas objects after declared Arrow coercions, including nested ones."""
        import pyarrow as pa
        self.visit(depth)
        if value is None:
            return 16
        storage = _builtin_storage(dtype)
        if storage is not None:
            if is_lance_blob_type(dtype):
                value = _blob_storage_value(value)
            return self.typed_boxed(value, storage, depth + 1)
        if pa.types.is_dictionary(dtype) or pa.types.is_run_end_encoded(dtype):
            return self.typed_boxed(value, dtype.value_type, depth + 1)
        if pa.types.is_string(dtype) or pa.types.is_large_string(dtype) or pa.types.is_string_view(dtype):
            return 80 + 4 * len(value) if type(value) is bytes else self.boxed(value, depth)
        if (pa.types.is_binary(dtype) or pa.types.is_large_binary(dtype)
                or pa.types.is_fixed_size_binary(dtype) or pa.types.is_binary_view(dtype)):
            return 48 + 4 * len(value) if type(value) is str else self.boxed(value, depth)
        if pa.types.is_struct(dtype):
            size = 256 + len(dtype) * 64
            for index, field in enumerate(dtype):
                child = value.get(field.name) if type(value) is dict else value[index]
                size += self.boxed(field.name, depth + 1) + self.typed_boxed(child, field.type, depth + 1)
                self.check(size)
            return size
        if (pa.types.is_list(dtype) or pa.types.is_large_list(dtype) or pa.types.is_fixed_size_list(dtype)
                or pa.types.is_list_view(dtype) or pa.types.is_large_list_view(dtype)):
            size = 128 + 8 * len(value)
            for child in value:
                size += self.typed_boxed(child, dtype.value_type, depth + 1)
                self.check(size)
            return size
        if pa.types.is_map(dtype):
            size = 128 + 64 * len(value)
            for key, child in value.items() if type(value) is dict else value:
                size += self.typed_boxed(key, dtype.key_type, depth + 1)
                size += self.typed_boxed(child, dtype.item_type, depth + 1)
                self.check(size)
            return size
        return self.boxed(value, depth)

    def inference_guard(self, values, workspace):
        # Bound inferred type metadata before Arrow inspects it. The set is
        # limited by original max_nodes, not by unbounded business row count.
        seen = set()
        def visit(value, path=(), depth=0):
            self.visit(depth)
            if type(value) is dict:
                for name, child in value.items():
                    key = (*path, name)
                    seen.add(key)
                    if len(seen) > self.max_types:
                        raise _error('inferred Arrow schema exceeds structural budget')
                    self.check(workspace + len(seen) * 256)
                    visit(child, key, depth + 1)
            elif type(value) in (list, tuple):
                for child in value:
                    visit(child, (*path, None), depth + 1)
        for value in values:
            visit(value)

def admit_batch_conversion(rows, batch_format, *, schema, bounds, reserved_bytes=0,
                           resident_workspace=False, writer_copies=0, writer_metadata=False,
                           observe_writer_workspace=None):
    """Return the existing window after proving constructor workspace fits.

    Type inference (only when no schema was declared) creates type metadata from
    an admitted pointer list, never an Arrow/NumPy payload array. Known schemas
    remain unchanged and are passed directly to the actual constructor.
    """
    admission = _Admission(rows, bounds, reserved_bytes,
                           resident_workspace=resident_workspace, writer_copies=writer_copies,
                           writer_metadata=writer_metadata)
    if writer_metadata and schema is not None:
        admission.writer_overhead += writer_metadata_bytes(schema.metadata)
        admission.check(0)
    n = len(rows)
    fmt = 'numpy' if batch_format == 'default' else batch_format
    if fmt == 'list':
        return admission.retained, admission.maximum
    if fmt == 'numpy':
        # NumPy's existing terminal ignores Arrow schema and exposes the actual
        # row columns. A schema must not hide an additional allocating column.
        names = tuple(rows[0]) if rows else ()
    elif fmt == 'pandas' and schema is None:
        names = set()
        for row in rows:
            names.update(row)
            admission.check(len(names) * 256)
        names = tuple(names)
    else:
        names = tuple(schema.names) if schema is not None else tuple(rows[0]) if rows else ()
    if len(names) > bounds.max_nodes:
        raise _error('column count exceeds structural budget')
    if fmt == 'numpy':
        working = 0
        for name in names:
            working += admission.numpy(_Column(n, lambda name=name: (row[name] for row in rows)))
            admission.check(working)
        return admission.retained, admission.maximum
    if fmt not in ('pyarrow', 'pandas'):
        raise DataflowError('INVALID_CONTRACT', 'unsupported batch format')
    if fmt == 'pyarrow' or schema is not None:
        import pyarrow as pa
        for index, name in enumerate(names):
            column = _Column(n, lambda name=name: (row.get(name) for row in rows))
            if schema is not None:
                dtype = schema.field(index).type
            else:
                # This pointer-only inference workspace is gone before builders
                # start. No result array is created merely to estimate its size.
                admission.check(64 + 8 * n)
                values = list(column.values())
                admission.inference_guard(values, 64 + 8 * n)
                dtype = pa.infer_type(values)
                del values
            if writer_metadata:
                admission.writer_overhead += 4*len(name) + writer_type_bytes(dtype,bounds)
                if schema is not None:
                    admission.writer_overhead += writer_metadata_bytes(schema.field(index).metadata)
                admission.check(admission.builder)
            try:
                admission.arrow(column, dtype)
            except (TypeError, ValueError) as exc:
                raise type(exc)(
                    f"Schema mismatch on column '{name}': expected {dtype} ({exc})"
                ) from None
    if fmt == 'pandas':
        # Object staging, inferred/native column arrays, block consolidation and
        # index/column metadata remain live during construction. Typed conversion
        # additionally retains every Arrow buffer admitted above.
        working = 512 + len(names) * 256 + n * len(names) * 40
        for row in rows:
            for index, name in enumerate(names):
                value = row.get(name)
                working += (admission.boxed(value) if schema is None else
                            admission.typed_boxed(value, schema.field(index).type))
                admission.check(admission.builder + working)
        admission.check(admission.builder + working)
    else:
        admission.check(admission.builder)
    if observe_writer_workspace is not None:
        observe_writer_workspace(admission.writer_overhead)
    return admission.retained, admission.maximum


def canonical_record_json(value: Any) -> str:
    return json.dumps(
        thaw_record_value(value), ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    )

def record_identity(parts: Any) -> str:
    return hashlib.sha256(canonical_record_json(parts).encode("utf-8")).hexdigest()


def cast_allocation(table, schema):
    """Upper bound on new payload buffers, while the source remains resident.

    Equal types share their buffers. Reserve data and validity allocations at
    Arrow's 64-byte alignment for conversions, including nested arrays. Unknown
    allocation shapes fail before cast, never after an unbounded allocation.
    This is payload admission, not an RSS bound on Arrow's implementation.
    """
    import pyarrow as pa
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    def aligned(size):
        return ((size + 63) // 64) * 64
    def null_bound(target, n, depth):
        # An all-null source creates no variable payload, but Arrow may still
        # allocate validity, offsets and every nested fixed-width child buffer.
        # This proof reads types/counts only; it never constructs a null array.
        if depth > 16:
            raise RecoveryContractError('Arrow cast type depth exceeds admission budget')
        if pa.types.is_null(target):
            return 0
        if pa.types.is_dictionary(target) or isinstance(target, pa.ExtensionType):
            raise RecoveryContractError('Arrow null cast needs a bounded allocation contract for ' + str(target))
        validity = aligned((n + 7) // 8)
        if pa.types.is_fixed_size_binary(target):
            width = target.byte_width
            if type(width) is not int or width < 0:
                raise RecoveryContractError('Arrow cast binary width must be nonnegative')
            return validity + aligned(n * width)
        try:
            bits = target.bit_width
        except (ValueError, AttributeError):
            bits = None
        if bits is not None and bits < 0:
            raise RecoveryContractError('Arrow cast bit width must be nonnegative')
        if bits is not None:
            return validity + aligned((n * bits + 7) // 8)
        if pa.types.is_struct(target):
            return validity + sum(null_bound(field.type, n, depth + 1) for field in target)
        if pa.types.is_fixed_size_list(target):
            return validity + null_bound(target.value_type, n * target.list_size, depth + 1)
        if pa.types.is_list(target) or pa.types.is_large_list(target):
            width = 8 if pa.types.is_large_list(target) else 4
            return validity + aligned((n + 1) * width) + null_bound(target.value_type, 0, depth + 1)
        if any(check(target) for check in (pa.types.is_string, pa.types.is_large_string,
                                           pa.types.is_binary, pa.types.is_large_binary)):
            width = 8 if pa.types.is_large_string(target) or pa.types.is_large_binary(target) else 4
            return validity + aligned((n + 1) * width)
        raise RecoveryContractError('Arrow null cast needs a bounded allocation contract for ' + str(target))

    def bound(array, target, depth=0):
        if array.type == target:
            return 0
        if depth > 16:
            raise RecoveryContractError('Arrow cast type depth exceeds admission budget')
        n = len(array)
        if pa.types.is_null(array.type):
            return null_bound(target, n, depth)
        validity = aligned((n + 7) // 8)
        if pa.types.is_null(target):
            return 0
        if pa.types.is_fixed_size_binary(target):
            width = target.byte_width
            if type(width) is not int or width < 0:
                raise RecoveryContractError('Arrow cast binary width must be nonnegative')
            dictionary = (bound(array.dictionary, target, depth + 1)
                          if pa.types.is_dictionary(array.type) else 0)
            return validity + aligned(n * width) + dictionary
        try:
            bits = target.bit_width
        except (ValueError, AttributeError):
            bits = None
        if bits is not None and bits < 0:
            raise RecoveryContractError('Arrow cast bit width must be nonnegative')
        if bits is not None:
            dictionary = (bound(array.dictionary, target, depth + 1)
                          if pa.types.is_dictionary(array.type) else 0)
            return validity + aligned((n * bits + 7) // 8) + dictionary
        if pa.types.is_struct(target) and pa.types.is_struct(array.type):
            if (len(set(array.type.names)) != len(array.type.names)
                    or len(set(target.names)) != len(target.names)):
                raise RecoveryContractError('Arrow cast field mapping has no bounded allocation contract')
            # Arrow matches struct children by name. A missing nullable child
            # is a typed all-null array; reorder/drop shares only source fields.
            return validity + sum(bound(array.field(field.name), field.type, depth + 1)
                if field.name in array.type.names else null_bound(field.type, n, depth + 1)
                for field in target)
        if (pa.types.is_list(target) or pa.types.is_large_list(target)) and (
                pa.types.is_list(array.type) or pa.types.is_large_list(array.type)):
            width = 8 if pa.types.is_large_list(target) else 4
            return validity + aligned((n + 1) * width) + bound(array.values, target.value_type, depth + 1)
        binary = (pa.types.is_string, pa.types.is_large_string, pa.types.is_binary, pa.types.is_large_binary)
        if any(check(target) for check in binary):
            width = 8 if pa.types.is_large_string(target) or pa.types.is_large_binary(target) else 4
            if any(check(array.type) for check in binary) or pa.types.is_fixed_size_binary(array.type):
                data = array.get_total_buffer_size()
            elif (pa.types.is_integer(array.type) or pa.types.is_floating(array.type)
                  or pa.types.is_boolean(array.type) or pa.types.is_decimal(array.type)):
                data = n * 128  # bounded textual representation of primitive values
            else:
                raise RecoveryContractError('Arrow cast needs a bounded allocation contract for ' + str(target))
            return validity + aligned((n + 1) * width) + aligned(data)
        raise RecoveryContractError('Arrow cast needs a bounded allocation contract for ' + str(target))
    if table.schema.names != schema.names:
        raise RecoveryContractError('Arrow cast schema fields differ')
    return sum(bound(chunk, field.type) for column, field in zip(table.columns, schema)
               for chunk in column.chunks)


def dumps_row(row: object, *, max_bytes: int) -> bytes:
    return _encode_payload(row, max_bytes=max_bytes)

def loads_row(data: bytes) -> object:
    return _decode_payload(data, max_bytes=max(1, len(data)))

def loads_stored_row(data: bytes, media_type: str) -> object:
    """A row stored as an artifact: this row codec, or JSON written before rows used it."""
    if media_type == RECORD_MEDIA_TYPE:
        return loads_row(data)
    return json.loads(data)

def row_bytes(row: object, *, max_bytes: int) -> int:
    return len(dumps_row(row, max_bytes=max_bytes))

def input_row_bytes(record: Record) -> int:
    if record.inline is not None:
        return record.encoded_bytes
    if record.payload_ref is not None:
        if is_arrow_record(record):
            return record.encoded_bytes
        return record.payload_ref.size_bytes
    raise DataflowError("INVALID_CONTRACT", "record carries neither inline nor payload_ref")

def admit_receive(size, bounds, *, resident_bytes=None, retained=0):
    if type(size) is not int or not 0 <= size <= document_limit(bounds):
        _frame_budget_error('peer document exceeds frame byte bound')
    # Bytearray, returned bytes and one bounded recv fragment. The caller
    # separately retains prior decoded rows / outstanding producer buffers.
    _admit(retained + 2 * size + min(size, peer_chunk_bytes(bounds)) + 256,
           resident_limit(bounds, resident_bytes), retained=retained)

def peer_chunk_bytes(bounds):
    return max(1, min(65536, bounds.max_row_bytes // 4))


def encode_record(record: Record, bounds, *, resident_bytes=None, retained=0) -> bytes:
    # Preserve the original no-newline helper contract and exact JSON bytes.
    return encode_frame(record, bounds, resident_bytes=resident_bytes, retained=retained)[:-1]


RECORD_FRAMES_MEDIA_TYPE = 'application/x-demiflow-record-frames-v1'


def iter_record_frames(chunks, bounds, *, max_bytes, max_rows, resident_bytes=None, frame_call=None):
    """Decode the original JSONL frames incrementally, never a second framing.

    The media is concatenated ``encode_frame`` output, including each newline.
    Every item is the original complete Record (including material_refs and
    payload_ref); outer artifact digest verification remains the store owner's.
    Callers must exhaust the iterator before trusting the enclosing artifact.
    An optional frame_call(function, *args, retained=0, **kwargs) runs each
    allocation/codec operation under the caller's existing physical workspace;
    it must merge that local retained amount with other live owners. The caller
    still owns admission of the incoming chunks themselves.
    """
    yield from _iter_record_frame_values(chunks, bounds, max_bytes=max_bytes, max_rows=max_rows,
        resident_bytes=resident_bytes, frame_call=frame_call, decode=decode_document,
        maximum_line=line_limit(bounds), finite=False)


def _decode_record_dependencies(raw, *, record_id, sequence, bounds, resident_bytes=None, retained=0):
    """Read only closed envelope edges; leave the business codec tree opaque."""
    if type(raw) is not bytes or len(raw) > document_limit(bounds):
        _frame_budget_error('record document exceeds its frame bound')
    workspace = _raw_workspace(raw, typed=False, max_depth=min(64, bounds.max_depth))
    _admit(retained + workspace, resident_limit(bounds, resident_bytes), retained=retained)
    try:
        doc = json.loads(raw)
    except (ValueError, UnicodeError) as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'invalid record dependency JSON') from exc
    original, materials = record_dependency_refs(doc)
    if (type(doc['sp']) is not dict or type(doc['eb']) is not int or doc['eb'] < 0
            or type(sequence) is not int or sequence < 0 or type(record_id) is not str):
        _fail('CORRUPT_ARTIFACT', 'record dependency provenance is malformed')
    _digest(record_id, 'record_id')
    _nonneg_int(sequence, 'record sequence')
    if doc['eb'] > bounds.max_row_bytes:
        _frame_budget_error('record dependency payload exceeds row bound')
    _json_shape({key:value for key,value in doc.items() if key != 'p'}, bounds.max_control_bytes)
    legacy = doc['sp'].get('queue_delivery_ref')
    if 'queue_delivery_ref' in doc['sp'] and type(legacy) is not str:
        _fail('CORRUPT_ARTIFACT', 'legacy delivery reference is malformed')
    return original, materials, legacy, 'mr' in doc


def iter_record_dependencies(chunks, bounds, *, max_bytes, max_rows, resident_bytes=None,
                             max_line_bytes=None, allow_target=False):
    """Yield original references and explicit sidecar facts from bounded frames.

    Shares the exact Record framing and pre-parse accounting. Business bytes,
    arrays and scalars are never reconstructed. The caller must consume through
    EOF so its store can authenticate the complete enclosing artifact.
    """
    if type(allow_target) is not bool:
        _fail('INVALID_CONTRACT', 'record dependency routing field mode must be explicit')
    maximum = line_limit(bounds) if max_line_bytes is None else max_line_bytes
    if type(maximum) is not int or not 0 < maximum <= line_limit(bounds):
        _fail('INVALID_CONTRACT', 'record dependencies require an original finite line bound')
    if (type(max_bytes) is not int or max_bytes < 0 or type(max_rows) is not int or max_rows < 0):
        _fail('INVALID_CONTRACT', 'record stream needs bounded byte/row ceilings')
    from .record_dependency_stream import project_frames
    maximum_resident = resident_limit(bounds, resident_bytes)
    def decode_projection(raw, metadata, held):
        _admit(held + _raw_workspace(metadata, typed=False, max_depth=min(64, bounds.max_depth)),
               maximum_resident, retained=held)
        item = json.loads(metadata)
        if not _frame_fields_match(item, {'record_id', 'sequence'}, None if allow_target else False):
            _fail('CORRUPT_ARTIFACT', 'invalid record frame fields')
        _json_shape(item, bounds.max_control_bytes)
        return _decode_record_dependencies(raw, record_id=item['record_id'],
            sequence=item['sequence'], bounds=bounds, resident_bytes=maximum_resident,
            retained=held + len(metadata) + metadata_bytes(item))
    yield from project_frames(chunks, bounds, maximum_bytes=max_bytes, maximum_rows=max_rows,
        resident=maximum_resident, maximum_line=maximum, allow_target=allow_target,
        decode=decode_projection)


def _iter_record_frame_values(chunks, bounds, *, max_bytes, max_rows, resident_bytes,
                              frame_call, decode, maximum_line, finite):
    if (type(max_bytes) is not int or max_bytes < 0 or type(max_rows) is not int
            or max_rows < 0):
        raise DataflowError('INVALID_CONTRACT', 'record stream needs bounded byte/row ceilings')
    pending = bytearray()
    total = rows = 0
    def call(function, *args, retained=0, **kwargs):
        if frame_call is not None:
            return frame_call(function, *args, retained=retained, **kwargs)
        return function(*args, resident_bytes=resident_bytes, retained=retained, **kwargs)
    source = iter(chunks)
    try:
        for chunk in source:
            if type(chunk) is not bytes or total + len(chunk) > max_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'record stream exceeds byte ceiling')
            total += len(chunk)
            offset = 0
            while offset < len(chunk):
                end = chunk.find(b'\n', offset)
                stop = len(chunk) if end < 0 else end + 1
                if len(pending) + stop - offset > maximum_line:
                    _frame_budget_error('record stream frame exceeds line bound')
                call(admit_workspace, len(chunk) + 3 * (len(pending) + stop - offset) + 512, bounds)
                pending.extend(memoryview(chunk)[offset:stop])
                offset = stop
                if end >= 0:
                    if rows >= max_rows:
                        raise DataflowError('BUDGET_EXCEEDED', 'record stream exceeds row ceiling')
                    line = bytes(pending)
                    pending.clear()
                    raw, metadata = call(decode_frame, line, bounds, retained=len(chunk), finite=finite)
                    # The decoded document owns its bytes. Release the outer
                    # JSONL carrier before allocating its typed row; the next
                    # source chunk is still physically held and remains charged.
                    del line
                    record = call(decode, raw, record_id=metadata['record_id'],
                        sequence=metadata['sequence'], bounds=bounds,
                        retained=len(chunk) + metadata_bytes(metadata) + sys.getsizeof(pending))
                    rows += 1
                    del raw, metadata
                    yield record
                    del record
        if pending:
            raise DataflowError('CORRUPT_ARTIFACT', 'record stream has an incomplete trailing frame')
    finally:
        pending.clear()
        close = getattr(source, 'close', None)
        if close is not None:
            close()


def _unique_arrow_fields(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            _arrow_error('duplicate Arrow metadata field')
        result[key] = value
    return result


def decode_arrow_payload(raw, *, media_type, bounds, assignment=None, retained=0):
    """Decode one original uncompressed batch with frozen authenticated metadata.

    The returned batch owns its original IPC backing. It borrows no store or
    reader; its complete buffers remain charged while the caller retains it.
    """
    import hashlib
    import pyarrow as pa
    from .dataflow import _json_map
    window, resident = arrow_payload_budget(bounds, assignment)
    if type(raw) is not bytes or media_type not in ARROW_MEDIA_TYPES:
        _arrow_error('invalid Arrow payload type')
    if len(raw) > window:
        raise DataflowError('BUDGET_EXCEEDED', 'Arrow payload exceeds its original window')
    admit_workspace(retained + 8 * len(raw) + window, bounds, resident_bytes=resident, retained=retained)
    if raw[:8] != _MAGIC or len(raw) < 12:
        _arrow_error('invalid Arrow batch framing')
    size = _HEADER.unpack(raw[8:12])[0]
    if size > min(8192, bounds.max_control_bytes) or 12 + size >= len(raw):
        _arrow_error('invalid Arrow batch metadata size')
    raw_header = raw[12:12 + size]
    # Closed scalar fields plus one integer array; reject structural
    # amplification before allocating JSON containers.
    mapped = media_type == MAPPED_ARROW_MEDIA
    if raw_header.count(b'{') != 1 or raw_header.count(b'[') != (2 if mapped else 1):
        _arrow_error('invalid Arrow batch metadata structure')
    try:
        header = json.loads(raw_header, object_pairs_hook=_unique_arrow_fields)
        expected = {'v', 'schema', 'count', 'sizes'}
        expected.update({'members'} if mapped else {'source_id', 'split_id', 'version', 'fragment_id', 'start'})
        if type(header) is not dict or set(header) != expected or type(header['v']) is not int or header['v'] != 1:
            _arrow_error('unknown Arrow batch metadata')
        if any(type(header[k]) is not int or header[k] < 0 for k in (('count',) if mapped else ('version','fragment_id','start','count'))):
            _arrow_error('invalid Arrow batch source position')
        if not 0 < header['count'] <= _MAX_ROWS or type(header['sizes']) is not list or len(header['sizes']) != header['count']:
            _arrow_error('invalid Arrow batch row bounds')
        if any(type(n) is not int or not 0 < n <= bounds.max_row_bytes for n in header['sizes']):
            _arrow_error('invalid Arrow row byte estimate')
        if mapped:
            members = header['members']
            if type(members) is not list or len(members) != header['count']:
                _arrow_error('invalid Arrow result membership')
            digests = [header['schema'], *members]
        else:
            digests = [header[key] for key in ('source_id', 'split_id', 'schema')]
        for digest in digests:
            if type(digest) is not str or len(digest) != 64 or any(c not in '0123456789abcdef' for c in digest):
                _arrow_error('invalid Arrow batch binding')
        if mapped and len(set(members)) != len(members):
            _arrow_error('duplicate Arrow result membership')
        ipc_buffer = pa.py_buffer(raw).slice(12 + size)
        _uncompressed_ipc(ipc_buffer, bounds)
        ipc = pa.ipc.open_stream(ipc_buffer)
        batch = ipc.read_next_batch()
        try:
            ipc.read_next_batch()
        except StopIteration:
            pass
        else:
            _arrow_error('Arrow artifact must contain exactly one batch')
        if batch.num_rows != header['count'] or batch.get_total_buffer_size() > _window(bounds, assignment):
            _arrow_error('Arrow batch rows/buffers differ from admitted metadata')
        if hashlib.sha256(batch.schema.serialize().to_pybytes()).hexdigest() != header['schema']:
            _arrow_error('Arrow batch schema digest differs')
        for i, size in enumerate(header['sizes']):
            upper = row_upper(batch, i)
            if upper is None or not mapped and upper > bounds.max_row_bytes:
                _arrow_error('Arrow row is outside its admitted type or byte bound')
            expected_size = mapped_row_bytes(batch, i, bounds.max_row_bytes) if mapped else upper
            if size != expected_size:
                _arrow_error('Arrow row byte bounds differ from authenticated batch')
    except (ValueError, KeyError, TypeError, pa.ArrowException, StopIteration) as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'invalid Arrow batch encoding') from exc
    return batch, _json_map(header, 'Arrow header')


def arrow_payload_chunks(batch, raw_header, *, estimate, media_type):
    """Encode the original Arrow frame within the caller's pre-admitted peak.

    The caller reserves the original eight-times-estimate workspace. This
    iterator performs no storage IO and releases IPC backing on early close.
    """
    import pyarrow as pa
    if (type(estimate) is not int or not 0 < estimate <= 2**63 - 1
            or type(raw_header) is not bytes or not 0 < len(raw_header) <= 8192
            or media_type not in ARROW_MEDIA_TYPES or not isinstance(batch, pa.RecordBatch)):
        raise DataflowError('INVALID_CONTRACT', 'Invalid pre-admitted Arrow encoding inputs')
    if 12 + len(raw_header) > estimate:
        raise DataflowError('BUDGET_EXCEEDED', 'Arrow header exceeds its pre-admitted estimate')
    # get_record_batch_size includes its IPC metadata without constructing an
    # encoded copy. Reject an impossible estimate before BufferOutputStream.
    if pa.ipc.get_record_batch_size(batch) + len(raw_header) + 12 > estimate:
        raise DataflowError('BUDGET_EXCEEDED', 'Arrow batch exceeds its pre-admitted estimate')
    sink = pa.BufferOutputStream()
    buffer = None
    try:
        with pa.ipc.new_stream(sink, batch.schema) as writer:
            writer.write_batch(batch)
        buffer = sink.getvalue()
        if 12 + len(raw_header) + buffer.size > estimate:
            raise DataflowError('BUDGET_EXCEEDED', 'Arrow IPC exceeded its pre-admitted encoding window')
        yield _MAGIC + _HEADER.pack(len(raw_header)) + raw_header
        for offset in range(0, buffer.size, 65536):
            yield buffer.slice(offset, min(65536, buffer.size - offset)).to_pybytes()
    finally:
        buffer = None
        sink.close()
