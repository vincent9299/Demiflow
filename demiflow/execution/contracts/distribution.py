"""Local invariants for a proven layout; no placement or runtime authority."""
from .dataflow_errors import DataflowError

SCHEMA = 'demiflow.distribution.v1'
KINDS = frozenset({'unknown', 'single', 'hash', 'range', 'round_robin'})
ORDERS = frozenset({'none', 'source_partition', 'key_sequence', 'global'})
KEY_ENCODINGS = frozenset({'typed-record-v3', 'relational-key-v1'})
HASH_FUNCTION = 'sha256_u64be_mod_v1'


def validate_layout(*, schema, kind, partitions, keys, key_encoding_version,
                    partition_function, order, boundaries_ref):
    """Shared constructor and validate-only checks after primitive validation."""
    invalid = (schema != SCHEMA or kind not in KINDS or order not in ORDERS
        or not partitions or len(partitions) != len(set(partitions))
        or len(keys) != len(set(keys))
        or any(type(key) is not str or not 0 < len(key) <= 256 for key in keys))
    if kind in {'unknown', 'single', 'round_robin'}:
        invalid |= bool(keys) or key_encoding_version is not None or partition_function is not None or boundaries_ref is not None
        invalid |= kind == 'single' and len(partitions) != 1
    elif kind == 'hash':
        invalid |= (not keys or key_encoding_version not in KEY_ENCODINGS
                    or partition_function != HASH_FUNCTION or boundaries_ref is not None)
    elif kind == 'range':
        invalid |= not keys or boundaries_ref is None
    if invalid:
        raise DataflowError('INVALID_CONTRACT', 'Distribution fields do not prove a coherent layout')
