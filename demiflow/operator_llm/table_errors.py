"""Explicit, lossless table projection of heterogeneous model error receipts."""


def prompt_error_type():
    """Return the nullable Arrow struct used by ``prompt_error_for_table``.

    The fields are category, type, detail and call_json, all nullable strings.
    call_json preserves the complete nested call receipt as canonical JSON;
    decode it with json.loads when structured access is needed. Use this type
    in an explicit write schema so all-success and all-failure batches agree.
    Importing the package does not import Arrow; calling this function does.
    """
    import pyarrow as pa
    return pa.struct([(name, pa.string()) for name in
                      ('category', 'type', 'detail', 'call_json')])


def prompt_error_for_table(error, *, max_bytes=1 << 20):
    """Return a stable table value without changing the original prompt error.

    Pass row.get(error_column): absent/success errors become None. A text/JSON
    prompt error keeps category, type and detail; its complete call dictionary
    becomes call_json, matching prompt_error_type(). Image error strings keep
    their text in detail. No failed row or nested receipt field is discarded.
    max_bytes bounds the original JSON before allocating its encoded copies;
    unsupported values, unknown error fields or excess bytes raise explicitly.
    This is an opt-in row projection; original records and checkpoints remain
    unchanged. It sends no request and creates no persistent state.
    """
    from demiflow.execution.contracts.recovery_contract import document
    if type(max_bytes) is not int or not 0 < max_bytes <= 64 << 20:
        raise ValueError('max_bytes must be a positive integer at most 64 MiB')
    if error is None:
        return None
    if type(error) is str:
        document(error, maximum=max_bytes)
        return dict(category=None, type=None, detail=error, call_json=None)
    if type(error) is not dict or set(error) - {'category', 'type', 'detail', 'call'}:
        raise TypeError('Expected a prompt error with category, type, detail and call')
    if any(error.get(name) is not None and type(error[name]) is not str
           for name in ('category', 'type', 'detail')):
        raise TypeError('Prompt error category, type and detail must be strings or None')
    document(error, maximum=max_bytes)
    call = error.get('call')
    return dict(category=error.get('category'), type=error.get('type'),
                detail=error.get('detail'), call_json=(
                    document(call, maximum=max_bytes).decode('utf-8') if call is not None else None))
