"""Fixture-owned business projection after ordinary local map_fetch."""
import inspect
from typing import NotRequired, TypedDict


def fetched_body(row, *, output, error_output=None):
    value = row['__local_fetch']
    original = {key: item for key, item in row.items() if key != '__local_fetch'}
    if output in original or error_output is not None and error_output in original:
        raise ValueError('Fetch projection destination overlaps an input field')
    error = None if value is None or value['status'] == 'ok' else value['detail'][:2048]
    if error is not None and error_output is None:
        raise ValueError(error)
    original[output] = None if value is None or error is not None else value['body']
    if error_output is not None:
        original[error_output] = error
    return original


PROJECTION_SOURCE = inspect.getsource(fetched_body)


class FetchBodyValue(TypedDict):
    status: str
    body: NotRequired[bytes]
    detail: NotRequired[str]


def fetched_value(value: FetchBodyValue | None) -> bytes | None:
    """Project the declared fetch value; the standard map preserves other fields."""
    if value is None:
        return None
    if value['status'] != 'ok':
        detail = value.get('detail')
        if detail is None:
            raise ValueError('Fetch failure is missing its detail')
        raise ValueError(detail[:2048])
    body = value.get('body')
    if body is None:
        raise ValueError('Successful byte fetch is missing its body')
    return body


VALUE_PROJECTION_SOURCE = ('from typing import NotRequired, TypedDict\n'
                           + inspect.getsource(FetchBodyValue) + '\n'
                           + inspect.getsource(fetched_value))
