"""Fixture-owned business projection after ordinary local map_fetch."""
import inspect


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
