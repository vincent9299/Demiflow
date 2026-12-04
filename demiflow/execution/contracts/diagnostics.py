"""Current-attempt diagnostic configuration, excluded from computation identity."""
import math

CATEGORIES = frozenset(('callback_timing', 'request_timing'))


def diagnostic_selection(value, byte_budget):
    """Validate the one closed category/probability and buffer-size contract."""
    if type(value) is not tuple:
        raise TypeError('diagnostics must be a tuple of category and sample probability')
    if type(byte_budget) is not int:
        raise TypeError('diagnostic_buffer_bytes must be an integer')
    if not value:
        if byte_budget != 0:
            raise ValueError('Disabled diagnostics require zero diagnostic buffer')
        return ()
    if not 0 < byte_budget < 2**63:
        raise ValueError('diagnostic_buffer_bytes must be positive and within signed 64-bit range')
    normalized = {}
    for item in value:
        if type(item) is not tuple or len(item) != 2:
            raise TypeError('Each diagnostic selection must be a category and probability tuple')
        name, probability = item
        if type(name) is not str or name not in CATEGORIES or name in normalized:
            raise ValueError('Diagnostic category is unknown or repeated')
        if type(probability) not in (int, float) or not 0 < probability <= 1 or not math.isfinite(probability):
            raise ValueError('Diagnostic probability must be in (0, 1]')
        normalized[name] = float(probability)
    return tuple(sorted(normalized.items()))
