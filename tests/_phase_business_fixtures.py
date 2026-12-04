"""Only the unchanged business callbacks; no pytest/observer dependency graph."""


def many_rows():
    for n in range(10000):
        if n >= 20:
            raise RuntimeError('logical completion failed to stop source')
        yield {'n': n}


def limited_rows():
    for n in range(10000):
        if n >= 500:
            raise RuntimeError('logical limit did not stop admission')
        yield {'n': n}


def sort_row(row):
    i = row['id']
    return {'key': i % 3, 'i': i, 'value': b'x' * 12000}
