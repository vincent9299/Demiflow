"""Only sealed business callbacks; observer/test imports are not dependencies."""
def enrich(id):
    return id * 2


def enrich_drift(id):
    return id * 3


def keep(row):
    return row['v'] % 4 == 0
