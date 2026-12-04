"""Small business declarations for real graph-route engine tests.

These are the original callbacks and Actor. The fixture module intentionally
contains no pytest/coordinator objects: sealing a business program must not
capture the regression runner's live control state.
"""

def _observe(row, *, directory, name, increment):
    import os
    from pathlib import Path
    value = {**row, 'x': row['x'] + increment}
    with (Path(directory) / (name + '.jsonl')).open('a') as output:
        output.write(__import__('json').dumps({**value, 'pid': os.getpid()}) + '\n')
    return value

class _Counter:
    def __init__(self):
        self.count = 0

    def __call__(self, row):
        self.count += 1
        return {**row, 'count': self.count, 'typed': (b'\x00', -0.0)}

    def snapshot_state(self):
        return {'count': self.count}

    def restore_state(self, state):
        self.count = state['count']

def _slow(row):
    import time
    time.sleep(.1)
    return row

def _expand_pair(row):
    return [row, dict(row)]
