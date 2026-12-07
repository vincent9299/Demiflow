"""Small importable business owners for actual source sealing and cold restore."""


class RunningTotal:
    def __init__(self):
        self.total = 0
        self.seen = []

    def __call__(self, row):
        self.total += row['id']
        self.seen.append(row['id'])
        return dict(id=row['id'], total=self.total, count=len(self.seen))


class WideTotal(RunningTotal):
    def __init__(self):
        super().__init__()
        # Many small values approach the original 1 MiB visited-state budget.
        self.padding = [[None] * 14000 for _ in range(3)]


class HookTotal(RunningTotal):
    def snapshot_state(self):
        return {'total': self.total, 'seen': self.seen}

    def restore_state(self, value):
        self.total, self.seen = value['total'], value['seen']


class TypedHookTotal(HookTotal):
    def __init__(self):
        super().__init__()
        import numpy as np
        self.basis = np.arange(1024, dtype='int64')

    async def snapshot_state(self):
        return dict(super().snapshot_state(), basis=self.basis[::2])

    async def restore_state(self, value):
        super().restore_state(value)
        import numpy as np
        assert np.array_equal(value['basis'], np.arange(0, 1024, 2, dtype='int64'))
        self.basis = np.arange(1024, dtype='int64')


class CountingPredicate:
    def __init__(self, path, enabled=True):
        self.path, self.enabled, self.count = str(path), enabled, 0

    def __call__(self, row):
        self.count += 1
        return self.enabled and self.count % 2 == 0

    def snapshot_state(self):
        return {'count': self.count}

    def restore_state(self, value):
        import json
        self.count = value['count']
        with open(self.path, 'a') as stream:
            stream.write(json.dumps(value) + '\n')
