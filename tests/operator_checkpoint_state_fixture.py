"""Small importable business owners for actual source sealing and cold restore."""


class RunningTotal:
    def __init__(self):
        self.total = 0
        self.seen = []

    def __call__(self, row):
        self.total += row['id']
        self.seen.append(row['id'])
        return dict(id=row['id'], total=self.total, count=len(self.seen))


class BoundTotal(RunningTotal):
    def __call__(self, value):
        return super().__call__({'id': value})


def slow_finite_expansion(row):
    import time
    for index in range(8):
        time.sleep(.1)
        yield {'id': row['id'], 'copy': index}


class WideTotal(RunningTotal):
    def __init__(self):
        super().__init__()
        # Many small values approach the original 1 MiB visited-state budget.
        self.padding = [[None] * 14000 for _ in range(3)]


class WorkerTotal(RunningTotal):
    def __init__(self):
        super().__init__()
        import uuid
        self.owner = uuid.uuid4().hex

    async def __call__(self, row):
        import asyncio
        await asyncio.sleep(.1)
        return dict(super().__call__(row), owner=self.owner)


class BatchTotal:
    def __init__(self):
        self.total = self.calls = 0

    def __call__(self, rows):
        members = [row['id'] for row in rows]
        self.total += sum(members)
        self.calls += 1
        return [dict(members=members, total=self.total, calls=self.calls)]


class SilentFirstBatchTotal(BatchTotal):
    def __call__(self, rows):
        result = super().__call__(rows)
        return [] if self.calls == 1 else result


class ConcurrentBatchTotal(BatchTotal):
    def __init__(self):
        super().__init__()
        self.active = self.peak = 0

    async def __call__(self, rows):
        import asyncio
        self.active += 1
        self.peak = max(self.peak, self.active)
        # Leave enough time for the original controlled source to admit the
        # next complete batch; concurrency is still checked in the result.
        await asyncio.sleep(.5)
        result = [dict(row, peak=self.peak) for row in super().__call__(rows)]
        self.active -= 1
        return result

    def snapshot_state(self):
        assert self.active == 0
        return dict(total=self.total, calls=self.calls)

    def restore_state(self, value):
        self.total, self.calls = value['total'], value['calls']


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


class ConcurrentHookTotal(HookTotal):
    def __init__(self):
        super().__init__()
        self.active = self.peak = 0

    async def __call__(self, row):
        import asyncio
        self.active += 1
        self.peak = max(self.peak, self.active)
        # Concurrency is a maximum; the finite input window can admit fewer.
        await asyncio.sleep(.02 * (3 - row['id'] % 3))
        result = dict(super().__call__(row), peak=self.peak)
        self.active -= 1
        return result

    def snapshot_state(self):
        assert self.active == 0
        return super().snapshot_state()


def total_function():
    state = {'total': 0, 'seen': []}
    def apply(row):
        state['total'] += row['id']
        state['seen'].append(row['id'])
        return dict(id=row['id'], total=state['total'], count=len(state['seen']))
    return apply
