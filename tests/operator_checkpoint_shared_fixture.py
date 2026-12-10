"""Cold-loadable original shared actor with observable lifecycle/state."""
import asyncio
import json

class Counter:
    def __init__(self, log):
        self.log = str(log)
        self.count = 0

    def record(self, event, **fields):
        with open(self.log, 'a') as stream:
            stream.write(json.dumps({'event': event, **fields}) + '\n')

    async def astart(self):
        self.record('start')

    async def __call__(self, row, amount=1):
        self.count += amount
        await asyncio.sleep(0)
        return row

    def snapshot_state(self):
        self.record('snapshot', count=self.count)
        return {'count': self.count}

    def restore_state(self, value):
        self.record('restore', count=value['count'])
        self.count = value['count']

    async def aclose(self):
        self.record('close', count=self.count)


class HistoryCounter(Counter):
    def __init__(self, log):
        super().__init__(log)
        self.visits = []

    async def __call__(self, row, amount=1):
        self.visits.append(row['id'])
        return await super().__call__(row, amount)

    def snapshot_state(self):
        return {**super().snapshot_state(), 'visits': tuple(self.visits)}

    def restore_state(self, value):
        super().restore_state(value)
        self.visits = list(value['visits'])

    async def aclose(self):
        self.record('close', count=self.count, visits=self.visits)


async def identity(row):
    await asyncio.sleep(0)
    return row

