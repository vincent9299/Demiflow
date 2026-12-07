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


async def identity(row):
    await asyncio.sleep(0)
    return row

