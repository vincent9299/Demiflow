"""Ordinary functions/actors; no registration or operator wrapper classes."""
import asyncio
import threading

calls = []
entered = threading.Event()
release = threading.Event()


def _record(value):
    calls.append(value)
    import os, json
    path = os.environ.get('DEMIFLOW_TEST_OPERATOR_LIFECYCLE')
    if path:
        raw = (json.dumps(value)+'\n').encode()
        assert len(raw) <= 32768
        fd = os.open(path, os.O_CREAT | os.O_APPEND | os.O_WRONLY, 0o600)
        try:
            os.write(fd, raw)
        finally:
            os.close(fd)


async def scale(value, *, multiplier):
    _record(('scale', value, multiplier))
    return [value * multiplier]


async def pictures(query, *, source):
    _record(('pictures', query, source))
    return {'candidates': [{'uri': source['uri'], 'sha': source['sha256'], '_distance': .25}]
            * (2 if query == 'pair' else 1)}


def blocking(value):
    entered.set()
    assert release.wait(3)
    _record(('finished', value))
    return value


class Counter:
    def __init__(self, start=0, fail_start=False):
        self.value = start
        self.fail_start = fail_start
        self.active = False
        _record(('construct', id(self)))

    async def astart(self):
        _record(('start', id(self)))
        if self.fail_start:
            raise OSError('fixture startup failed')
        self.active = True

    async def __call__(self, value):
        assert self.active
        _record(('invoke', id(self), value))
        if value == -1:
            raise OSError('fixture execution failed')
        if value == -2:
            entered.set()
            await asyncio.Event().wait()
        self.value += value
        return self.value

    async def astop(self):
        _record(('stop', id(self)))
        self.active = False

    async def aclose(self):
        _record(('close', id(self)))
        self.active = False


class BlockingCounter(Counter):
    def __call__(self, value):
        assert self.active
        return blocking(value)

    async def aclose(self):
        assert any(c[0] == 'finished' for c in calls)
        await super().aclose()
