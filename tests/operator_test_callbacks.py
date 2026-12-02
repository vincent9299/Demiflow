"""Small actual Worker callbacks without the test suite dependency graph."""
import os
import time

def _slow_map(row):
    time.sleep(.003)
    return {'k': row['id'] % 13, 'v': row['id'], 'pid': os.getpid()}


async def _slow_async(row):
    import asyncio
    await asyncio.sleep(.05)
    return row


async def _same_batch(rows):
    return rows


async def _same_async(row):
    return row


def _same(row):
    return row

