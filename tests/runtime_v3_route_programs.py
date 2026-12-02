"""Business declarations only; control fixtures are outside the sealed dependency set."""
def _shared(row, *, directory):
    import json
    import os
    import time
    from pathlib import Path
    path = Path(directory)/('source-'+str(os.getpid())+'.jsonl')
    with path.open('a') as stream:
        stream.write(json.dumps({'i':row['i'],'pid':os.getpid()})+'\n')
        stream.flush()
        os.fsync(stream.fileno())
    # Keep the original finite suffix available when the first physical ACK
    # returns. Otherwise all twelve HTTP calls finish during capture itself.
    time.sleep(.1)
    return {**row,'source_pid':os.getpid()}

async def _echo(row):
    import os
    return {**row,'branch':'echo','consumer_pid':os.getpid()}

def _model_result(row):
    import os
    return {**row,'branch':'model','consumer_pid':os.getpid()}

async def _identity(row):
    import asyncio
    # Keep the original twelve-row suffix active across its real ACK barrier.
    await asyncio.sleep(.02)
    return row

def _native_consumer(row):
    import os
    import time
    time.sleep(.01)
    return {**row,'consumer_pid':os.getpid()}
