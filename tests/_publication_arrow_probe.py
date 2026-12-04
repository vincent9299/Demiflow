"""Pure allocation-observer business actor, without test orchestration imports."""
import json
import os
from pathlib import Path

_ARROW_POOLS = []  # Proxy pool must outlive returned native buffers.


def _write(path, value):
    Path(path).write_text(json.dumps(value, indent=2, default=str) + '\n')


class ArrowAllocationProbe:
    """Actual business actor observes the real Arrow pool before conversion."""
    def __init__(self, directory):
        import pyarrow as pa
        self.directory = directory
        self.previous = pa.default_memory_pool()
        self.pool = pa.proxy_memory_pool(self.previous)
        _ARROW_POOLS.append(self.pool)
        pa.set_memory_pool(self.pool)

    def __call__(self, batch):
        values = batch.to_pylist()
        assert values == [{'value': None}] * len(batch)
        _write(Path(self.directory) / 'callback.json', {'rows': len(batch),
            'retained_bytes': batch.get_total_buffer_size(), 'nbytes': batch.nbytes,
            'schema': str(batch.schema), 'values': values})
        return batch

    def snapshot_state(self):
        return {}

    def restore_state(self, state):
        assert state == {}

    def close(self):
        import pyarrow as pa
        _write(Path(self.directory) / 'allocation.json', {'pid': os.getpid(),
            'peak_bytes': self.pool.max_memory(), 'live_bytes': self.pool.bytes_allocated(),
            'allocation_count': self.pool.num_allocations()})
        pa.set_memory_pool(self.previous)
