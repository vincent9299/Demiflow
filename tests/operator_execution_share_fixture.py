"""Importable callback with observable real lifetime across physical workers."""
class GatedScalar:
    def __init__(self, path, release, label):
        self.path, self.release, self.label = str(path), str(release), label

    def __call__(self, row):
        import os
        from pathlib import Path
        import threading
        import time
        from _worker_event_fixtures import emit
        token = f'{self.label}:{os.getpid()}:{threading.get_ident()}:{time.monotonic_ns()}'
        emit(self.path, 'enter', token=token)
        try:
            deadline = time.monotonic() + 30
            while not Path(self.release).exists():
                if time.monotonic() >= deadline:
                    raise TimeoutError('test did not release the real callback')
                time.sleep(.005)
            return row
        finally:
            emit(self.path, 'exit', token=token)
