"""Bounded local test signals that can be sealed without a thread lock."""
import time


class FileSignal:
    """Share one temporary marker, with no live handle in its declaration."""
    def __init__(self, path):
        self.path = path

    def set(self):
        self.path.write_bytes(b'1')

    def is_set(self):
        return self.path.is_file()

    def wait(self, timeout):
        deadline = time.monotonic() + timeout
        while not self.is_set() and time.monotonic() < deadline:
            time.sleep(.01)
        return self.is_set()
