"""Small original live program; test-harness imports are not its dependencies."""


class LiveActor:
    def __init__(self):
        import threading
        self.lock = threading.Lock()
        self.count = 0

    def __call__(self, row):
        return row
