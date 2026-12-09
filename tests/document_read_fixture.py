"""Small business callbacks sealed by the real document-reader integration tests."""


def inputs(row, reading):
    return {'payload': reading}


def should_read(row):
    return not row['skip']


class RecoveringPredicate:
    def __init__(self, path):
        self.path, self.count = str(path), 0

    def __call__(self, row):
        import time
        time.sleep(.05)
        self.count += 1
        return self.count % 2 == 0

    def snapshot_state(self):
        return {'count': self.count}

    def restore_state(self, value):
        import json
        self.count = value['count']
        with open(self.path, 'a') as stream:
            stream.write(json.dumps(value) + '\n')
