"""Small importable business owners for actual source sealing and cold restore."""


class RunningTotal:
    def __init__(self):
        self.total = 0
        self.seen = []

    def __call__(self, row):
        self.total += row['id']
        self.seen.append(row['id'])
        return dict(id=row['id'], total=self.total, count=len(self.seen))


class WideTotal(RunningTotal):
    def __init__(self):
        super().__init__()
        # Many small values approach the original 1 MiB visited-state budget.
        self.padding = [[None] * 14000 for _ in range(3)]
