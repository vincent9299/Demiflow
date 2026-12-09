"""A small recoverable selection owner, independent of the test harness."""


class AlternatingSelection:
    def __init__(self, trace):
        self.trace, self.calls = str(trace), 0

    def __call__(self, row):
        self.calls += 1
        with open(self.trace, 'a') as output:
            output.write('selected\n')
        return self.calls % 2 == 1
