"""Small sealed business programs, independent of the test harness imports."""


def pure(row):
    return row


def increment(row):
    return {'x': row['x'] + 1}
