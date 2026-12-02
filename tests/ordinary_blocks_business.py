"""The original slow identity, independent of test orchestration modules."""
import time


def slow_identity(row):
    time.sleep(.02)
    return row
