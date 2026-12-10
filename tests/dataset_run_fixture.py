"""Small sealed callbacks for public run lifecycle tests."""


def identity_row(row):
    return row


def fail_row(row):
    raise ValueError("original business failure")
