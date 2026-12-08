"""Business callbacks isolated from the test harness's dependency closure."""


def mapped(row):
    return {'id': row['id'], 'value': 2 * row['id']}
