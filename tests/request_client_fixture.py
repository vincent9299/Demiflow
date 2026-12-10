"""Business callbacks without pytest's rewritten assertion dependencies."""


async def fetch_batch(rows, *, client):
    from demiflow.execution.worker.row_scope import current_row_scope
    scope = current_row_scope()
    assert len(scope.record_ids) == len(rows) and scope.ordinal >= 0
    return [{'value': (await client.request('GET', row['url'])).text} for row in rows]
