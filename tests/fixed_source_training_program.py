"""A real managed trainer reads the exact input and publishes the observed totals."""


def train_fixed_source(request, context):
    import json
    import os
    import lance
    source = request.inputs['train']
    dataset = lance.dataset(source.uri, version=source.version)
    count = total = 0
    for batch in dataset.to_batches(columns=['x'], batch_size=2, batch_readahead=1,
                                    fragment_readahead=1, scan_in_order=True):
        context.check_cancelled()
        for value in batch['x'].to_pylist():
            count += 1
            total += value
    assert count == source.rows
    weight = context.model_dir / 'weights.json'
    weight.write_text(json.dumps({'uri': source.uri, 'version': source.version,
        'rows': count, 'sum': total, 'pid': os.getpid(), 'columns': dataset.schema.names}))
    return {'checkpoints': {1: {'weights': weight}}}


def positive(row):
    return row['x'] > 0
