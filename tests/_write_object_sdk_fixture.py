"""One unchanged SDK graph for original object/native publication recovery."""
import json
from pathlib import Path

import pyarrow as pa

from demiflow import data
from demiflow.collect import FetchPolicy, LocalSource
from demiflow.execution import ExecutionConfig
from demiflow.execution.journal.dataflow_stage_facts import stream_scope
from demiflow.execution.outputs.object_sink import ObjectRowsSink
from demiflow.execution.pipeline.run_context import RunAction
from demiflow.execution.storage.artifact_manifest import entries
from demiflow.lance.model import LanceWriteSpec
from _local_fetch_fixture import fetched_body


def limits():
    return dict(memory_bytes=160 * 1024**2, max_row_bytes=65536, max_batch_bytes=262144,
                max_output_bytes=2 * 1024**2, max_scratch_bytes=8 * 1024**2)


def execution(mode):
    return ExecutionConfig(workers=1, worker_mode=mode, partitions=1,
                           memory_bytes=128 * 1024**2, batch_rows=1)


def dataset(root):
    root = Path(root)
    result = data.from_items([{'id': i, 'instruction': 'paint ' + str(i)} for i in range(2)])
    result = result.map_prompt('generate', config=str(root / 'pack.json'),
        inputs={'instruction': 'instruction'}, output='image', call_output='call', error_output='error',
        max_requests=2, concurrency=1,
        options={'object_store': str(root / 'assets'), 'image_encoding': 'preserve',
                 'io_workers': 1, 'prepare_workers': 1, 'response_workers': 1,
                 'limits': {'max_images': 2, 'max_image_bytes': 4096, 'max_text_bytes': 1024,
                            'max_pixels': 64, 'max_total_pixels': 128,
                            'max_request_bytes': 8192, 'max_response_bytes': 8192}})
    return result.map_fetch(request='image', output='__local_fetch',
        policy=FetchPolicy(local=LocalSource(str(root / 'assets'), path_layout='sha256_prefix2')),
        layout='bytes', concurrency=1, max_bytes=4096).map(fetched_body, fn_kwargs={'output': 'pixels'})


def write(root, scope):
    schema = (pa.schema([pa.field('image', pa.struct([pa.field('uri', pa.string()),
                                                     pa.field('sha256', pa.string())])),
                         pa.field('pixels', pa.binary())]) if scope == 'batch' else None)
    return dataset(root).select_columns(['image', 'pixels']).write(
        LanceWriteSpec(str(Path(root) / 'out.lance'), mode='create', schema=schema),
        mode='create', commit_scope=scope).run()


def object_envelope(fact):
    values = [value for value in (fact.get('prepared') or {}).get('sinks', {}).values()
              if type(value) is dict and value.get('schema') == 'demiflow.object-write.v1']
    if not values:
        return None
    assert len(values) == 1
    return values[0]


def observe_before_rows(sink, context, destination):
    """Observe custody and durable markers before the unmodified Lance effect."""
    run = sink.run
    envelope = object_envelope(run.journal.execution_commit(context.commit_id))
    assert envelope is not None
    parent_fact = run.journal.execution_action(envelope['parent_action_id'])
    parent = RunAction(run, envelope['parent_action_id'], parent_fact['declaration'])
    assert stream_scope(run.journal, parent.action_id, context.action_id) is not None
    body = {key: envelope[key] for key in ('rows', 'objects', 'additional_objects') if key in envelope}
    composite = ObjectRowsSink.for_inspection(parent, sink, body)
    references = []
    for root, objects in composite.object_sinks.items():
        part = body['objects'] if objects is composite.objects else body['additional_objects'][root]
        assert objects.inspect(part, context) is not None
        for value in entries(run, part['objects']):
            with run.journal._connection() as db:
                held = db.execute('SELECT protected,reference_commit_id FROM runtime_artifacts WHERE path=?',
                                  (value['path'],)).fetchone()
            assert held is not None and held[0] == 1 and held[1] is not None
            references.append(value['path'])
    assert references
    with Path(destination).open('a') as output:
        output.write(json.dumps({'commit_id': context.commit_id, 'objects': references}) + '\n')
