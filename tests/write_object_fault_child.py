"""Real process loss in one original object/native-write commit scope."""
import json
import os
from pathlib import Path
import sys

import lance
import pyarrow as pa

from demiflow.execution.checkpoint.commit import CommitCoordinator
from demiflow.execution.contracts.recovery_contract import RunRef, SourcePosition
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.outputs.block_sink import BlockSink
from demiflow.execution.outputs.lance_sink import LanceSink
from demiflow.execution.outputs.object_sink import ObjectRowsSink, object_rows_for_write_scope
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.lance.model import LanceWriteSpec
from test_write_object_commit import child, bounds_for
from _publication_consumer_fixtures import protocol_action

root, window = Path(sys.argv[1]), sys.argv[2]
prior = RunJournal(root / 'run').recovery_identity()
run_scope = (RunContext.resume(RunRef(str(root / 'run'), prior['run_id'])) if prior else
             RunContext.start(root / 'run'))
import demiflow.execution.checkpoint.commit as protocol
import demiflow.execution.outputs.object_sink as objects
def cut(name, commit_id):
    if name == window:
        os._exit(73)
protocol.fault_point = objects.fault_point = cut

with run_scope as run:
    with protocol_action(run) as parent:
        owner = ObjectRowsSink(parent, rows_sink=BlockSink(parent),
            object_specs={str(root / 'assets'): 4096})
        parent.object_sinks = owner.object_sinks
        scope = child(parent)
        target = LanceWriteSpec(str(root / 'out.lance'), mode='create')
        native = LanceSink(scope, target)
        coordinator = CommitCoordinator(scope)
        fact = run.journal.latest_execution_commit(scope.action_id)
        if fact is None:
            print('PRODUCER', flush=True)
            reference = owner.objects.stage(b'owned object survives process loss')
            block = pa.Table.from_pylist([{'object': reference}])
            sink = object_rows_for_write_scope(parent, scope, native,
                blocks_factory=lambda bounds: iter((block,)), bounds=bounds_for(parent))
            fact = coordinator.commit(1, outputs={'lance': (sink, iter((block,)))},
                                      position=SourcePosition('fixed', 1))
        else:
            sink = object_rows_for_write_scope(parent, scope, native,
                prepared=fact['prepared']['sinks']['lance'], status=fact['status'])
            fact, = coordinator.recover({'lance': sink})
        coordinator.inspect_completed(fact, {'lance': sink})
        result = lance.dataset(target.uri).to_table().to_pylist()
        (root / 'observed.json').write_text(json.dumps(result))
        parent.complete({'rows': len(result)})
