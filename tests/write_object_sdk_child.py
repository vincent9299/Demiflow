"""Real SDK process loss; no injected grants, rows, ACKs or recovery state."""
import json
import os
from pathlib import Path
import sys

import lance

from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution import RunRef
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.outputs.lance_sink import LanceSink
import demiflow.execution.checkpoint.commit as protocol
import demiflow.execution.outputs.object_sink as objects
from _write_object_sdk_fixture import execution, limits, object_envelope, observe_before_rows, write


def main():
    root, scope, mode, window = Path(sys.argv[1]), *sys.argv[2:]
    prior = RunJournal(root / 'run').recovery_identity()
    context = (RunContext.resume(RunRef(str(root / 'run'), prior['run_id'])) if prior else
               RunContext.start(root / 'run', limits=limits(), execution=execution(mode)))
    original = LanceSink.commit
    def publish(sink, prepared, commit_context, **kwargs):
        observe_before_rows(sink, commit_context, root / 'before-rows.jsonl')
        return original(sink, prepared, commit_context, **kwargs)
    LanceSink.commit = publish
    def cut(name, commit_id):
        if name == window:
            fact = RunJournal(root / 'run').execution_commit(commit_id)
            if object_envelope(fact) is not None:
                (root / 'cut.json').write_text(json.dumps({'window': name, 'fact': fact}))
                os._exit(73)
    protocol.fault_point = objects.fault_point = cut
    class AfterAction(Exception):
        pass
    try:
        with context:
            write(root, scope)
            if window == 'resume':
                # A later user-code failure leaves the confirmed action available
                # for a real subsequent read-only replay, without changing history.
                raise AfterAction()
    except AfterAction:
        pass
    result = lance.dataset(str(root / 'out.lance'))
    (root / 'result.json').write_text(json.dumps({'rows': result.count_rows(), 'version': result.version}))


if __name__ == '__main__':
    main()
