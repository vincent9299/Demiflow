"""Importable native Datasink fixture; driver and workers execute identical code."""
import json
from pathlib import Path
from demiflow.data.datasink import WriteResult, Datasink
from demiflow.execution.pipeline.run_context import current_run, RunAction
from demiflow.execution.outputs.block_sink import BlockSink


class CallbackSink(Datasink):
    sink_id = "output"
    def __init__(self, events, behavior='normal'):
        self.events, self.behavior = Path(events), behavior
        self.receipt = None

    def recovery_identity(self):
        return {'fixture': 'native-callbacks-v2', 'events':str(self.events), 'behavior':self.behavior}

    def record(self, event):
        with self.events.open('a') as stream:
            stream.write(json.dumps(event)+'\n')

    def on_write_start(self, schema=None):
        self.started = True
        self.record(['start'])

    def prepare(self, blocks, context):
        assert self.started
        self.record(['prepare'])
        if self.behavior == 'prepare_failure':
            raise ValueError('original native preparation failure')
        return self._sink(context).prepare((row for block in blocks for row in block.to_pylist()), context)

    def commit(self, prepared, context):
        self.record(['commit'])
        return self._receipt(self._sink(context).commit(prepared, context))

    def _sink(self, context):
        self.scope_id = context.action_id
        return BlockSink(RunAction(current_run(), context.action_id, {}))

    @staticmethod
    def _receipt(receipt):
        return {**receipt, 'data': {'written_rows': receipt['data']['rows'], 'target': 'fixture'}}

    def inspect(self, prepared, context):
        receipt = self._sink(context).inspect(prepared, context)
        return None if receipt is None else self._receipt(receipt)

    def abort(self, prepared, context):
        self._sink(context).abort(prepared, context)

    def on_write_complete(self, result):
        assert isinstance(result, WriteResult)
        assert all(c['status']=='acked' for c in current_run().journal.execution_commits(self.scope_id))
        self.receipt = result
        self.record(['complete', result.written_rows])
        marker = self.events.with_suffix('.completed-once')
        if self.behavior == 'complete_failure' and not marker.exists():
            marker.write_text('already called after publication')
            raise RuntimeError('completion callback failure')

    def on_write_failed(self, error):
        self.record(['failed', str(error)])
        if self.behavior == 'prepare_failure':
            raise LookupError('secondary failure callback failure')

