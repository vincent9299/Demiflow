"""File transport for native prompt actors, using the HTTP model context verbatim.

Materializing a request is not a provider call. Missing responses remain pending;
submitted responses still pass through the normal actor's parser and schema.
"""

from demiflow.execution.contracts.dataflow_errors import DataflowError
import hashlib
import json
from pathlib import Path

from .client import request_messages
from .errors import PromptError
from .journal import canonical, immutable
from .model import OperatorLLMResponse


class PromptResponsePending(PromptError):
    pass


def request_record(request):
    value = {"stage": request.prompt_name, "prompt_version": request.prompt_version,
             "model": request.model,
             "response_schema": dict(request.response_schema),
             "response_format": request.response_format, "schema_attempt": request.schema_attempt}
    if request.systemone:
        from .systemone import request_payload, identity_fields
        value['payload'] = request_payload(request)
        value.update(identity_fields(request))
    else:
        value['messages'] = request_messages(request)
    return {**value, "request_sha256": hashlib.sha256(canonical(value).encode()).hexdigest()}


def materialize(request, directory):
    return materialize_record(request_record(request), directory)


def materialize_record(record, directory):
    root = Path(directory)
    key = record['request_sha256']
    path = root / 'requests' / f'{key}.json'
    immutable(path, record)
    return record, path, root / 'responses' / f'{key}.json'


def submit_response(request_path, response_path, content, *, model, metadata=None):
    request = json.loads(Path(request_path).read_text())
    key = request.pop('request_sha256')
    if hashlib.sha256(canonical(request).encode()).hexdigest() != key:
        raise ValueError('Offline request changed')
    if model != request['model']:
        raise ValueError('Offline response model differs from the requested model')
    immutable(response_path, {'request_sha256': key, 'model': model,
                              'content': content, 'metadata': dict(metadata or {})})
    return Path(response_path)


class OfflinePromptClient:
    def __init__(self, model, options):
        if set(options) != {'offline_dir'}:
            raise ValueError('Offline prompt options only accept offline_dir')
        self.model, self.directory = model, Path(options['offline_dir'])

    def lookup(self, request):
        return self.lookup_record(request_record(request))

    def lookup_record(self, record, *, max_bytes=None, memory_admission=None):
        record, path, response_path = materialize_record(record, self.directory)
        trace = {'mode': 'offline', 'request_path': str(path), 'response_path': str(response_path),
                 'request_sha256': record['request_sha256'], 'model': record['model'],
                 'provider_called': False, 'reused': True}
        if not response_path.exists():
            error = PromptResponsePending('Waiting for a bound offline response: ' + str(path))
            error.call = {**trace, 'reused': False}
            raise error
        with response_path.open('rb') as stream:
            if memory_admission is not None:
                import os
                maximum = os.fstat(stream.fileno()).st_size
                if max_bytes is not None and maximum > max_bytes:
                    raise ValueError('Offline response exceeds the admitted byte budget')
                memory_admission.reserve_raw(maximum + 1)
                raw = stream.read(maximum + 1)
                if len(raw) > maximum:
                    raise ValueError('Offline response grew beyond admitted raw bytes')
            else:
                raw = stream.read() if max_bytes is None else stream.read(max_bytes + 1)
        if max_bytes is not None and len(raw) > max_bytes:
            raise ValueError('Offline response exceeds the admitted byte budget')
        result = json.loads(raw) if memory_admission is None else memory_admission.decode(raw)
        if result.get('request_sha256') != record['request_sha256'] or result.get('model') != record['model']:
            raise ValueError('Offline response belongs to another request or model')
        trace['offline_metadata'] = result.get('metadata', {})
        trace['response_sha256'] = hashlib.sha256(raw).hexdigest()
        return OperatorLLMResponse(result['content'], metadata=trace)

    async def execute(self, request):
        return self.lookup(request)

    async def aclose(self):
        pass


class RemoteOfflinePromptClient:
    def __init__(self, model, options, journal):
        from demiflow.execution.contracts.dataflow import PromptJournalPort, inherits_bound_port
        if not inherits_bound_port(journal, PromptJournalPort):
            raise ValueError('Offline input requires the verified native worker port')
        if set(options) not in ({'offline_dir'}, {'offline_store'}):
            raise ValueError('Offline input accepts exactly one declared store')
        self.model, self.options, self.journal = model, options, journal

    def lookup(self, request):
        record = request_record(request)
        reply = self.journal.offline_lookup(record)
        if reply['status'] == 'pending':
            error = PromptResponsePending(reply['detail'])
            error.call = reply['call']
            raise error
        if reply['status'] != 'response':
            raise DataflowError('INTERNAL_PROTOCOL', 'Unknown offline lookup result')
        return OperatorLLMResponse(reply['content'], metadata=reply['metadata'])

    async def execute(self, request):
        from demiflow.operator_llm.client import _journal_io
        return await _journal_io(self.lookup, request)

    async def aclose(self):
        pass  # The run owns the port; no worker file/database was opened.
