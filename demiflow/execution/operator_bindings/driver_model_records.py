"""Operator-owned private request semantics behind closed driver capabilities."""
from dataclasses import replace
import math
import re
import threading

from demiflow.execution.contracts.dataflow import NativeJournalReply, thaw_record_value
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.driver_operators import DriverHistoryDeclaration, DriverRecordDeclaration, DriverOperatorBindings
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, identity
from demiflow.execution.contracts.dataflow_codec import private_prompt_rpc_id as _rpc_id
from demiflow.operator_llm.journal import RequestRecord

_PROMPT_OPERATIONS = frozenset({'lookup', 'reserve', 'reserve_http_retry', 'response', 'failed', 'references'})
_EMBEDDING_OPERATIONS = frozenset({'lookup', 'reserve', 'reserve_http_retry', 'response', 'failed', 'references'})


def _declaration_id(node, route=None):
    return identity(['private-history-declaration', node, route])


def _private_configuration(config, *, embedding=False):
    # Only the private request adapter's semantic fields survive construction.
    # Code pins, model factories and execution policy stay with sealed program
    # owners; retaining another full config here would duplicate their bytes.
    result = {'private_journal': config['private_journal'], 'max_requests': config['max_requests']}
    if embedding:
        result['max_batch'] = config.get('max_batch')
    result['options'] = {'http_error_retry': config.get('options', {}).get('http_error_retry')}
    return result


class DriverModelRecords:
    """Fixed semantic adapter; receives no run, journal service, db or store."""
    def __init__(self, nodes, *, action_id, action_kind, replaying, managed, bounds, limits, ports,
                 image_handler=None, object_reference_name=None):
        self.action_id, self.bounds, self.limits, self.ports = action_id, bounds, limits, ports
        self.image_handler = image_handler
        self.offline_declarations = {}
        self.response_records = {}
        self.object_reference_name = object_reference_name
        self._stopped = False
        self.prompt_nodes, self.embedding_nodes, self.native_routes = {}, {}, set()
        self.journals, self.lock, self.closed = {}, threading.Lock(), False
        for node in nodes:
            if node.kernel.kind not in {'prompt', 'embedding', 'agent'}:
                continue
            config = thaw_record_value(node.kernel.configuration)
            from demiflow.operator_llm.response_records import response_record_policy
            for route, child in (config['routes'].items() if 'routes' in config else ((None, config),)):
                policy = response_record_policy(child.get('options'))
                if policy is not None:
                    scope = identity(['optional-response-record-v1', action_id, node.occurrence_id,
                                      route, node.program_ref.digest])
                    self.response_records[(node.occurrence_id, route)] = (scope, policy)
            if node.kernel.kind == 'embedding' and config.get('private_journal') is not None:
                self.embedding_nodes[node.occurrence_id] = _private_configuration(config, embedding=True)
            if node.kernel.kind not in {'prompt', 'agent'}:
                continue
            for route, child in (config['routes'].items() if 'routes' in config else ((None, config),)):
                if set(child.get('options', {})) & {'offline_dir', 'offline_store'}:
                    self.offline_declarations[(node.occurrence_id, route)] = offline_declaration(child)
            if 'routes' in config:
                for route, child in config['routes'].items():
                    if child.get('private_journal') is not None:
                        self.prompt_nodes[(node.occurrence_id, route)] = {**_private_configuration(child), 'group_max_requests': config['max_requests']}
                    elif not set(child.get('options', {})) & {'offline_dir', 'offline_store'}:
                        self.native_routes.add(node.occurrence_id)
            elif config.get('private_journal') is not None:
                self.prompt_nodes[(node.occurrence_id, None)] = _private_configuration(config)
        delivery = {'take', 'take_all', 'iter_rows', 'iter_batches', 'run'}
        if self.embedding_nodes and action_kind not in delivery:
            raise RecoveryContractError('Native embedding recovery cannot coexist with a private SQLite journal; '
                                        'explicit private journals require a delivery-only terminal')
        if self.embedding_nodes and managed:
            raise RecoveryContractError('Managed execution requires the native embedding journal')
        materialize = action_kind == 'materialize' and all(route is None for _, route in self.prompt_nodes)
        if self.prompt_nodes and (managed or action_kind not in delivery | {'run_stream'} and not materialize):
            raise RecoveryContractError('Private Prompt SQLite requires unmanaged delivery or ordinary current-attempt materialization; managed writes/recovery cannot coexist')
        if (self.prompt_nodes or self.embedding_nodes) and replaying:
            raise RecoveryContractError('Cannot resume attempt-only private model journal delivery')
        declarations, facts = [], {}
        ceiling = limits['max_requests']
        for (node, route), config in (*self.prompt_nodes.items(),
                *(((node, None), config) for node, config in self.embedding_nodes.items())):
            options = config['private_journal']
            maximum = ceiling if config['max_requests'] is None else config['max_requests']
            semantic = node if route is None else identity(['routed-prompt-route-v1', node, route])
            components = {'requests': ceiling, 'requests-' + identity(semantic): maximum}
            if route is not None:
                group = config['group_max_requests']
                components['requests-' + identity(node)] = ceiling if group is None else group
            declarations.append(DriverHistoryDeclaration(_declaration_id(node, route), node,
                str(options['path']), options.get('max_requests', config['max_requests']),
                options.get('timeout_s', 30), options.get('read_only', False),
                options.get('throughput'), components))
        if self.prompt_nodes:
            facts[action_id + '-private-prompt-journal'] = {
                'schema': 'demiflow.private_prompt_delivery.v1', 'recovery': 'attempt_only',
                'request_authority': 'declared_private_sqlite', 'admission': 'run_before_private',
                'nodes': [{'occurrence': node, 'route': route} for node, route in self.prompt_nodes]}
        if self.embedding_nodes:
            facts[action_id + '-private-embedding-journal'] = {
                'schema': 'demiflow.private_embedding_delivery.v1', 'recovery': 'attempt_only',
                'request_authority': 'declared_private_sqlite', 'admission': 'run_before_private',
                'nodes': sorted(self.embedding_nodes)}
        records = tuple(DriverRecordDeclaration(scope, node, policy['max_record_bytes'],
                        policy['max_records'], policy['storage_bytes'])
                        for (node, route), (scope, policy) in self.response_records.items())
        ports.bind_histories(tuple(declarations), facts=facts,
                             namespaces=('embedding-request-membership',), records=records)
        for node in {*(node for node, _ in self.prompt_nodes), *self.embedding_nodes}:
            ports.restrict_recovery(node)

    def journal(self, node, route=None):
        from demiflow.operator_llm.sqlite_journal import SQLitePromptJournal
        with self.lock:
            if self.closed:
                raise DataflowError('FENCED', 'Private journal owner is closed')
            key = node, route
            if key not in self.journals:
                config = self.embedding_nodes.get(node) or self.prompt_nodes[key]
                self.journals[key] = SQLitePromptJournal.from_history(
                    self.ports.open_history(_declaration_id(node, route)),
                    legacy_source=config['private_journal'].get('legacy_source'))
            return self.journals[key]

    def handle(self, command, request, value):
        if command.operation == 'optional_document':
            return self.optional_request(command, None, None)
        if command.operation == 'bind_membership':
            if (type(request) is not dict or set(request) != {'native_occurrence', 'request_key'}
                    or request['request_key'] != command.request_key):
                raise DataflowError('INVALID_CONTRACT', 'Membership requires the exact bounded original identity')
            key = identity(['embedding-request-membership', request['native_occurrence']])
            if (set(command.options) != {'membership_key', 'request_key'}
                    or command.options['membership_key'] != key
                    or command.options['request_key'] != command.request_key
                    or command.reservation is not None or command.value_ref is not None):
                raise DataflowError('INVALID_CONTRACT', 'bind_membership differs from the native request')
            self.ports.bind_fact('embedding-request-membership', (request['native_occurrence'],),
                                 {'request_key': command.request_key})
            return NativeJournalReply(command.operation_id, None, None)
        record = RequestRecord(request)
        if record.request_key != command.request_key:
            raise DataflowError('INVALID_CONTRACT', 'native request_key does not match the request')
        if command.operation == 'offline_lookup':
            return self.offline_lookup(command, record)
        if command.operation == 'stage_image' and self.image_handler is not None:
            return self.image_handler(command, record)
        if command.operation == 'media_references':
            return self.media_references(command, record)
        if command.node_id in self.embedding_nodes:
            return private_embedding_request(self, command, record, value)
        if is_private_prompt_request(self, command, record):
            return private_prompt_request(self, command, record, value)
        raise DataflowError('INVALID_CONTRACT', 'Action declares no request-record writer for this command')

    def optional_request(self, command, request, value):
        import json
        arguments = dict(command.options['arguments'])
        route = arguments.pop('route', None)
        entry = self.response_records.get((command.node_id, route))
        if entry is None:
            raise DataflowError('FENCED', 'Node has no sealed optional response record declaration')
        scope, policy = entry
        reading = command.options['method'] == 'read'
        expected = 'with_references' if reading else 'failed'
        if set(arguments) != {expected} or type(arguments[expected]) is not bool:
            raise DataflowError('INVALID_CONTRACT', 'Optional record arguments differ from the sealed protocol')
        original = command.options['input_document']
        encoded = command.options['value_document']
        if len(original) + (len(encoded) if encoded is not None else 0) > policy['max_record_bytes']:
            return NativeJournalReply(command.operation_id, None if reading else False, None)
        memory = self.ports.control_memory()
        decode = json.loads if memory is None else memory.decode
        request = RequestRecord(decode(original))
        if (request.request_key != command.request_key
                or type(request.get('native_occurrence')) is not str
                or not re.fullmatch('[0-9a-f]{64}', request['native_occurrence'])):
            raise DataflowError('INVALID_CONTRACT', 'Optional response record differs from its original request/member')
        if reading:
            saved = self.ports.read_record(scope, command.request_key) if policy['reuse'] else None
            response = None
            if saved is not None:
                stored_request, stored_value = saved
                if decode(stored_request) != dict(request):
                    raise DataflowError('CORRUPT_ARTIFACT', 'Stored response request identity differs')
                response = decode(stored_value)
                # Controller decoding is already inside its original control
                # grant. Before transferring a reply, prove that the worker's
                # one sealed lookup slot covers request and response copies.
                from demiflow.operator_llm.response_records import _record_shape, lookup_buffer_bytes
                try:
                    _record_shape((request, response), lookup_buffer_bytes(policy))
                except OverflowError:
                    response = None
            if response is not None and arguments['with_references']:
                response = {'response': response, 'references': None}
            return NativeJournalReply(command.operation_id, response, None)
        value = decode(encoded)
        if type(value) is not dict:
            raise DataflowError('INVALID_CONTRACT', 'Optional response record requires a bounded document')
        failed = arguments['failed'] or ('status_code' in value and not 200 <= value['status_code'] < 300)
        key = identity(['optional-failure', command.request_key]) if failed else command.request_key
        result = self.ports.store_record(scope, key, original, encoded, failed=failed)
        return NativeJournalReply(command.operation_id, result, None)

    def media_references(self, command, record):
        from pathlib import Path
        from urllib.parse import unquote, urlsplit
        register = command.options.get('register', False)
        if type(register) is not bool:
            raise DataflowError('INVALID_CONTRACT', 'media_references register must be a bool')
        body = record.get('body')
        refs = [record.get('image'), body.get('image') if type(body) is dict else None, record.get('input_ref')]
        names = []
        for ref in refs:
            if type(ref) is not dict or set(ref) != {'uri', 'sha256'}:
                continue
            uri = urlsplit(ref['uri'])
            if uri.scheme != 'file' or self.object_reference_name is None:
                continue
            name = self.object_reference_name(Path(unquote(uri.path)), ref['sha256'], register=register)
            if name is not None:
                names.append(name)
        return NativeJournalReply(command.operation_id, names, None)

    def offline_lookup(self, command, record):
        from demiflow.operator_llm.journal import request_key
        from demiflow.operator_llm.offline import PromptResponsePending
        if (command.reservation is not None or command.value_ref is not None
                or set(command.options) not in (set(), {'route'})
                or command.options and (type(command.options['route']) is not str or not command.options['route'])):
            raise DataflowError('INVALID_CONTRACT', 'Offline lookup cannot override its sealed store')
        original = dict(record)
        if original.pop('request_sha256', None) != request_key(original):
            raise DataflowError('INVALID_CONTRACT', 'Offline request content digest differs')
        declaration = self.offline_declarations.get((command.node_id, command.options.get('route')))
        if declaration is None:
            raise DataflowError('INVALID_CONTRACT', 'Offline input has no original sealed occurrence/route')
        options, model = declaration
        if record.get('model') != model.name:
            raise DataflowError('INVALID_CONTRACT', 'Offline model differs from its sealed declaration')
        if 'offline_store' in options:
            from demiflow.operator_llm.sqlite_offline import SQLiteOfflinePromptClient
            client = SQLiteOfflinePromptClient(model, options)
        else:
            from demiflow.operator_llm.offline import OfflinePromptClient
            client = OfflinePromptClient(model, options)
        try:
            try:
                response = client.lookup_record(dict(record), max_bytes=self.bounds.max_control_bytes,
                    memory_admission=self.ports.control_memory())
                result = {'status': 'response', 'content': response.content, 'metadata': response.metadata}
            except PromptResponsePending as error:
                result = {'status': 'pending', 'detail': str(error), 'call': error.call}
        finally:
            journal = getattr(client, 'journal', None)
            if journal is not None:
                journal.close()
        return NativeJournalReply(command.operation_id, None, self.ports.stage_json(result))

    def close(self, deadline):
        self.closed = True
        first_error = None
        for journal in self.journals.values():
            try:
                journal.close()
            except BaseException as error:
                if first_error is None:
                    first_error = error
        if first_error is not None:
            raise first_error
        if self.image_handler is not None:
            self.image_handler.close()
        self.journals.clear()
        self.prompt_nodes.clear()
        self.embedding_nodes.clear()
        self.native_routes.clear()
        self.offline_declarations.clear()
        self.response_records.clear()
        self.image_handler = None
        self._stopped = True

    def physically_stopped(self):
        return self._stopped

    def bindings(self):
        # Construction has returned: config thaw, declaration lists and fact
        # documents are gone. Keep only this owner's closed retained shape.
        from demiflow.execution.contracts.control_memory import owned_control_memory
        from dataclasses import fields
        offline = tuple((key, options, tuple(getattr(model, field.name) for field in fields(model)))
                        for key, (options, model) in self.offline_declarations.items())
        retained = owned_control_memory((self.action_id, self.limits, self.prompt_nodes,
            self.embedding_nodes, self.native_routes, offline, self.response_records), maximum=2**63 - 1)
        # Fixed owner/lock/capability shells plus every lazily opened semantic
        # journal wrapper. Actual history storage belongs to the original port.
        retained += 4096 + 2048 * (len(self.prompt_nodes) + len(self.embedding_nodes))
        if self.image_handler is not None:
            # Includes its full finite proof cache, not current occupancy.
            retained += self.image_handler.workspace_bound
        return DriverOperatorBindings(self.handle, self.close, self.physically_stopped, retained)

def is_private_prompt_request(owner, command, request):
    nodes = owner.prompt_nodes
    if (command.node_id, None) in nodes or 'prompt_route' in command.options:
        return True
    if any(node == command.node_id for node, _ in nodes):
        if 'native_occurrence' in request and command.node_id in owner.native_routes:
            return False
        raise DataflowError('INVALID_CONTRACT', 'Private routed Prompt requires its sealed route and row scope')
    return False

def private_prompt_request(owner, command, request, value):
    route, scope = command.options.get('prompt_route'), command.options.get('row_scope')
    if (command.operation not in _PROMPT_OPERATIONS or command.reservation is not None
            or type(scope) is not str or not re.fullmatch('[0-9a-f]{64}', scope)
            or route is not None and type(route) is not str
            or (command.node_id, route) not in owner.prompt_nodes
            or 'native_occurrence' in request or 'native_response_bytes' in request
            or command.operation_id != _rpc_id(command, scope, route)):
        raise DataflowError('INVALID_CONTRACT', 'Private Prompt RPC differs from its sealed route/row scope')
    options = {key: value for key, value in command.options.items() if key not in {'prompt_route', 'row_scope'}}
    expected = ({'with_references'} if command.operation == 'lookup' and options else
                {'expected_attempt', 'expected_status', 'max_attempts'} if command.operation == 'reserve_http_retry' else set())
    if (set(options) != expected or 'with_references' in options and type(options['with_references']) is not bool
            or command.operation in {'lookup', 'reserve', 'references', 'reserve_http_retry'} and command.value_ref is not None):
        raise DataflowError('INVALID_CONTRACT', 'Private Prompt RPC contains undeclared fields')
    config = owner.prompt_nodes[(command.node_id, route)]
    if command.operation == 'reserve_http_retry':
        from demiflow.operator_llm.http_retry import http_error_retry_policy
        policy = http_error_retry_policy(config['options'].get('http_error_retry'))
        if (policy is None or type(options['expected_attempt']) is not int
                or not 1 <= options['expected_attempt'] <= policy['max_retries']
                or type(options['expected_status']) is not int
                or options['expected_status'] not in policy['statuses']
                or type(options['max_attempts']) is not int
                or options['max_attempts'] != policy['max_retries'] + 1):
            raise DataflowError('INVALID_CONTRACT', 'Private Prompt retry differs from its sealed finite policy')
    journal = owner.journal(command.node_id, route)
    if command.operation == 'lookup':
        refs = options.get('with_references', False)
        value = journal.lookup_bounded(request, max_bytes=owner.bounds.max_control_bytes, with_references=refs,
                                       memory_admission=owner.ports.control_memory())
        if refs:
            response, references = value
            value = None if response is None else {'response': response, 'references': references}
        return NativeJournalReply(command.operation_id, value, None)
    if command.operation not in {'reserve', 'reserve_http_retry'}:
        return _record_result(journal, replace(command, options=options), request, value)
    if command.operation == 'reserve' and journal.lookup_bounded(request, max_bytes=owner.bounds.max_control_bytes,
            memory_admission=owner.ports.control_memory()) is not None:
        return NativeJournalReply(command.operation_id, False, None)
    if journal.read_only:
        raise PermissionError('Read-only private Prompt cache cannot send provider requests')
    retry = options.get('expected_attempt') if command.operation == 'reserve_http_retry' else 0
    reservation = identity(['private-prompt-admission', command.action_id, command.node_id, route, scope, command.request_key, retry])
    from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
    from demiflow.operator_llm.errors import PromptBudgetExceededError
    try:
        owner.ports.reserve_private(reservation, declaration_id=_declaration_id(command.node_id, route))
    except ExecutionBudgetExceeded as error:
        raise PromptBudgetExceededError('Operator LLM request budget exhausted') from error
    # No refund or cross-database atomicity claim. Original SQLite owns the HTTP
    # lease/retry decision and response; run admission only precedes that work.
    reserved = (journal.reserve_http_retry(request, **options, memory_admission=owner.ports.control_memory())
                if retry else journal.reserve(request))
    return NativeJournalReply(command.operation_id, bool(reserved), None)

def private_embedding_request(owner, command, request, value):
    from demiflow.execution.contracts.dataflow_codec import private_embedding_rpc_id as _private_embedding_rpc_id
    config = owner.embedding_nodes[command.node_id]
    scope, part = command.options.get('row_scope'), command.options.get('request_part')
    if (command.operation not in _EMBEDDING_OPERATIONS or command.reservation is not None
            or 'native_occurrence' in request or 'native_response_bytes' in request
            or type(scope) is not str or not re.fullmatch('[0-9a-f]{64}', scope)
            or type(part) is not int or not 0 <= part < int(config.get('max_batch') or 256)
            or command.operation_id != _private_embedding_rpc_id(command)):
        raise DataflowError('INVALID_CONTRACT', 'Private embedding does not accept native recovery operations')
    options = {k: v for k, v in command.options.items() if k not in {'row_scope', 'request_part'}}
    expected_options = ({'with_references'} if command.operation == 'lookup' and options else
                        {'expected_attempt', 'expected_status', 'max_attempts'}
                        if command.operation == 'reserve_http_retry' else set())
    if (set(options) != expected_options
            or 'with_references' in options and type(options['with_references']) is not bool
            or command.operation in {'lookup', 'reserve', 'references', 'reserve_http_retry'} and command.value_ref is not None):
        raise DataflowError('INVALID_CONTRACT', 'Private embedding command contains undeclared fields')
    if command.operation == 'reserve_http_retry':
        from demiflow.operator_llm.http_retry import http_error_retry_policy
        policy = http_error_retry_policy(config['options'].get('http_error_retry'))
        if (policy is None or type(options['expected_attempt']) is not int
                or not 1 <= options['expected_attempt'] <= policy['max_retries']
                or type(options['expected_status']) is not int
                or options['expected_status'] not in policy['statuses']
                or type(options['max_attempts']) is not int
                or options['max_attempts'] != policy['max_retries'] + 1):
            raise DataflowError('INVALID_CONTRACT', 'Private embedding retry differs from its sealed finite policy')
    journal = owner.journal(command.node_id)
    if command.operation == 'lookup':
        with_references = command.options.get('with_references', False)
        value = journal.lookup_bounded(request, max_bytes=owner.bounds.max_control_bytes,
                                       with_references=with_references, memory_admission=owner.ports.control_memory())
        if with_references:
            response, references = value
            value = None if response is None else {'response': response, 'references': references}
        return NativeJournalReply(command.operation_id, value, None)
    if command.operation not in {'reserve', 'reserve_http_retry'}:
        return _record_result(journal, replace(command, options=options), request, value)
    # Confirmed cache replay consumes no fresh request budget. Pending/failed
    # intent remains an error in the ORIGINAL journal, never a cache miss.
    if command.operation == 'reserve' and journal.lookup_bounded(request, max_bytes=owner.bounds.max_control_bytes,
                              memory_admission=owner.ports.control_memory()) is not None:
        return NativeJournalReply(command.operation_id, False, None)
    if journal.read_only:
        raise LookupError('Embedding request missing from read-only journal: ' + command.request_key)
    retry = options.get('expected_attempt') if command.operation == 'reserve_http_retry' else 0
    reservation = identity(['private-embedding-admission', command.action_id,
                            command.node_id, scope, part, command.request_key] + ([retry] if retry else []))
    from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
    from demiflow.operator_llm.errors import PromptBudgetExceededError
    try:
        owner.ports.reserve_private(reservation, declaration_id=_declaration_id(command.node_id))
    except ExecutionBudgetExceeded as error:
        raise PromptBudgetExceededError('Operator LLM request budget exhausted') from error
    # Deliberately no refund/second result write/cross-DB atomicity claim. A
    # crash here keeps the finite admission and makes this run nonresumable.
    reserved = (journal.reserve_http_retry(request, **options, memory_admission=owner.ports.control_memory())
                if retry else journal.reserve(request))
    return NativeJournalReply(command.operation_id, bool(reserved), None)


def _record_result(journal, command, request, value):
    if command.operation == 'references':
        return NativeJournalReply(command.operation_id, journal.references(request), None)
    if command.value_ref is None:
        raise DataflowError('INVALID_CONTRACT', command.operation + ' needs a value ref')
    if command.operation == 'response':
        return NativeJournalReply(command.operation_id, journal.response(request, value), None)
    if command.operation != 'failed':
        raise DataflowError('INVALID_CONTRACT', 'Unsupported explicit record operation')
    if (type(value) is not dict or type(value.get('type')) is not str or len(value['type']) > 128
            or type(value.get('detail')) is not str):
        raise DataflowError('INVALID_CONTRACT', 'Malformed native failure record')
    elapsed = value.get('elapsed_s')
    if elapsed is not None and (type(elapsed) not in (int, float) or not math.isfinite(elapsed) or elapsed < 0):
        raise DataflowError('INVALID_CONTRACT', 'Invalid optional native failure elapsed')
    failure = type(value['type'], (Exception,), {})(value['detail'])
    if 'call' in value:
        failure.call = value['call']
    journal.failed(request, failure, elapsed)
    return NativeJournalReply(command.operation_id, None, None)


def offline_declaration(configuration):
    """Interpret only the original strict JSON KernelSpec offline declaration."""
    from demiflow.operator_llm.model import PromptModel
    options, model = configuration.get('options'), configuration.get('model')
    if type(options) is dict and options.get('response_records', False) is None:
        options = {key: value for key, value in options.items() if key != 'response_records'}
    fields = {'name', 'transport', 'base_url_env', 'api_key_env', 'base_url', 'api_version', 'provider', 'deployment'}
    if type(options) is not dict or set(options) not in ({'offline_dir'}, {'offline_store'}):
        raise DataflowError('INVALID_CONTRACT', 'Occurrence declares no exact offline input store')
    if type(model) is not dict or set(model) != fields:
        raise DataflowError('INVALID_CONTRACT', 'Offline model differs from the sealed complete model shape')
    if (any(type(model[name]) is not str for name in fields - {'provider', 'deployment'})
            or type(model['provider']) is not dict
            or model['deployment'] is not None and type(model['deployment']) is not dict):
        raise DataflowError('INVALID_CONTRACT', 'Offline model has invalid sealed field types')
    return options, PromptModel(**model)


def offline_driver_configuration(declaration):
    """Project the original offline factory's complete strict JSON declaration."""
    from .dataflow_model_factory import PromptFactory
    if declaration is None or declaration.target is not PromptFactory:
        return None
    operation, _settings = declaration.constructor_args
    options = operation.options or {}
    if not set(options) & {'offline_dir', 'offline_store'}:
        return None
    from demiflow.execution.contracts.dataflow_codec import _json_config
    model = operation.config.prompt_definitions[operation.prompt_name].model
    names = ('name', 'transport', 'base_url_env', 'api_key_env', 'base_url', 'api_version', 'provider', 'deployment')
    configuration = {'options': _json_config(options), 'max_requests': operation.max_requests,
                     'model': {name: _json_config(getattr(model, name)) for name in names}}
    offline_declaration(configuration)  # same closed model/options shape as the driver reader
    return configuration


def model_binding_workspace_bound(nodes):
    """Bound the cold JSON copies plus the fixed original adapter indexes.

    Every copied configuration is charged three times for thaw, retained
    semantic indexing and neutral declaration validation. Per declaration the
    new index adds at most three 78-character component names, two 64-character
    identities and fixed dataclass/map shells; the source already charges path,
    throughput and all options. This is a shape bound, never average occupancy.
    """
    from demiflow.execution.contracts.control_memory import owned_control_memory
    total, found = 4096, False  # fixed adapter shells, only if a model exists
    for node in nodes:
        if node.kernel.kind not in {'prompt', 'embedding', 'agent'}:
            continue
        found = True
        config = node.kernel.configuration
        source = owned_control_memory(config, maximum=2**63 - 1)
        count = len(config.get('routes', {})) or 1
        # Each entry: three component key/value pairs, node/declaration/hash
        # identities, dict entries, immutable DTO, fact record and indexes.
        entry = 3 * (128 + 256 + 4 * 78 + 272) + 6 * (128 + 256 + 4 * 64) + 2048
        total += 3 * source + 3 * count * entry
    return total if found else 0
