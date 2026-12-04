"""Fixed capabilities over the original driver journal and artifact owners."""
import json
import threading

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.driver_operators import DriverHistoryDeclaration, DriverRecordDeclaration, DriverOperatorPorts
from demiflow.execution.contracts.recovery_contract import document, identifier, identity
from .request_history import RequestHistory


def _current(service, occurrence=None):
    current = getattr(service._control_local, 'authorized_dispatch', None)
    if current is None:
        raise DataflowError('FENCED', 'Operator port requires the original authenticated dispatch')
    event, lease = current
    if (service._closed or event.kind != 'native_request'
            or occurrence is not None and event.payload.get('node_id') != occurrence):
        raise DataflowError('FENCED', 'Operator port differs from its authenticated occurrence')
    service._check_grant()
    return event, lease


def operator_ports(service):
    """Create one closed set of capabilities; no owner object crosses the port."""
    def bind_histories(declarations, *, facts, namespaces, records=()):
        if (type(declarations) is not tuple or len(declarations) > service._bounds.max_nodes
                or any(type(item) is not DriverHistoryDeclaration for item in declarations)):
            raise DataflowError('INVALID_CONTRACT', 'History declarations must be sealed and bounded')
        if (type(records) is not tuple or len(records) > 32 * service._bounds.max_nodes
                or any(type(item) is not DriverRecordDeclaration for item in records)
                or len({item.declaration_id for item in records}) != len(records)):
            raise DataflowError('INVALID_CONTRACT', 'Optional document declarations must be sealed and bounded')
        bound = {item.declaration_id: item for item in declarations}
        if len(bound) != len(declarations):
            raise DataflowError('INVALID_CONTRACT', 'History declarations have duplicate identities')
        if (type(facts) is not dict or type(namespaces) is not tuple
                or len(facts) > 2 or len(namespaces) > 1):
            raise DataflowError('INVALID_CONTRACT', 'Operator fact namespaces must be bounded')
        for slot in (*facts, *namespaces):
            identifier(slot)
        for item in declarations:
            if (item.components.get('requests') != service._action.context.limits['max_requests']
                    or len(item.components) > 3):
                raise DataflowError('FENCED', 'Private components differ from the sealed run ceiling')
        with service._lock:
            if service._closed or service._leases or hasattr(service, '_operator_history_declarations'):
                raise DataflowError('FENCED', 'Operator declarations must precede worker admission')
            hold = service._request_budget_hold or service._request_budget_workspace
            if service._control_budget is not None and (hold is None or hold.released):
                raise DataflowError('FENCED', 'Operator declarations have no original cold residency')
            service._request_budget_hold = hold
            service._request_budget_workspace = None
            service._operator_history_declarations = bound
            service._operator_histories = {}
            service._operator_record_declarations = {item.declaration_id: item for item in records}
            service._operator_history_lock = threading.Lock()
            service._operator_fact_slots = frozenset(facts)
            service._operator_fact_namespaces = frozenset(namespaces)
        from .dataflow_authority import bind_private_storage
        bind_private_storage(service, declarations)
        for slot, value in facts.items():
            document(value, service._bounds.max_control_bytes)
            service._journal.bind_source(service._fence, slot, value)

    def history_declaration(declaration_id):
        declaration = getattr(service, '_operator_history_declarations', {}).get(declaration_id)
        if declaration is None:
            raise DataflowError('FENCED', 'Operator history has no sealed original declaration')
        _current(service, declaration.occurrence_id)
        return declaration

    def open_history(declaration_id):
        declaration = history_declaration(declaration_id)
        with service._operator_history_lock:
            history = service._operator_histories.get(declaration_id)
            if history is None:
                from .dataflow_authority import private_storage
                path, disk = private_storage(service, declaration.path)
                history = RequestHistory(path, declaration.max_requests,
                    timeout_s=min(declaration.timeout_s, service._bounds.timeout_ms / 1000),
                    read_only=declaration.read_only, throughput=declaration.throughput, max_disk_bytes=disk)
                service._operator_histories[declaration_id] = history
            return history

    def reserve_private(reservation_id, *, declaration_id):
        declaration = history_declaration(declaration_id)
        identifier(reservation_id)
        service._check_model_admission()
        service._journal.reserve_budgets(service._fence, reservation_id,
            {name: (1, ceiling) for name, ceiling in declaration.components.items()})

    def fact_slot(namespace, parts):
        _current(service)
        if namespace not in getattr(service, '_operator_fact_namespaces', ()):
            raise DataflowError('FENCED', 'Operator fact namespace is not declared')
        if type(parts) is not tuple or not 1 <= len(parts) <= 4:
            raise DataflowError('INVALID_CONTRACT', 'Operator fact identity must be finite')
        for part in parts:
            identifier(part)
        return identity([namespace, *parts])

    def bind_fact(namespace, parts, value):
        slot = fact_slot(namespace, parts)
        document(value, service._bounds.max_control_bytes)
        service._journal.bind_source(service._fence, slot, value)

    def read_fact(namespace, parts):
        return service._journal.source_binding(fact_slot(namespace, parts),
                                               memory_admission=service.control_memory_port())

    def read_json(ref):
        _current(service)
        return service.read_control_json(ref)

    def stage_json(value):
        _current(service)
        memory = service.control_memory_port()
        if memory is not None:
            memory.admit_value(value)
        document(value, service._bounds.max_control_bytes)
        encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode('utf-8')
        return service._store.put(iter((encoded,)), max_bytes=service._bounds.max_control_bytes,
                                  media_type='application/json')

    def record_declaration(declaration_id, key):
        identifier(key)
        declaration = getattr(service, '_operator_record_declarations', {}).get(declaration_id)
        if declaration is None:
            raise DataflowError('FENCED', 'Optional document has no sealed original declaration')
        _current(service, declaration.occurrence_id)
        return declaration

    def record_connection(*, write):
        from demiflow.execution.storage.optional_index import optional_index
        declarations = service._operator_record_declarations.values()
        # Four coexisting page copies (main/rollback/SQLite write workspace)
        # and fixed headers, all charged to the existing artifact byte ledger.
        capacity = 65536 + 4 * sum(item.storage_bytes + 1024 * item.max_records + 16384 for item in declarations)
        return optional_index(service._journal, service._fence, service._store,
                              capacity=capacity, write=write, memory=service.control_memory_port())

    def read_record(declaration_id, key):
        from .run_records import read_record as read
        return read(record_connection, record_declaration(declaration_id, key), key,
                    memory=service.control_memory_port())

    def store_record(declaration_id, key, request, value, *, failed=False):
        from .run_records import store_record as store
        return store(record_connection, record_declaration(declaration_id, key),
                     key, request, value, failed=failed)

    def restrict_recovery(occurrence):
        if service._leases or service._closed:
            raise DataflowError('FENCED', 'Cold operator restriction must precede worker admission')
        if occurrence not in {item.occurrence_id for item in service._operator_history_declarations.values()}:
            raise DataflowError('FENCED', 'Recovery restriction is outside the sealed operator declarations')
        return service._restrict_recovery(occurrence)

    return DriverOperatorPorts(bind_histories, open_history, reserve_private, bind_fact,
        read_fact, read_json, stage_json, service.control_memory_port, restrict_recovery, read_record, store_record)


def bind_operator_bindings(service, bindings):
    """Adopt the fixed adapter on the exact cold hold before its caller exits."""
    from demiflow.execution.contracts.driver_operators import DriverOperatorBindings
    if type(bindings) is not DriverOperatorBindings:
        raise DataflowError('INVALID_CONTRACT', 'Driver operator binding must have the closed contract')
    with service._lock:
        if service._closed or service._leases or getattr(service, '_operator_bindings', None) is not None:
            raise DataflowError('FENCED', 'Driver operator binding must precede worker admission')
        hold = service._request_budget_hold or service._request_budget_workspace
        if service._control_budget is not None and (hold is None or hold.released):
            raise DataflowError('FENCED', 'Driver operator binding has no original cold residency')
        service._operator_bindings = bindings
        service._request_budget_hold = hold
        service._request_budget_workspace = None


def binding_retained_bytes(service):
    """Bound only original neutral declaration/index storage owned by 15.

    The domain supplies its own closed byte bound. This owner never inspects a
    bound method, closure or domain implementation to infer memory ownership.
    """
    from dataclasses import fields
    from demiflow.execution.contracts.control_memory import owned_control_memory
    declarations = getattr(service, '_operator_history_declarations', {})
    history_values = tuple((key, tuple(getattr(item, field.name) for field in fields(item)))
                           for key, item in declarations.items())
    own = (service._request_budget_scope, service._request_budget_declarations,
           history_values, getattr(service, '_operator_fact_slots', frozenset()),
           getattr(service, '_operator_fact_namespaces', frozenset()),
           tuple(tuple(getattr(item, field.name) for field in fields(item))
                 for item in getattr(service, '_operator_record_declarations', {}).values()))
    # Per-history map slots, wrapper, lock and path reservation indexes remain
    # bounded by the original sealed declarations, even before first lookup.
    size = 2048 + 2048 * len(declarations) + owned_control_memory(own, maximum=2**63 - 1)
    binding = getattr(service, '_operator_bindings', None)
    return size + (binding.retained_bytes if binding is not None else 0)


def close_operator_bindings(service, *, deadline):
    """Keep the original owner alive until service work and real writers exit."""
    import time
    bindings = getattr(service, '_operator_bindings', None)
    if bindings is None:
        return

    def close_owned():
        for worker in service._workers:
            worker.join()
        try:
            bindings.close(deadline)
        except BaseException as error:
            service._private_close_error = error

    thread = threading.Thread(target=close_owned, name='dataflow-operator-close', daemon=True)
    service._private_close_thread = thread
    thread.start()
    thread.join(max(0.0, deadline - time.monotonic()))
    if not thread.is_alive() and getattr(service, '_private_close_error', None) is not None:
        raise service._private_close_error


def reserve_received_storage(action, maximum, byte_limit, node_id):
    """Retain the original finite received-object and scratch admission totals."""
    if (type(maximum) is not int or maximum < 0 or type(byte_limit) is not int
            or not 0 < byte_limit <= 64 * 1024**2):
        raise DataflowError('INVALID_CONTRACT', 'Received storage admission requires finite sealed counts')
    identifier(node_id)
    run = action.context
    reservation = 'images-' + identity(node_id)
    run.reserve('output_admission_bytes', maximum * byte_limit,
        reservation_id=reservation, ceiling=run.limits['max_output_bytes'])
    run.reserve('image_scratch_admission_bytes', maximum * (3 * byte_limit + 65536) + 1024,
        reservation_id=reservation, ceiling=run.limits['max_scratch_bytes'])
    run.journal.storage_usage()
