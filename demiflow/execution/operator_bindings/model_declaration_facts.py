"""Model configuration facts without lowering or constructing an instance."""
from demiflow.data.plan import EmbeddingMapOp, AgentMapOp, SearchWebOp, VectorSearchOp
from demiflow.operator_llm.declaration import PromptCallSpec
from demiflow.execution.contracts.dataflow import thaw_json as _json_config
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity

def _model_identity(value):
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    try:
        return identity(value)
    except RecoveryContractError as error:
        raise DataflowError('INVALID_CONTRACT', 'Model configuration must be bounded strict JSON') from error

def _prompt_model_json(model):
    return {'name': model.name, 'transport': model.transport, 'base_url_env': model.base_url_env,
            'api_key_env': model.api_key_env, 'base_url': model.base_url, 'api_version': model.api_version,
            'provider': _json_config(model.provider),
            'deployment': _json_config(model.deployment) if model.deployment is not None else None}

def _base_model(operation):
    if isinstance(operation, PromptCallSpec):
        prompt = operation.config.prompt_definitions[operation.prompt_name]
        from demiflow.operator_llm.model import MANAGED_MODEL_TRANSPORT
        managed = prompt.model.transport == MANAGED_MODEL_TRANSPORT
        # A fitted model runs in this node with the resources its declaration names.
        declared = getattr(operation.native_options, 'worker_resources', None) or {}
        gpu = prompt.model.transport == 'diffusers' or managed and bool(declared.get('gpu'))
        role = 'gpu' if gpu else 'cpu' if managed else 'remote_api'
        config = {'prompt_name': operation.prompt_name, 'inputs': _json_config(operation.inputs),
                  'output': operation.output, 'outputs': _json_config(operation.outputs),
                  'options': _json_config(operation.options or {}), 'max_requests': operation.max_requests,
                  'response_format': prompt.response_format, 'model': _prompt_model_json(prompt.model),
                  'content_hash': operation.config.content_hash}
        kind, state, effect = 'prompt', 'none', 'journaled'
        from demiflow.operator_llm.flow_contract import private_prompt_declaration
        private = private_prompt_declaration(operation.options)
        if private is not None:
            if prompt.response_format == 'image' or prompt.model.deployment is not None:
                raise DataflowError('UNSUPPORTED_CAPABILITY', 'Private Prompt cache requires external text HTTP delivery')
            config['private_journal'] = private
            config['collect_journal_totals'] = (operation.options or {}).get('collect_journal_totals', True)
            if type(config['collect_journal_totals']) is not bool:
                raise DataflowError('INVALID_CONTRACT', 'collect_journal_totals must be boolean')
            state = 'nonrecoverable'
    elif isinstance(operation, EmbeddingMapOp):
        config = {'inputs': _json_config(operation.inputs), 'output': operation.output,
                  'max_batch': operation.batch_size, 'flush_interval': operation.flush_interval,
                  'concurrency': operation.concurrency, 'model_contract': _json_config(operation.model_contract)}
        kind, state, effect, role = 'embedding', 'none', 'journaled', 'remote_api'
        actor = getattr(operation.callable.target, '__self__', None)
        service = getattr(actor, 'service', None)
        policy_ref = getattr(actor, '_request_policy', None)
        if policy_ref is not None:
            config['request_policy_ref'] = policy_ref
        if service is not None and service.gpus:
            config['managed_http_devices'] = {'indices': list(service.gpus),
                'device_order': service.env.get('CUDA_DEVICE_ORDER')}
            role = 'gpu'
        if 'http_error_retry' in getattr(actor, 'options', {}):
            config['options'] = {'http_error_retry': _json_config(actor.options['http_error_retry'])}
        private = getattr(actor, 'options', {}).get('sqlite_journal')
        if private is not None:
            from demiflow.embeddings.flow_contract import embedding_facts
            declared = embedding_facts(operation)['arguments']
            # Only explicit legacy cache declarations add fields. Existing
            # native configuration/identity bytes remain unchanged.
            config['private_journal'] = _json_config(declared['options']['sqlite_journal'])
            config['max_requests'] = declared['max_requests']
            config['collect_journal_totals'] = declared['options'].get('collect_journal_totals', True)
            state = 'nonrecoverable'
    elif isinstance(operation, AgentMapOp):
        environment = operation.environment
        runtime_kind = getattr(environment, 'runtime', 'demiflow') if environment is not None else 'demiflow'
        controls = operation.stream_options
        config = {'concurrency': controls.concurrency, 'queue_depth': controls.queue_depth,
                  'label': controls.label, 'runtime': runtime_kind,
                  'resources': getattr(environment, 'resources', None)}
        kind, state = 'agent', 'nonrecoverable' if runtime_kind == 'codex' else 'none'
        effect = 'unknown_replay_forbidden' if runtime_kind == 'codex' else 'journaled'
        role = 'remote_api'
    elif isinstance(operation, (SearchWebOp, VectorSearchOp)):
        controls = getattr(operation, 'stream_options', None) or operation
        config = {'output': operation.output, 'concurrency': controls.concurrency}
        if isinstance(operation, SearchWebOp):
            config.update({'requests': operation.requests})
        else:
            config.update({'query': operation.query, 'search_spec': _json_config(operation.search_spec)})
        kind, state, effect, role = 'fetch', 'none', 'journaled', 'remote_api'
    else:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Not a native model operation: ' + type(operation).__name__)

    # This domain identity precedes factory settings exactly as in the original
    # model declaration. Routed children carry that same identity downstream.
    config['node_id'] = getattr(operation, 'node_id', None) or _model_identity(['model-node', kind, config])
    return dict(kind=kind, state=state, effect=effect, resource_role=role, configuration=config)


def _prompt_definition(operation, declaration):
    from demiflow.execution.compiler_support.operator_policy import function_residency_kind
    native, settings = declaration.constructor_args
    model = _base_model(operation if isinstance(operation, AgentMapOp) else native)
    config = model['configuration']
    controls = getattr(operation, 'stream_options', None) or operation
    config.update(concurrency=settings.get('concurrency', 1),
                  catch=[c.__module__ + '.' + c.__qualname__ for c in getattr(controls, 'catch', ())])
    if settings.get('request_policy') is not None:
        config['request_policy_ref'] = settings['request_policy']
    predicate = settings.get('when')
    if predicate is not None and model['kind'] == 'prompt' and model['state'] == 'none':
        from demiflow.execution.compiler_support.operator_policy import _declared_state_method
        snapshot = _declared_state_method(predicate, 'snapshot_state')
        restore = _declared_state_method(predicate, 'restore_state')
        if snapshot != restore:
            raise DataflowError('INVALID_CONTRACT', 'Prompt when requires both state hooks')
        if snapshot:
            model['state'] = 'adapter'
    service = settings.get('service')
    if service is not None:
        if model['kind'] != 'prompt':
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Managed HTTP service requires a native Prompt node')
        from demiflow.execution.contracts.recovery_contract import document
        import hashlib
        config['managed_http_service_digest'] = hashlib.sha256(document(service, 65536)).hexdigest()
        parameters = service['parameters']
        if parameters['gpus']:
            config['managed_http_devices'] = {'indices': list(parameters['gpus']),
                'device_order': parameters['env'].get('CUDA_DEVICE_ORDER')}
            model['resource_role'] = 'gpu'
    return model


def model_definition(operation, *, declaration):
    """Return normalized kind/config/state/effect/role; None for ordinary calls.

    Config includes the original domain node identity. Final graph identity,
    profile/ports remain compiler responsibilities. No constructor args layout
    or private actor fields must be interpreted by that consumer.
    """
    from .dataflow_model_factory import PromptFactory, RoutedPromptFactory
    if declaration is not None and declaration.target is PromptFactory:
        return _prompt_definition(operation, declaration)
    if declaration is not None and declaration.target is RoutedPromptFactory:
        children, limits, route, isolate, maximum = declaration.constructor_args
        if any(child.constructor_args[1].get('service') is not None for child in children.values()):
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Owned Prompt route services require independent placement')
        models = {name: _prompt_definition(child.constructor_args[0], child) for name, child in children.items()}
        first = next(iter(models.values()))
        controls = getattr(operation, 'stream_options', None) or operation
        config = {'route': route, 'routes': {name: value['configuration'] for name, value in models.items()},
            'route_limits': limits, 'isolate_route_failures': isolate, 'concurrency': controls.concurrency,
            'max_requests': maximum, 'catch': [c.__module__ + '.' + c.__qualname__ for c in controls.catch]}
        refs = sorted({value['configuration']['request_policy_ref'] for value in models.values()
                       if 'request_policy_ref' in value['configuration']})
        if refs:
            config['request_policy_refs'] = refs
        config['node_id'] = _model_identity(['routed-prompt', config])
        from demiflow.execution.compiler_support.operator_policy import function_residency_kind
        state = 'nonrecoverable' if any('private_journal' in value['configuration'] for value in models.values()) else 'none'
        if any(child.constructor_args[1].get('when') is not None
               and function_residency_kind(child.constructor_args[1]['when']) != 'none' for child in children.values()):
            state = 'nonrecoverable'
        return {**first, 'configuration': config, 'state': state}
    if isinstance(operation, (PromptCallSpec, EmbeddingMapOp, AgentMapOp, SearchWebOp, VectorSearchOp)):
        return _base_model(operation)
    return None
