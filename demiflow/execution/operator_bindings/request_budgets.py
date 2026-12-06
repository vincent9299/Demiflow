"""Passive model quota declarations and their one driver binding.

This adapter reads cold declarations only. It never creates a model, opens a
record store, or receives a journal/database authority.
"""
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.request_budget import RequestBudgetDeclaration


def declaration_budgets(declaration):
    from .dataflow_model_factory import PromptFactory, EmbeddingFactory, RoutedPromptFactory
    from demiflow.operator_llm.http_retry import http_error_retry_policy

    if declaration is None:
        return None
    if declaration.target is RoutedPromptFactory:
        children, limits, route, isolate, maximum = declaration.constructor_args
        result = []
        for name, child in children.items():
            for value in declaration_budgets(child) or ():
                result.append({**value, 'route': name, 'group_max_requests': maximum})
        return result or None
    if declaration.target is PromptFactory:
        operation, settings = declaration.constructor_args
        maximum, options = operation.max_requests, operation.options or {}
        image = operation.config.prompt_definitions[operation.prompt_name].response_format == 'image'
    elif declaration.target is EmbeddingFactory:
        parameters, policy = declaration.constructor_args
        maximum, options, image = parameters['max_requests'], parameters['options'], False
    else:
        return None
    if options.get('sqlite_journal') is not None:
        return None  # explicit private cache keeps its original budget/intent transaction
    return [dict(route=None, group_max_requests=None, max_requests=maximum,
                 http_error_retry=http_error_retry_policy(options.get('http_error_retry')), image=image)]


def request_workspace_bound(nodes):
    """Prove conversion residency from existing sealed values before copying.

    The target DTO has five fields: a 64-hex digest, at most four component
    names (78 chars) with int63 ceilings, HTTP status tuple, small count and
    replay boolean.
    Constants use the original control_memory object/container bounds. Source
    thaw, canonical encoding and the target/validation/index copies coexist.
    """
    from demiflow.execution.contracts.control_memory import owned_control_memory
    source_bytes, target_bytes, count = 0, 256, 0
    for node in nodes:
        variants = node.kernel.configuration.get('request_budgets')
        if variants is None:
            continue
        count += len(variants)
        source_bytes += owned_control_memory(variants, maximum=2**63-1)
        target_bytes += 128 + 256 + 4 * len(node.occurrence_id) + 256 + 128 * len(variants)
        for value in variants:
            components = 2 + (value['route'] is not None) + bool(value['image'])
            retry = value['http_error_retry']
            statuses = len(retry['statuses']) if retry else 0
            target_bytes += (2056 + 128 + 256 + 4 * len('replay_forbidden') + 260
                + components * (128 + 256 + 4 * 78 + 272) + statuses * (128 + 260))
    # Scope identifier <=256 chars; revision int63; original outer tuple.
    return 3 * source_bytes + 3 * (640 + 1280 + 272 + target_bytes) if count else 0


def bind_request_budgets(nodes, *, action_id, limits, bind):
    from demiflow.execution.contracts.dataflow import thaw_record_value
    from demiflow.execution.contracts.dataflow_codec import image_request_budget
    from .checkpoint import pending_image_capability

    ceiling = limits['max_requests']
    declarations = {}
    for node in nodes:
        variants = node.kernel.configuration.get('request_budgets')
        if variants is None:
            continue
        variants = thaw_record_value(variants)
        pending = pending_image_capability(node.kernel)
        # This sealed drained-image declaration first introduced the stable
        # Agent quota intent. Historical plans without it retain their original
        # request protocol; opaque old quota rows cannot prove this new intent.
        replay_forbidden = (node.kernel.effect == 'unknown_replay_forbidden'
            and pending is not None and not pending['snapshot_pending'])
        values = []
        for spec in variants:
            semantic = (node.occurrence_id if spec['route'] is None else
                        identity(['routed-prompt-route-v1', node.occurrence_id, spec['route']]))
            maximum = ceiling if spec['max_requests'] is None else spec['max_requests']
            components = {'requests': ceiling, 'requests-' + identity(semantic): maximum}
            if spec['route'] is not None:
                components['requests-' + identity(node.occurrence_id)] = (
                    ceiling if spec['group_max_requests'] is None else spec['group_max_requests'])
            if spec['image']:
                components[image_request_budget(action_id)] = ceiling
            retry = spec['http_error_retry']
            values.append(RequestBudgetDeclaration(identity(['native-request-declaration-v1',
                node.occurrence_id, spec]), components,
                tuple(retry['statuses']) if retry else (), retry['max_retries'] + 1 if retry else 1,
                replay_forbidden=replay_forbidden))
        declarations[node.occurrence_id] = tuple(values)
    if declarations:
        bind(declarations)
