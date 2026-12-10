"""Passive invocation-image facts supplied by the original operator adapter.

These describe complete fixed members and bounded output, never execution or
replay authority. A live semantic owner must separately report snapshot_ready.
"""
from collections.abc import Mapping


def _document_reader(declaration):
    from sys import modules
    from demiflow.data.plan import CallableSpec, actor_owner
    reading = modules.get('demiflow.collect.reading')
    receipts = modules.get('demiflow.collect.document_receipts')
    if type(declaration) is not CallableSpec:
        return False
    owner = actor_owner(declaration.target)
    return (reading is not None and type(owner) is reading.ReadDocuments
        or receipts is not None and type(owner) is receipts.ReadDocumentReceipt)


def business_wait_declaration(declaration, spec):
    """Declare original uninterruptible work without constructing a factory.

    Private response storage and CLI calls still have to drain their actual
    owners; permission to snapshot a pending input is a separate capability.
    """
    from demiflow.data.plan import CallableSpec
    from demiflow.collect.fetch_declaration import FetchFactory
    from .dataflow_model_factory import PromptFactory, EmbeddingFactory
    if spec.kind == 'SearchWebOp':
        # The original child HTTP/session owner must physically drain before
        # a completed search result can become a local checkpoint image.
        return 'work_retirement'
    if (spec.kind == 'reduce' and spec.inputs
            and all(port.requirement == 'finite_complete' for port in spec.inputs)):
        return 'finite_finish'
    if (type(declaration) is CallableSpec
            and (any(declaration.target is target for target in (PromptFactory, EmbeddingFactory, FetchFactory))
                 or spec.state == 'none' and _document_reader(declaration))
            and spec.inputs and all(port.requirement == 'incremental' for port in spec.inputs)):
        return 'work_retirement'
    return None


def pending_image_declaration(declaration, spec):
    """Return complete trusted invocation bounds without constructing its owner.

    A proved shape does not make mutable state safe while a call is active.
    That additional property is recorded separately and checked on the live
    semantic owner at its actual capture boundary.
    """
    from demiflow.data.plan import CallableSpec
    from demiflow.collect.fetch_declaration import FetchDeclaration, FetchFactory
    from .dataflow_model_factory import PromptFactory, EmbeddingFactory
    from demiflow.operators.lookup import LanceLookup
    if (type(declaration) is not CallableSpec or spec.state == 'nonrecoverable'
            or spec.configuration.get('private_journal') is not None):
        return None
    if declaration.target is PromptFactory:
        operation, settings = declaration.constructor_args
        environment = settings.get('environment')
        if environment is not None:
            from demiflow.environment import OperatorEnvironment
            if (spec.kind != 'agent' or type(environment) is not OperatorEnvironment
                    or environment.runtime != 'demiflow' or spec.state != 'none'):
                return None
        if any(key in (operation.options or {}) for key in
               ('sqlite_journal', 'offline_store', 'offline_dir', 'codex_exec', 'codex_agent', 'cli')):
            return None
        members = 1
        # Agent tool/session owners drain before capture. A bounded row image
        # does not make their live external calls safe to snapshot or replay.
        snapshot_pending = (environment is None and spec.state == 'none'
                            and settings.get('when') is None)
    elif declaration.target is EmbeddingFactory:
        members = spec.configuration.get('max_batch')
        snapshot_pending = spec.state == 'none'
    elif declaration.target is FetchFactory:
        parameters, = declaration.constructor_args
        if type(parameters) is not FetchDeclaration or spec.kind != 'MapOp' or spec.state != 'none':
            return None
        # The original transport, scratch writer and transfer quota must exit
        # before capture. Only their completed material-bearing row is saved.
        members, snapshot_pending = 1, False
    elif spec.kind == 'SearchWebOp' and spec.state in ('none', 'adapter'):
        # Search returns exactly its original row plus bounded results. Its
        # predicate state is saved by NativeSearchCall after the call drains;
        # active HTTP requests are never represented as replayable inputs.
        members, snapshot_pending = 1, False
    elif (spec.kind == 'MapOp' and spec.state == 'none'
            and (_document_reader(declaration) or declaration.target is LanceLookup)):
        # Fixed lookup handles/cache are reconstructible. Preserve the same
        # original scalar result only after the actual read has completed.
        members, snapshot_pending = 1, False
    else:
        return None
    concurrency = spec.configuration.get('concurrency', 1)
    if (type(members) is not int or not 0 < members <= 65536
            or type(concurrency) is not int or not 0 < concurrency <= 65536):
        return None
    from demiflow.execution.contracts.dataflow import MAX_RECORD_MATERIAL_REFS
    return dict(input_rows=members, output_rows=members, concurrent_calls=concurrency,
                material_refs=MAX_RECORD_MATERIAL_REFS, snapshot_pending=snapshot_pending)


def pending_image_capability(spec):
    """Read only the sealed original adapter fact; missing means unproved."""
    facts = spec.configuration.get('execution_contract', {})
    return facts.get('pending_image') if isinstance(facts, Mapping) else None


def checkpoint_batch_rows(spec):
    """Complete business membership for passive admission, including final EOI."""
    from demiflow.execution.kernels.operator import pure_fixed_batch_image
    fact = pending_image_capability(spec)
    if fact is not None:
        return fact['input_rows']
    if pure_fixed_batch_image(spec):
        return spec.configuration['batch_size']
    return None
