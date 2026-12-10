"""Small deployment contracts shared by all native operators.

Declarations are inert. A lease owns resources acquired during execution only.
Model libraries are never imported by this module.
"""
from typing import Protocol, runtime_checkable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Callable


from demiflow.execution.contracts.control_errors import ModelServiceError, ModelServiceConfigurationError


def served_model_names(value):
    """Read OpenAI and native SystemOne discovery without model-family branches."""
    if not isinstance(value,dict): raise ValueError('Model discovery must be an object')
    rows,key=(value['data'],'id') if 'data' in value else (value.get('models'),'name')
    if (not isinstance(rows,list) or len(rows)>1024
            or any(not isinstance(row,dict) or not isinstance(row.get(key),str) for row in rows)):
        raise ValueError('Invalid model discovery')
    return [row[key] for row in rows]


async def bounded_metadata_get(client, url, *, request_context=None):
    """Discovery/health documents are small; enforce the bound while reading."""
    import httpx
    from sys import modules
    module = modules.get('demiflow.operator_llm.client')
    job_client = module is not None and type(client) is module.AsyncOperatorLLMClient
    if request_context is not None and (type(request_context) is not ServiceRequestContext or not job_client):
        raise TypeError('Job metadata requires its bound client and ServiceRequestContext')
    if job_client:
        # The original domain adapter owns transport. The caller supplies only
        # current request context, never a send callback or a reusable permit.
        if client._request_sender is not None and request_context is None:
            raise TypeError('Controlled job metadata requires current request context')
        stream = client._http_stream('GET', url, request_context=request_context)
    else:
        stream = client.stream('GET', url)
    async with stream as response:
        response.raise_for_status(); raw=bytearray()
        async for chunk in response.aiter_bytes(chunk_size=65536):
            if len(raw)+len(chunk)>65536: raise ValueError('Service metadata exceeds 64 KiB')
            raw.extend(chunk)
        return httpx.Response(response.status_code,content=bytes(raw),request=response.request)


@runtime_checkable
class ServiceLease(Protocol):
    async def ensure_ready(self) -> None: ...
    async def aclose(self) -> None: ...


@runtime_checkable
class Service(Protocol):
    def bind(self, model=None) -> ServiceLease: ...


def validate_service(value):
    if value is not None and not callable(getattr(value, 'bind', None)):
        raise TypeError('service must provide bind(model) returning a service lease')
    return value


@dataclass(frozen=True)
class ServiceSelection:
    """Actual endpoint and optional declared replica identity for one request.

    This local selection carries no permission to send. The sender validates its
    identity against the current work's frozen request declarations.
    """
    endpoint: str
    resource_id: str | None = None

    def __post_init__(self):
        if type(self.endpoint) is not str or not self.endpoint or len(self.endpoint) > 8192:
            raise ValueError('Service selection requires a bounded endpoint')
        if self.resource_id is not None and (
                type(self.resource_id) is not str or not self.resource_id or len(self.resource_id) > 256):
            raise ValueError('Service selection requires a bounded resource identity')


@dataclass(frozen=True)
class ServiceRequestContext:
    """Current job request authorization, never retained by a service owner.

    ``bindings`` is the original immutable request declaration; ``gate`` governs
    local admission. ``check_active`` and ``deadline`` apply to this wait/send,
    independently of the shared service's startup lifetime.
    """
    policy_ref: str | None
    bindings: object
    gate: object | None
    deadline: float | None
    check_active: Callable[[], None]


@asynccontextmanager
async def service_request_slot(owner, *, resource_id=None):
    """Borrow a local slot and preserve its complete per-request selection."""
    def selection(value):
        if isinstance(value, ServiceSelection):
            if resource_id is not None and value.resource_id not in (None, resource_id):
                raise ValueError('Service selection differs from its declared replica')
            return ServiceSelection(value.endpoint, value.resource_id or resource_id)
        if value is not None and not isinstance(value, str):
            raise TypeError('Service slot must return ServiceSelection, endpoint or None')
        endpoint = value or getattr(owner, 'base_url', None)
        return ServiceSelection(endpoint, resource_id)
    slot = getattr(owner, 'request_slot', None)
    if slot is None:
        yield selection(None)
    else:
        async with slot() as value:
            yield selection(value)


def bind_service_tasks(owner, *, create_task):
    """Bind known, bounded service owners to the original instance task owner.

    Binding creates no tasks or services. Validate the whole existing tree before
    changing any owner; foreign/custom services retain their own protocol.
    """
    if owner is None or create_task is None:
        return
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from .http import _HTTPOwner
    from .group import _GroupLease
    from .replicas import _ReplicaLease
    from .deployment import _DeploymentLease
    from .shared_http import _SharedOwner
    from .searxng import _SearxOwner
    from demiflow.execution.operator_bindings.dataflow_managed_http import WorkerHTTPOwner
    known = {_HTTPOwner, WorkerHTTPOwner, _GroupLease, _ReplicaLease, _DeploymentLease, _SharedOwner, _SearxOwner}
    pending, seen, owners = [owner], set(), []
    while pending:
        current = pending.pop()
        if id(current) in seen or type(current) not in known:
            continue
        seen.add(id(current))
        if len(seen) > 512:
            raise DataflowError('INVALID_CONTRACT', 'Service owner tree exceeds its bound')
        prior = getattr(current, '_create_service_task', None)
        started = getattr(current, '_startup', None) or getattr(current, 'startup', None)
        if (prior is not None and prior != create_task) or (prior is None and started is not None):
            raise DataflowError('INVALID_CONTRACT', 'Service startup already has another task owner')
        owners.append(current)
        if isinstance(current, _GroupLease):
            pending.extend(current.owners)
        elif type(current) in {_DeploymentLease, _SearxOwner} and current.owner is not None:
            pending.append(current.owner)
    for current in owners:
        current._create_service_task = create_task
