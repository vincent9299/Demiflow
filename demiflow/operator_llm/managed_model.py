"""A model supplied by the call answers the prompt; the prompt runtime owns everything else.

``map_prompt(model=...)`` binds a fitted model selection to a prompt. The project
declares how that model is loaded and how it answers one request. PromptActor,
AsyncOperatorLLMRuntime and AsyncOperatorLLMClient keep rendering, request
identity, journals, budgets, response validation, image storage and lifecycle.
This module only turns one journaled request record into that call, and its
answer into the response body the client already decodes.
"""
from __future__ import annotations

import base64
import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any

from .errors import PromptResponseContractError
from .model import ImagePart, MANAGED_MODEL_TRANSPORT, PromptModel, TextPart

IMAGE_TIMEOUT_S = 600
DEFAULT_REQUEST_BYTES = 8 * 1024 * 1024


@dataclass(frozen=True)
class ModelRequest:
    """One request a responder answers.

    ``prompt`` is the rendered template text and ``images`` its image inputs
    in template order, as encoded image bytes. A prompt declared with
    ``input_mode: fields`` has no template: ``fields`` then carries the bound
    inputs by name. ``response_format`` is ``text``, ``json`` or ``image``;
    ``response_schema`` is the JSON Schema a ``json`` answer is validated
    against. ``feedback`` is empty on the first attempt and holds the
    validation message when the platform asks again after an invalid answer.
    """
    prompt: str
    images: tuple[bytes, ...] = ()
    fields: Mapping[str, Any] = field(default_factory=dict)
    response_format: str = 'json'
    response_schema: Mapping[str, Any] = field(default_factory=dict)
    feedback: str = ''


def managed_prompt_model(name, *, image):
    """The passive model value of a prompt answered by a bound model selection."""
    provider = {'backend': MANAGED_MODEL_TRANSPORT, 'model': name, 'timeout_s': IMAGE_TIMEOUT_S} if image else {}
    return PromptModel(name, MANAGED_MODEL_TRANSPORT, provider=provider)


def managed_prompt_pack(pack, prompt_name, name):
    """A single-prompt pack whose prompt is answered by a bound model selection.

    The prompt keeps its name, version, input and response contract. Only its
    model is replaced, so one prompt can be answered by its declared endpoint
    in one node and by a fitted model in another.
    """
    import hashlib
    from dataclasses import replace
    from .model import PromptPack
    from .parser import resolve_prompt
    prompt = resolve_prompt(pack, prompt_name)
    if prompt.input_mode == 'messages' or prompt.systemone:
        raise ValueError('map_prompt(model=...) requires a template or named fields prompt')
    bound = replace(prompt, model=managed_prompt_model(name, image=prompt.response_format == 'image'))
    digest = hashlib.sha256(json.dumps([pack.content_hash, prompt.name, name]).encode('utf-8')).hexdigest()
    return PromptPack(pack.schema_version, (bound,), 'sha256:' + digest)


def model_view(binding):
    """The fitted model as its responder sees it: step, format and sealed files."""
    snapshot = binding['snapshot']
    return {'step': binding['step'], 'model_format': snapshot['model_format'],
            'manifest_digest': binding['manifest_digest'],
            'files': {name: dict(value) for name, value in snapshot['files'].items()}}


def model_identity(binding, parameters):
    """What makes two requests to a fitted model the same request."""
    return {'manifest_digest': binding['manifest_digest'], 'step': binding['step'],
            'responder_digest': binding['predictor_digest'], 'parameters': parameters}


def bound_fields(prompt, values, options):
    """Named JSON inputs of a fields-mode prompt, bounded before a request copies them."""
    if prompt.input_mode != 'fields':
        return None
    maximum = (options or {}).get('max_request_bytes') or DEFAULT_REQUEST_BYTES
    result = {name: values[name] for name in prompt.template.arguments}
    size = 0
    try:
        for chunk in json.JSONEncoder(ensure_ascii=False, allow_nan=False).iterencode(result):
            size += len(chunk.encode('utf-8'))
            if size > maximum:
                raise ValueError('Prompt fields exceed max_request_bytes')
    except TypeError as exc:
        raise ValueError('Prompt fields must be JSON values') from exc
    return result


def _input_images(parts, options):
    """Text and image bytes of a text/JSON prompt, without fetching any URL."""
    from .media import media_limits
    limits = media_limits(options)
    texts, images, total = [], [], 0
    for part in parts:
        if isinstance(part, TextPart):
            texts.append(part.text)
            continue
        if not isinstance(part, ImagePart):
            raise ValueError('Managed model prompts accept text and image parts')
        raw = part.image.data
        if raw is None:
            url = part.image.uri
            if not url.startswith('data:image/') or ';base64,' not in url[:128]:
                raise ValueError('Managed model image inputs require image bytes or image data URLs')
            raw = base64.b64decode(url.split(',', 1)[1], validate=True)
        total += len(raw)
        if len(images) >= limits['max_images'] or len(raw) > limits['max_image_bytes'] or total > limits['max_request_bytes']:
            raise ValueError('Managed model image input exceeds its count or byte budget')
        images.append(raw)
    return ''.join(texts), images


def request_record(request, model, options, identity):
    """Exact journal identity of one managed request: prompt version, rendered input and model selection."""
    from .journal import RequestRecord
    if identity is None:
        raise PromptResponseContractError('Managed model prompt has no bound model selection')
    if request.messages is not None:
        raise PromptResponseContractError('Managed model prompts require a template or named fields')
    if request.response_format == 'image':
        from .media import encoded_parts
        prompt, images = encoded_parts(request.parts, options)
    else:
        prompt, images = _input_images(request.parts, options)
    body = {'prompt': prompt}
    if images:
        body['image'] = [base64.b64encode(raw).decode('ascii') for raw in images]
    if request.fields is not None:
        body['fields'] = request.fields
    if request.validation_feedback:
        body['feedback'] = request.validation_feedback
    record = {'template': {'name': request.prompt_name, 'version': request.prompt_version,
                           'template': request.template},
              'backend': MANAGED_MODEL_TRANSPORT, 'endpoint': MANAGED_MODEL_TRANSPORT, 'model': model.name,
              'managed_model': identity, 'response_format': request.response_format,
              'response_schema': dict(request.response_schema), 'schema_attempt': request.schema_attempt,
              'body': body}
    maximum = (options or {}).get('max_request_bytes')
    if request.response_format == 'image':
        from .media import media_limits
        maximum = media_limits(options)['max_request_bytes']
    if maximum is not None:
        size = 0
        for chunk in json.JSONEncoder(ensure_ascii=False, allow_nan=False).iterencode(record):
            size += len(chunk.encode('utf-8'))
            if size > maximum:
                raise ValueError('Serialized managed model request exceeds max_request_bytes')
    return RequestRecord(record)


def _response_body(value, source, name, options):
    """The answer as the chat body the client decodes, or image bytes for the image store."""
    kind = source['response_format']
    if kind == 'image':
        if isinstance(value, (bytearray, memoryview)):
            value = bytes(value)
        if not isinstance(value, bytes) or not value:
            raise PromptResponseContractError('An image answer must be encoded image bytes')
        return value
    if kind == 'text':
        if not isinstance(value, str):
            raise PromptResponseContractError('A text answer must be a string')
        content = value
    else:
        if isinstance(value, Mapping):
            try:
                content = json.dumps(value, ensure_ascii=False, allow_nan=False)
            except (TypeError, ValueError) as exc:
                raise PromptResponseContractError('A JSON answer must contain finite JSON values') from exc
        elif isinstance(value, str):
            content = value
        else:
            raise PromptResponseContractError('A JSON answer must be a mapping or JSON text')
    from .http_options import DEFAULT_MAX_RESPONSE_BYTES
    if len(content) > (options or {}).get('max_response_bytes', DEFAULT_MAX_RESPONSE_BYTES):
        raise PromptResponseContractError('Answer exceeds max_response_bytes')
    return {'model': name, 'choices': [{'index': 0, 'finish_reason': 'stop',
                                        'message': {'role': 'assistant', 'content': content}}]}


class ManagedModelTransport:
    """Run the project's responder on one thread; load it on the first request that is not a journal hit."""

    def __init__(self, load, *, name, identity, step):
        from demiflow.services.blocking_io import BlockingIOPool
        if not callable(load):
            raise TypeError('Managed model transport requires its responder constructor')
        self._load, self.name, self.identity, self.step = load, name, identity, step
        self.responder = None
        self.pool = BlockingIOPool(1, name='demiflow-managed-model')

    def load_model(self):
        from demiflow.services import ModelServiceError
        try:
            responder = self._load()
        except Exception as exc:
            raise ModelServiceError(f'Fitted model failed to load: {type(exc).__name__}: {exc}') from exc
        if not callable(responder):
            raise ModelServiceError('Fitted model responder must be callable with one request')
        self.responder = responder

    def answer(self, source, options):
        if self.responder is None:
            self.load_model()
        body = source['body']
        request = ModelRequest(
            prompt=body['prompt'],
            images=tuple(base64.b64decode(item, validate=True) for item in body.get('image', ())),
            fields=MappingProxyType(dict(body.get('fields') or {})),
            response_format=source['response_format'],
            response_schema=MappingProxyType(dict(source['response_schema'])),
            feedback=body.get('feedback', ''))
        return _response_body(self.responder(request), source, self.name, options)

    async def execute(self, source, options):
        return await self.pool.run(self.answer, source, options)

    def release(self):
        responder, self.responder = self.responder, None
        if responder is None:
            return
        close = getattr(responder, 'close', None)
        try:
            if callable(close):
                close()
        finally:
            del responder
            import gc
            import sys
            gc.collect()
            torch = sys.modules.get('torch')
            if torch is not None and torch.cuda.is_available():
                torch.cuda.empty_cache()

    async def aclose(self):
        await self.pool.drain()
        try:
            await self.pool.run(self.release)
        finally:
            await self.pool.aclose()
