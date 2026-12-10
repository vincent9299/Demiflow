"""A prompt answered by a bound model: the prompt runtime renders, validates and accounts; the responder answers."""
import asyncio
import io
import json

import pytest

from demiflow.operator_llm import parse_prompt_pack
from demiflow.operator_llm.declaration import PromptCallSpec
from demiflow.operator_llm.errors import PromptPackError, PromptResponseContractError
from demiflow.operator_llm.managed_model import ManagedModelTransport, managed_prompt_pack
from demiflow.operator_llm.runtime import InProcessOperatorLLMCoordinator, PromptActor, validate_prompt_binding

LABEL = {'type': 'object', 'required': ['label'], 'additionalProperties': False,
         'properties': {'label': {'type': 'string'}}}
TEXT = {'type': 'object', 'required': ['result'], 'properties': {'result': {'type': 'string'}}}


def pack(**prompts):
    return parse_prompt_pack(json.dumps({'schema_version': 'demiflow_prompt_pack_v2', 'prompts': prompts}))


def bound_actor(prompts, name, responder, *, inputs, output=None, outputs=None, options=None, max_requests=None,
                error_output=None, call_output=None, model_output=None, step=7, load=None):
    bound = managed_prompt_pack(prompts, name, 'fitted:test')
    operation = PromptCallSpec(name, bound, inputs, output, outputs, options=options, max_requests=max_requests)
    actor = PromptActor(operation, bound, InProcessOperatorLLMCoordinator(max_requests), options)
    actor.error_output, actor.call_output = error_output, call_output
    actor.model_output, actor.model_step = model_output, step
    actor._runtime.model_transport = ManagedModelTransport(load or (lambda: responder), name='fitted:test',
        identity={'manifest_digest': 'a' * 64, 'step': step, 'responder_digest': 'b' * 64, 'parameters': {}}, step=step)
    return actor


def answer(actor, rows):
    async def run():
        try:
            return [await actor(row) for row in rows]
        finally:
            await actor.aclose()
    return asyncio.run(run())


def test_text_and_json_answers_use_the_prompt_contract_and_name_the_model():
    seen = []
    def responder(request):
        seen.append(request)
        return 'echo:' + request.prompt if request.response_format == 'text' else {'label': request.prompt.upper()}
    prompts = pack(echo={'version': 'v1', 'response_format': 'text', 'response_schema': TEXT, 'template': 'say {{ word }}'},
                   label={'version': 'v1', 'response_schema': LABEL, 'template': '{{ word }}'})
    rows = answer(bound_actor(prompts, 'echo', responder, inputs={'word': 'w'}, output='said', model_output='step'),
                  [{'w': 'hi'}])
    assert rows == [{'w': 'hi', 'said': 'echo:say hi', 'step': 7}]
    rows = answer(bound_actor(prompts, 'label', responder, inputs={'word': 'w'}, output='label', call_output='call'),
                  [{'w': 'ab'}])
    assert rows[0]['label'] == 'AB' and rows[0]['call']['model'] == 'fitted:test'
    assert rows[0]['call']['model_revision'] == 'a' * 64
    assert [request.response_format for request in seen] == ['text', 'json']
    assert seen[1].response_schema == LABEL and seen[1].images == () and seen[1].fields == {}


def test_invalid_json_answer_is_asked_again_with_feedback_then_kept_as_an_error_row():
    feedback = []
    def responder(request):
        feedback.append(request.feedback)
        return {'label': 'ok'} if request.feedback else {'wrong': 1}
    prompts = pack(retry={'version': 'v1', 'schema_retries': 1, 'response_schema': LABEL, 'template': '{{ word }}'},
                   once={'version': 'v1', 'response_schema': LABEL, 'template': '{{ word }}'})
    rows = answer(bound_actor(prompts, 'retry', responder, inputs={'word': 'w'}, output='label'), [{'w': 'x'}])
    assert rows == [{'w': 'x', 'label': 'ok'}] and feedback[0] == '' and feedback[1]
    rows = answer(bound_actor(prompts, 'once', lambda request: {'wrong': 1}, inputs={'word': 'w'}, output='label',
                              error_output='error', model_output='step'), [{'w': 'x'}])
    assert rows[0]['error']['category'] == 'invalid_response' and 'label' not in rows[0] and rows[0]['step'] == 7
    with pytest.raises(PromptResponseContractError):
        answer(bound_actor(prompts, 'once', lambda request: {'wrong': 1}, inputs={'word': 'w'}, output='label'),
               [{'w': 'x'}])


def test_named_fields_reach_the_model_by_name_without_a_template():
    seen = []
    def responder(request):
        seen.append(request)
        return {'score': request.fields['x'] * 2}
    prompts = pack(score={'version': 'v1', 'input_mode': 'fields', 'fields': ['x', 'tags'],
                          'response_schema': {'type': 'object', 'required': ['score'],
                                              'properties': {'score': {'type': 'integer'}}}})
    rows = answer(bound_actor(prompts, 'score', responder, inputs={'x': 'value', 'tags': 'tags'},
                              outputs={'score': 'score'}), [{'value': 4, 'tags': ['a', 'b']}])
    assert rows == [{'value': 4, 'tags': ['a', 'b'], 'score': 8}]
    assert seen[0].prompt == '' and dict(seen[0].fields) == {'x': 4, 'tags': ['a', 'b']}
    with pytest.raises(ValueError, match='JSON values'):
        answer(bound_actor(prompts, 'score', responder, inputs={'x': 'value', 'tags': 'tags'},
                           outputs={'score': 'score'}), [{'value': 4, 'tags': b'bytes'}])


def test_request_budget_and_responder_failures_follow_the_prompt_error_contract():
    prompts = pack(echo={'version': 'v1', 'response_format': 'text', 'response_schema': TEXT, 'template': '{{ word }}'})
    rows = answer(bound_actor(prompts, 'echo', lambda request: request.prompt, inputs={'word': 'w'}, output='said',
                              error_output='error', max_requests=1), [{'w': 'a'}, {'w': 'b'}])
    assert rows[0]['said'] == 'a' and rows[1]['error']['category'] == 'request_budget'
    def broken(request):
        raise RuntimeError('model exploded')
    rows = answer(bound_actor(prompts, 'echo', broken, inputs={'word': 'w'}, output='said', error_output='error'),
                  [{'w': 'a'}])
    assert rows[0]['error']['type'] == 'RuntimeError' and 'exploded' in rows[0]['error']['detail']
    rows = answer(bound_actor(prompts, 'echo', lambda request: 5, inputs={'word': 'w'}, output='said',
                              error_output='error'), [{'w': 'a'}])
    assert rows[0]['error']['category'] == 'invalid_response'


def test_model_loads_on_first_request_and_a_failed_load_stops_the_node():
    from demiflow.services import ModelServiceError
    events = []
    class Responder:
        def __call__(self, request):
            return request.prompt
        def close(self):
            events.append('closed')
    def load():
        events.append('loaded')
        return Responder()
    prompts = pack(echo={'version': 'v1', 'response_format': 'text', 'response_schema': TEXT, 'template': '{{ word }}'})
    actor = bound_actor(prompts, 'echo', None, inputs={'word': 'w'}, output='said', load=load)
    assert events == []
    assert answer(actor, [{'w': 'a'}, {'w': 'b'}]) == [{'w': 'a', 'said': 'a'}, {'w': 'b', 'said': 'b'}]
    assert events == ['loaded', 'closed']
    def failing():
        raise OSError('weights missing')
    with pytest.raises(ModelServiceError, match='weights missing'):
        answer(bound_actor(prompts, 'echo', None, inputs={'word': 'w'}, output='said', error_output='error',
                           load=failing), [{'w': 'a'}])


def test_image_answer_is_validated_and_stored_as_an_object(tmp_path):
    from PIL import Image
    from demiflow.operator_llm.media import execution_options
    from demiflow.operator_llm.parser import resolve_prompt
    def picture(color):
        buffer = io.BytesIO()
        Image.new('RGB', (8, 8), color).save(buffer, format='PNG')
        return buffer.getvalue()
    seen = []
    def responder(request):
        seen.append(request)
        return picture('blue') if request.prompt.startswith('ok') else b'not an image'
    prompts = pack(edit={'version': 'v1', 'response_format': 'image', 'template': '{{ instruction }} {{ source | image }}'})
    bound = managed_prompt_pack(prompts, 'edit', 'fitted:test')
    options = execution_options(resolve_prompt(bound, 'edit'), {'object_store': str(tmp_path / 'objects')}, 2)
    actor = bound_actor(prompts, 'edit', responder, inputs={'instruction': 'text', 'source': 'images'}, output='edited',
                        options=options, max_requests=2, call_output='call', error_output='error', model_output='step')
    rows = answer(actor, [{'text': 'ok make it blue', 'images': [picture('red')]},
                          {'text': 'bad', 'images': [picture('red')]}])
    good, bad = rows
    assert good['error'] is None and good['step'] == 7 and set(good['edited']) == {'uri', 'sha256'}
    assert good['call']['model'] == 'fitted:test'
    assert bad['edited'] is None and bad['error'] and bad['step'] == 7
    assert len(seen[0].images) == 1 and Image.open(io.BytesIO(seen[0].images[0])).size == (8, 8)


def test_pack_may_omit_the_model_and_declares_named_fields_only_without_one():
    prompts = pack(open={'version': 'v1', 'response_format': 'text', 'response_schema': TEXT, 'template': '{{ word }}'})
    operation = PromptCallSpec('open', prompts, {'word': 'w'}, 'said')
    with pytest.raises(PromptResponseContractError, match='pass model='):
        validate_prompt_binding(operation, prompts)
    model = {'name': 'm', 'transport': 'openai_compatible', 'api_key_env': 'KEY', 'base_url': 'http://127.0.0.1:1/v1'}
    with pytest.raises(PromptPackError, match='remove the model block'):
        pack(score={'version': 'v1', 'input_mode': 'fields', 'fields': ['x'], 'model': model, 'response_schema': LABEL})
    with pytest.raises(PromptPackError, match='json and text'):
        pack(score={'version': 'v1', 'input_mode': 'fields', 'fields': ['x'], 'response_format': 'image'})
    with pytest.raises(PromptPackError, match='distinct field identifiers'):
        pack(score={'version': 'v1', 'input_mode': 'fields', 'fields': ['x', 'x'], 'response_schema': LABEL})
    with pytest.raises(PromptPackError, match='requires input_mode: fields'):
        pack(score={'version': 'v1', 'fields': ['x'], 'template': '{{ x }}', 'response_schema': LABEL})


def test_a_model_that_answers_in_process_needs_no_http_library(tmp_path, monkeypatch):
    import sys
    from PIL import Image
    from demiflow.execution.operator_bindings.deployment import declaration_distributions
    from demiflow.execution.operator_bindings.dataflow_model_factory import PromptFactory
    from demiflow.data.plan import CallableSpec
    from demiflow.operator_llm.media import execution_options
    from demiflow.operator_llm.parser import resolve_prompt
    for name in ('httpx', 'requests'):
        monkeypatch.setitem(sys.modules, name, None)  # importing either now raises ImportError
    prompts = pack(echo={'version': 'v1', 'response_format': 'text', 'response_schema': TEXT, 'template': '{{ word }}'},
                   label={'version': 'v1', 'response_schema': LABEL, 'template': '{{ word }}'},
                   edit={'version': 'v1', 'response_format': 'image', 'template': '{{ word }}'})
    def broken(request):
        raise RuntimeError('model exploded')
    rows = answer(bound_actor(prompts, 'echo', lambda request: request.prompt, inputs={'word': 'w'}, output='said'),
                  [{'w': 'a'}])
    assert rows == [{'w': 'a', 'said': 'a'}]
    rows = answer(bound_actor(prompts, 'echo', broken, inputs={'word': 'w'}, output='said', error_output='error'),
                  [{'w': 'a'}])
    assert rows[0]['error']['type'] == 'RuntimeError'
    rows = answer(bound_actor(prompts, 'label', lambda request: {'wrong': 1}, inputs={'word': 'w'}, output='label',
                              error_output='error'), [{'w': 'a'}])
    assert rows[0]['error']['category'] == 'invalid_response'
    def paint(request):
        buffer = io.BytesIO()
        Image.new('RGB', (4, 4), 'red').save(buffer, format='PNG')
        return buffer.getvalue()
    bound = managed_prompt_pack(prompts, 'edit', 'fitted:test')
    options = execution_options(resolve_prompt(bound, 'edit'), {'object_store': str(tmp_path / 'objects')}, 1)
    rows = answer(bound_actor(prompts, 'edit', paint, inputs={'word': 'w'}, output='image', options=options,
                              max_requests=1, call_output='call', error_output='error'), [{'w': 'a'}])
    assert rows[0]['error'] is None and set(rows[0]['image']) == {'uri', 'sha256'}
    # The sealed program declares the same: no HTTP library for a model-bound prompt, Pillow for image answers.
    def declared(name):
        single = managed_prompt_pack(prompts, name, 'fitted:test')
        operation = PromptCallSpec(name, single, {'word': 'w'}, 'out')
        return declaration_distributions(CallableSpec.create(PromptFactory, fn_constructor_args=(operation, {})))
    assert declared('echo') == () and declared('edit') == ('pillow',)
