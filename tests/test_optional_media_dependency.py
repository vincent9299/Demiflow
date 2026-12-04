"""Pure media declarations are usable without installing the image decoder."""
import os
from pathlib import Path
import subprocess
import sys

import pytest


def test_passive_image_declaration_does_not_import_decoder_but_pixels_require_it(tmp_path):
    root = Path(__file__).resolve().parents[1]
    code = r'''
import importlib.abc
import json
from pathlib import Path
import sys
blocked = {'PIL', 'ray', 'datafusion', 'httpx', 'requests'}
class NoExtras(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in blocked:
            raise ModuleNotFoundError('optional dependency deliberately unavailable: ' + fullname, name=fullname)
sys.meta_path.insert(0, NoExtras())
import demiflow
from demiflow import data, Pipeline
from demiflow.execution.host.control import DEFAULT_LIMITS
from demiflow.execution.host.inspection import capture_managed_pipeline
from demiflow.execution.operator_bindings.dataflow_model_media import image_operation_workspace
from demiflow.operator_llm import media
from demiflow.operator_llm.parser import parse_prompt_pack, resolve_prompt
pack = parse_prompt_pack(json.dumps({'schema_version': 'demiflow_prompt_pack_v2', 'prompts': {
    'draw': {'version': '1', 'response_format': 'image',
             'model': {'backend': 'modelhub', 'model': 'fixture', 'api': 'images_json',
                       'base_url': 'http://127.0.0.1:1/v1', 'api_key_env': '',
                       'revision': 'fixture-r1', 'timeout_s': 2},
             'template': '{{ text }}{{ refs | image }}'}}}))
options = {'object_store': str(Path.cwd() / 'unused-images'), 'image_encoding': 'preserve'}
prompt = resolve_prompt(pack, 'draw')
assert media.bounded_values(prompt, {'text': 'draw', 'refs': []}, options) == {'text': 'draw', 'refs': []}
assert media.reserved_media_bytes(options, 1) > 0
captured = capture_managed_pipeline(lambda: data.from_items([{'text': 'draw', 'refs': []}]).map_prompt(
    'draw', config=pack, inputs=['text', 'refs'], output='image', call_output='call',
    error_output='error', max_requests=1, options=options).run(), {}, limits=DEFAULT_LIMITS)
assert any(node.kernel.kind == 'prompt' for node in captured.compiled.graph.nodes)
assert image_operation_workspace({'limits': {}, 'timeout_s': 2}, captured.bounds) > 0
assert not Path(options['object_store']).exists()
assert not any(name.split('.')[0] in blocked for name in sys.modules)
# No empty/fake decode result can replace the optional runtime dependency.
for decode in (lambda: media.wire_format(b'image bytes'),
               lambda: media.bounded_values(prompt, {'refs': [b'image bytes']}, options)):
    try:
        decode()
    except ModuleNotFoundError as error:
        assert error.name == 'PIL'
    else:
        raise AssertionError('actual image pixels succeeded without Pillow')
assert not any(name.split('.')[0] in blocked for name in sys.modules)
'''
    result = subprocess.run([sys.executable, '-B', '-c', code], cwd=tmp_path,
        env={**os.environ, 'PYTHONPATH': str(root), 'OPENBLAS_NUM_THREADS': '1'},
        capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize('image_format,media_type', [('PNG', 'image/png'), ('JPEG', 'image/jpeg'), ('WEBP', 'image/webp')])
def test_real_decoder_keeps_media_type_and_pixel_bounds(image_format, media_type):
    import io
    from PIL import Image
    from demiflow.operator_llm.media import bounded_values, checked_image, media_limits, open_picture, wire_format
    from demiflow.operator_llm.template import compile_template
    from types import SimpleNamespace
    with Image.new('RGB', (4, 3), 'red') as image, io.BytesIO() as encoded:
        image.save(encoded, format=image_format)
        raw = encoded.getvalue()
    prompt = SimpleNamespace(template=compile_template('{{ refs | image }}'))
    options = {'limits': {'max_pixels': 12}}
    result = bounded_values(prompt, {'refs': [raw]}, options)['refs'][0]
    assert result.data == raw and result.media_type == media_type
    assert wire_format(raw)[0] == media_type
    with checked_image(raw, media_limits(options)) as picture:
        assert picture.size == (4, 3) and picture.mode == 'RGB'
    with pytest.raises(ValueError, match='max_pixels'):
        bounded_values(prompt, {'refs': [raw]}, {'limits': {'max_pixels': 11}})
    with pytest.raises(ValueError, match='Invalid image'):
        with open_picture(b'not an image'):
            raise AssertionError('invalid pixels opened')
