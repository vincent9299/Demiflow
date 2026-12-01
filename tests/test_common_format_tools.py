"""Format algorithms remain ordinary callbacks with their original budgets."""
import base64
import hashlib
import json

import pytest

from demiflow import data
from demiflow.collect.documents import DecodeDocument
from demiflow.collect.image_resize import EncodeImage, resize_image
from demiflow.collect.wiki_syntax import ParseWikitext, parse_wikitext
from demiflow.data.dataset import Dataset
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_registry import operator_registry
from test_collect_flow_contract import document, picture


def declaration(kind):
    if kind == 'document':
        return json.dumps(document()).encode(), DecodeDocument(column='raw', output='value', max_bytes=65536)
    if kind == 'image':
        return picture(), EncodeImage(column='raw', output='value', profile='oriented_white_bicubic_v1',
            max_side=17, max_bytes=65536, memory_bytes=256 * 1024**2, timeout_s=5)
    return '[[A|label]] {{lang|en|word}}', ParseWikitext(column='raw', output='value',
            max_chars=4096, max_bytes=65536)


@pytest.mark.parametrize('kind', ['document', 'image', 'wiki'])
@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_actual_common_map_preserves_tool_result_and_null(tmp_path, kind, mode):
    raw, actor = declaration(kind)
    with RunContext.start(tmp_path / 'run', limits={'memory_bytes': 1024**3},
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode=mode, memory_bytes=1024**3)):
        rows = data.from_items([{'raw': raw}, {'raw': None}]).map(actor,
                    execution='thread').take_all(max_rows=2, max_bytes=1024**2)
    assert rows[0]['raw'] == raw and rows[1] == {'raw': None, 'value': None}
    if kind == 'document':
        assert rows[0]['value']['blocks'] == document()['blocks']
    elif kind == 'image':
        encoded = resize_image(raw, max_side=17, profile='oriented_white_bicubic_v1')
        assert rows[0]['value'] == {'data_url': 'data:image/jpeg;base64,' + base64.b64encode(encoded).decode(),
                                    'sha256': hashlib.sha256(encoded).hexdigest()}
    else:
        assert rows[0]['value'] == parse_wikitext(raw, max_chars=4096, max_bytes=65536)


@pytest.mark.parametrize('kind', ['decode_document', 'encode_image', 'parse_wikitext'])
def test_format_tools_have_no_dataset_or_native_dispatch_alias(kind):
    assert not hasattr(Dataset, kind)
    assert kind not in operator_registry()


def test_decode_preserves_error_result_and_original_limits(tmp_path):
    actor = DecodeDocument(column='raw', output='value', max_bytes=64, error_output='failure')
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=1, worker_mode='thread')):
        rows = data.from_items([{'raw': b'bad'}, {'raw': b'x' * 65}]).map(actor,
                execution='thread').take_all(max_rows=2, max_bytes=65536)
    assert all(row['value'] is None and row['failure'] for row in rows)
    assert 'too_large' in rows[1]['failure']
    with pytest.raises(ValueError, match='max_blocks'):
        DecodeDocument(column='raw', output='value', max_blocks=0)


def test_image_memory_bound_is_kept_before_any_decoder_start(tmp_path):
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    _, actor = declaration('image')
    with pytest.raises((RecoveryContractError, DataflowError), match='residency|budget|RESOURCE|working set'):
        with RunContext.start(tmp_path / 'run', limits={'memory_bytes': 128 * 1024**2},
                execution=ExecutionConfig(workers=1, worker_mode='thread', memory_bytes=128 * 1024**2)):
            data.from_items([{'raw': None}]).map(actor, execution='thread').run()
