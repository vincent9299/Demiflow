"""Fixed cold SDK declarations for comparing the pre-move identity contract."""
from dataclasses import replace
from pathlib import Path

from compile_contract_corpus import Context, PACK, CASES
from compile_contract_functions import identity
from demiflow import data
from demiflow.operator_llm.parser import parse_prompt_pack

ROOT = Path('/__demiflow_passive_identity_fixture__')


class ColdContext(Context):
    """Use absolute declared paths without creating any source or journal."""
    def __init__(self):
        from demiflow.embeddings import EmbeddingModel
        self.root = ROOT
        self.pack = parse_prompt_pack(PACK)
        self.model = EmbeddingModel('fixture', 'fixed-revision', 3, 'http://127.0.0.1:1/v1')
        self.lance_uri = str(ROOT / 't.lance')


NAMES = (
    'map', 'map_streaming', 'map_streaming_catch', 'map_streaming_labelled',
    'batch_map', 'batch_map_flush', 'select_drop_rename', 'sort_descending',
    'repartition_shuffle_keys', 'map_prompt', 'map_prompt_async_options',
    'agentmap_async', 'map_embeddings', 'map_embeddings_options',
    'map_cached', 'map_lookup_lance', 'map_search_vectors', 'map_search_web',
    'group_batches_streaming', 'map_fetch', 'map_fetch_bytes', 'deduplicate',
)


def predicate(threshold):
    def selected(row):
        return row["x"] > threshold
    return selected


def declarations():
    """Return finite original operations; construction starts no runtime."""
    context = ColdContext()
    result = {}
    for name in NAMES:
        dataset = CASES[name](context)['dataset']
        for index, operation in enumerate(dataset._plan.operations):
            result[name + ':' + str(index)] = operation
    from demiflow.collect.documents import DecodeDocument
    from demiflow.collect.image_resize import EncodeImage
    from demiflow.collect.wiki_syntax import ParseWikitext
    from demiflow.operator_llm.packing import PackPromptInputs
    actors = {
        'document': DecodeDocument(column='raw', output='document', max_bytes=65536),
        'image': EncodeImage(column='raw', output='image', profile='oriented_white_bicubic_v1',
                             max_bytes=65536, max_side=17, memory_bytes=268435456, timeout_s=5),
        'wiki': ParseWikitext(column='text', output='syntax', max_chars=4096, max_bytes=65536),
        'packing': PackPromptInputs(context.pack, prompt='enrich', inputs={'payload': 'items'},
                                   item_argument='payload', output='packed', max_items=4,
                                   max_input_chars=4096, max_request_bytes=65536,
                                   max_expansion_bytes=65536),
    }
    for name, actor in actors.items():
        result[name] = context.rows().map(actor, execution='thread')._plan.operations[-1]
    plain = context.rows().map(identity)._plan.operations[-1]
    for name, catch, queue in [('empty', (), None),
                              ('unordered', (ValueError, TypeError), 7)]:
        result['catch-' + name] = replace(plain, stream_options=replace(
            plain.stream_options, catch=catch, queue_depth=queue))
    for threshold in (1, 2):
        operation = context.rows().deduplicate('k', path=ROOT / 'when', key='k',
            when=predicate(threshold), keep_duplicates=True)._plan.operations[-1]
        result['dedup-when-' + str(threshold)] = operation
    return result


def actor(operation):
    """Borrow the cold native owner, never instantiate its callable factory."""
    target = operation.callable.target
    return getattr(target, '__self__', target)


def refusals():
    """Keep original forged/live declaration guards as negative evidence."""
    cases = declarations()
    from demiflow.data.plan import MapOp
    class UnknownMap(MapOp):
        pass
    plain = cases['map:0']
    values = {'unknown-subclass': UnknownMap(plain.callable)}
    values['search-output'] = replace(cases['map_search_web:0'], output='changed')
    values['search-policy'] = replace(cases['map_search_web:0'], request_policy='changed')
    values['vector-query'] = replace(cases['map_search_vectors:0'], query='changed')
    values['dedup-key'] = replace(cases['deduplicate:0'], key='changed')
    prompt = cases['map_prompt:0']
    actor(prompt)._runtime._clients['unexpected'] = object()
    values['live-prompt'] = prompt
    dedup = declarations()['deduplicate:0']
    actor(dedup).quotas = [{'on': ['k'], 'limit': 1}]
    values['dedup-quotas'] = dedup
    return values
