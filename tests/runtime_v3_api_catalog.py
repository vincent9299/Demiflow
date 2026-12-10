"""Explicit target API census and its retained original-entry dispositions.

Only the catalogue defines what evidence is required. Runtime discovery checks
for omissions; it never silently adds symbols or turns a missing test green.
"""
from pathlib import Path
import json

PLAN = Path(__file__).parent / 'runtime_v3_package' / 'plan.json'
TARGET_DATASET = frozenset(('Dataset.admit_rows', 'Dataset.aggregate', 'Dataset.count', 'Dataset.deduplicate', 'Dataset.drop_columns', 'Dataset.exclude_keys', 'Dataset.filter', 'Dataset.fit', 'Dataset.flat_map', 'Dataset.group_batches', 'Dataset.iter_batches', 'Dataset.iter_rows', 'Dataset.join', 'Dataset.limit', 'Dataset.map', 'Dataset.map_agent', 'Dataset.map_batches', 'Dataset.map_embeddings', 'Dataset.map_fetch', 'Dataset.map_lookup', 'Dataset.map_prompt', 'Dataset.map_search_vectors', 'Dataset.map_search_web', 'Dataset.materialize', 'Dataset.max', 'Dataset.mean', 'Dataset.min', 'Dataset.random_sample', 'Dataset.random_shuffle', 'Dataset.randomize_block_order', 'Dataset.reduce_by_key', 'Dataset.rename_columns', 'Dataset.repartition', 'Dataset.run', 'Dataset.schema', 'Dataset.select_columns', 'Dataset.sort', 'Dataset.std', 'Dataset.sum', 'Dataset.take', 'Dataset.take_all', 'Dataset.union', 'Dataset.write', 'MaterializedDataset.release'))
TARGET_SOURCES = frozenset(('from_arrow', 'from_items', 'from_iter', 'from_numpy', 'from_pandas', 'range', 'read_binary_files', 'read_csv', 'read_datasource', 'read_images', 'read_json', 'read_lance', 'read_parquet', 'read_records', 'read_sql', 'read_text'))
TARGET_MANAGEMENT = frozenset(('FitRef.select', 'RunContext.cancel', 'RunContext.report', 'RunContext.resume', 'RunContext.start'))


def api_catalog():
    """Return reviewed target entries, preserving every historical disposition."""
    plan = json.loads(PLAN.read_text())
    entries = plan['api']
    symbols = {entry['symbol'] for entry in entries}
    assert len(symbols) == len(entries), 'duplicate API census entry'
    assert set(plan['api_baseline_symbols']) <= symbols, 'lost original API disposition'
    active = {entry['symbol'] for entry in entries
              if entry['disposition'] != 'retired_preserved_rejection'}
    assert active == TARGET_DATASET | TARGET_SOURCES | TARGET_MANAGEMENT
    return entries


def api_symbols():
    """Exact evidence identity set; a numeric count cannot prove coverage."""
    return frozenset(entry['symbol'] for entry in api_catalog())
