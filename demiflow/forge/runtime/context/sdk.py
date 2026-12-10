"""Bounded coding guidance and reflective public SDK contract extraction (`runtime.context.sdk`)."""
from __future__ import annotations

import ast
from collections import deque
import dataclasses
from hashlib import sha256
import importlib
import inspect
from pathlib import Path
import re
import sys
import typing
from typing import Any, Sequence

from demiflow.forge.platform import (
    LIMITS,
    PUBLIC_MODULES,
    _origin,
    _signature,
    content_digest,
    discover_catalog,
    inspect_modules,
    limits_with,
)
from demiflow.forge.platform_environment import read_bounded
from demiflow.forge.schema import ForgeError, canonical
from .rules_meta import SDK_MODULES, discover_public_sdk_modules

MODULES = SDK_MODULES
REFERENCE_BYTES = 2 * 1024**2
SOURCE_EXCERPT_BYTES = 2048
SDK_ROOT = Path(__file__).resolve().parents[3]
DATASET = 'demiflow.data:Dataset.'
ESSENTIAL = ('demiflow.data:read_lance', 'demiflow.data:from_items', 'demiflow.data:range', *(
    DATASET + method for method in (
        'map', 'map_batches', 'filter', 'select_columns', 'join', 'union',
        'map_prompt', 'map_agent',
        'materialize', 'take', 'take_all', 'iter_rows', 'iter_batches', 'count',
        'write', 'write_lance', 'run', 'schema',
    )
))

_CORE_MEMBER_OWNERS = frozenset({'Dataset', 'LocalObjectStore', 'ObjectRef'})
_PROJECT_SCAN_DIRS = ('flows', 'operators')
_PROJECT_SCAN_MAX_FILES = 64
_PROJECT_SCAN_MAX_BYTES = 512 * 1024

# Priority public contract names for callback-bearing flow APIs (P1-2).
# Resolution is 100% reflective against public SDK modules (`__all__` & inspected catalogue)
# plus 2-hop type/annotation/docstring traversal (e.g. Dataset.fit -> TrainingRecipe -> trainer contracts),
# with zero hardcoded internal/private module paths.
_RELATED_CONTRACT_SEEDS: dict[str, tuple[str, ...]] = {
    'Dataset.fit': (
        'ManagedFitContext', 'FitContext', 'TrainerContext',
        'FitRequest', 'FitResult', 'TrainingSnapshotRef',
        'FixedDatasetRef', 'ProjectObject', 'CheckpointSpec',
        'TrainingRecipe', 'PredictorSpec', 'FitRef', 'ModelSelection',
    ),
    'MaterializedDataset.fit': (
        'ManagedFitContext', 'FitContext', 'TrainerContext',
        'FitRequest', 'FitResult', 'TrainingSnapshotRef',
        'FixedDatasetRef', 'ProjectObject', 'CheckpointSpec',
        'TrainingRecipe', 'PredictorSpec', 'FitRef', 'ModelSelection',
    ),
    **{name: (
        'PredictorSpec', 'PredictorContext', 'ModelSnapshot',
        'TrainingSnapshotRef', 'ProjectObject', 'ModelSelection', 'FitRef',
    ) for name in ('Dataset.map', 'Dataset.map_batches', 'MaterializedDataset.map', 'MaterializedDataset.map_batches')},
    'Dataset.reduce_by_key': (
        'ReducerContext', 'ReduceSpec', 'AggregateFnV2',
    ),
    'MaterializedDataset.reduce_by_key': (
        'ReducerContext', 'ReduceSpec', 'AggregateFnV2',
    ),
    'Dataset.map_prompt': (
        'PromptPack', 'PromptDefinition', 'PromptModel',
        'OperatorLLMRequest', 'OperatorLLMResponse', 'ObjectRef',
        'VLLMService', 'ManagedHTTPService',
    ),
    'MaterializedDataset.map_prompt': (
        'PromptPack', 'PromptDefinition', 'PromptModel',
        'OperatorLLMRequest', 'OperatorLLMResponse', 'ObjectRef',
        'VLLMService', 'ManagedHTTPService',
    ),
    'Dataset.aggregate': (
        'AggregateFnV2', 'Count', 'Sum', 'Mean', 'Min', 'Max', 'Std', 'AbsMax',
    ),
}

# Public domain modules whose `__all__` contract classes belong to a flow API's callback surface.
_RELATED_PUBLIC_DOMAIN_MODULES: dict[str, tuple[str, ...]] = {
    'Dataset.fit': ('demiflow.training',),
    'MaterializedDataset.fit': ('demiflow.training',),
    **{name: ('demiflow.training',) for name in ('Dataset.map', 'Dataset.map_batches',
        'MaterializedDataset.map', 'MaterializedDataset.map_batches')},
}

_CALLBACK_PORT_HINTS: dict[tuple[str, str], str] = {
    ('Dataset.reduce_by_key', 'reducer'): (
        'reducer(accumulator, row, **fn_kwargs) -> accumulator：按分组键保序折叠行；'
        '首行在 initial=None 时以首行初始化或接收 initial 副本，返回非 None 最终累加器即作为输出记录（False/0/{}/[] 均有效）。'
    ),
    ('MaterializedDataset.reduce_by_key', 'reducer'): (
        'reducer(accumulator, row, **fn_kwargs) -> accumulator：按分组键保序折叠行；'
        '返回非 None 最终累加器作为输出记录。'
    ),
    ('Dataset.map_prompt', 'when'): (
        'when(row) -> bool：可选逐行谓词；返回 False 的行跳过模型请求并透传原字段。'
    ),
    ('MaterializedDataset.map_prompt', 'when'): (
        'when(row) -> bool：可选逐行谓词；返回 False 的行跳过模型请求并透传原字段。'
    ),
}

_EXCLUDED_CONTRACT_TOKENS = frozenset({
    'Dataset', 'MaterializedDataset', 'Any', 'Callable', 'Mapping', 'Sequence',
    'Optional', 'Iterable', 'Iterator', 'Path', 'PurePosixPath', 'Object',
    'Dict', 'List', 'Tuple', 'Protocol', 'TypeAlias', 'Union', 'Literal',
})


def normalize_api_selectors(api: str | Sequence[str] | None = None,
                            apis: str | Sequence[str] | None = None) -> tuple[str, ...]:
    """Normalize single, comma-separated, or list/tuple API symbol selectors."""
    collected: list[str] = []
    for raw in (api, apis):
        if raw is None:
            continue
        if isinstance(raw, str):
            if not raw.strip():
                raise ForgeError('SDK symbol query must not be empty', code='invalid_request')
            parts = [part.strip() for part in raw.split(',')]
            if any(not part for part in parts):
                raise ForgeError('Invalid SDK symbol selector: ' + raw, code='invalid_request')
            collected.extend(parts)
        elif isinstance(raw, (list, tuple)):
            for elem in raw:
                if not isinstance(elem, str) or not elem.strip():
                    raise ForgeError('SDK symbol selector items must be non-empty strings', code='invalid_request')
                parts = [part.strip() for part in elem.split(',')]
                if any(not part for part in parts):
                    raise ForgeError('Invalid SDK symbol selector: ' + elem, code='invalid_request')
                collected.extend(parts)
        else:
            raise ForgeError('SDK symbol selector must be a string or sequence of strings', code='invalid_request')
    return tuple(dict.fromkeys(collected))


def _is_inherited_duplicate(item, mod, sym, by_id):
    if '.' not in sym:
        return False
    defined = item.get('defined_name')
    return bool(defined and defined != sym and f'{mod}:{defined}' in by_id)


def api_suggestions(raw_symbol: str, catalog: dict, limit: int = 5) -> list[str]:
    """Public symbol IDs close to an unresolved selector (same name on another class first)."""
    import difflib
    allowed = set(catalog.get('modules', ()))
    names: dict[str, str] = {}
    for item in catalog.get('objects', ()):
        mod, _, sym = item['id'].partition(':')
        if mod in allowed:
            names.setdefault(sym, item['id'])
    query = raw_symbol.partition(':')[2] if ':' in raw_symbol else raw_symbol
    tail = query.rsplit('.', 1)[-1]
    found = [sym for sym in names if sym != query and sym.rsplit('.', 1)[-1] == tail]
    found += [sym for sym in difflib.get_close_matches(query, list(names), n=limit, cutoff=0.6) if sym not in found]
    return [names[sym] for sym in found[:limit]]


def _unknown_symbol(raw_symbol: str, catalog: dict, prefix: str = 'Unknown SDK symbol: ') -> ForgeError:
    similar = api_suggestions(raw_symbol, catalog)
    return ForgeError(prefix + raw_symbol + ('; similar: ' + ', '.join(similar) if similar else
                                              '; `demiflow forge context --root . --topic sdk` lists public symbols'),
                      code='invalid_request')


def resolve_api_symbol(raw_symbol: str, catalog: dict, by_id: dict[str, dict]) -> str:
    """Resolve `module:Symbol` or unqualified `Symbol` / `Class.method` against the public catalogue."""
    allowed_modules = tuple(catalog.get('modules', ()))
    allowed_set = set(allowed_modules)
    if ':' in raw_symbol:
        mod, _, _ = raw_symbol.partition(':')
        if mod not in allowed_set:
            raise _unknown_symbol(raw_symbol, catalog, 'SDK symbol outside inspected modules: ')
        if raw_symbol not in by_id:
            raise _unknown_symbol(raw_symbol, catalog)
        return raw_symbol

    mod_rank = {m: idx for idx, m in enumerate((*MODULES, *allowed_modules))}
    matches: list[dict] = []
    for item in catalog.get('objects', ()):
        sym_id = item['id']
        mod, _, sym = sym_id.partition(':')
        if mod not in allowed_set or sym != raw_symbol:
            continue
        if _is_inherited_duplicate(item, mod, sym, by_id):
            continue
        matches.append(item)
    if not matches:
        raise _unknown_symbol(raw_symbol, catalog)
    matches.sort(key=lambda entry: mod_rank.get(entry['id'].partition(':')[0], 999))
    deduped: list[dict] = []
    seen_origins: set[tuple] = set()
    for entry in matches:
        origin = entry.get('origin') or {}
        origin_key = (origin.get('kind'), origin.get('path') or origin.get('module'), entry.get('defined_name'))
        if origin_key not in seen_origins:
            seen_origins.add(origin_key)
            deduped.append(entry)
    if len(deduped) > 1:
        options = ', '.join(entry['id'] for entry in deduped)
        raise ForgeError(f'Ambiguous SDK symbol {raw_symbol}: choose one of {options}', code='invalid_request')
    return deduped[0]['id']


def _symbol_source_excerpt(origin, symbol_id, doc_text, *, max_bytes=SOURCE_EXCERPT_BYTES):
    """Return a bounded AST source definition for explicit --api queries when helpful."""
    if origin.get('kind') != 'platform' or not origin.get('path'):
        return None, False
    path = SDK_ROOT / origin['path']
    try:
        if not path.resolve().is_relative_to(SDK_ROOT) or not path.is_file():
            return None, False
        raw = read_bounded(path, REFERENCE_BYTES).decode('utf-8', 'replace')
        tree = ast.parse(raw)
    except (OSError, SyntaxError, ValueError, ForgeError):
        return None, False
    sym = symbol_id.partition(':')[2]
    parts = [p for p in sym.split('.') if p]
    if not parts:
        return None, False
    target = None
    body = tree.body
    for idx, name in enumerate(parts):
        found = next(
            (n for n in body
             if isinstance(n, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)) and n.name == name),
            None,
        )
        if found is None:
            return None, False
        target = found
        if idx < len(parts) - 1:
            if not isinstance(found, ast.ClassDef):
                return None, False
            body = found.body
    clean_doc = (doc_text or '').strip()
    leaf = parts[-1]
    terse_or_auto = (
        not clean_doc
        or len(clean_doc) < 80
        or clean_doc.startswith(leaf + '(')
    )
    if not terse_or_auto and not isinstance(target, ast.ClassDef):
        return None, False
    lines = raw.splitlines()
    start = min([target.lineno, *(d.lineno for d in getattr(target, 'decorator_list', ()))]) - 1
    end = getattr(target, 'end_lineno', target.lineno)
    snippet = '\n'.join(lines[max(0, start):end])
    encoded = snippet.encode('utf-8')
    truncated = len(encoded) > max_bytes
    if truncated:
        snippet = encoded[:max_bytes].decode('utf-8', 'ignore').rstrip()
    return snippet, truncated


def sdk_identity(catalog):
    """Bind the inspected public implementations and native semantic rules."""
    paths = {'data/flow_contract.py', 'data/callable_contract.py'}
    for module in catalog['modules']:
        relative = module.removeprefix('demiflow.').replace('.', '/')
        path = relative + '.py'
        paths.add(path if (SDK_ROOT / path).is_file() else relative + '/__init__.py')
    for entry in catalog['objects']:
        origin = entry['origin']
        if origin['kind'] == 'platform':
            paths.add(origin['path'])
    remaining = 16 * 1024**2
    sources = {}
    for relative in sorted(paths):
        path = SDK_ROOT / relative
        if not path.resolve().is_relative_to(SDK_ROOT):
            raise ForgeError('API source is outside the loaded SDK', code='conflict')
        raw = read_bounded(path, min(remaining, REFERENCE_BYTES))
        remaining -= len(raw)
        sources[relative] = sha256(raw).hexdigest()
    return content_digest(sources)


def build_reference():
    scoped = tuple(m for m in MODULES if m in PUBLIC_MODULES)
    catalog = discover_catalog(scoped, limits={'timeout_seconds': 30, 'catalog_bytes': REFERENCE_BYTES})
    if not catalog['inspection_complete']:
        raise ForgeError('Native SDK API catalogue is incomplete', code='resource_limit')
    # If a newly introduced public top-level SDK module (such as `demiflow.training`) exists
    # under SDK_ROOT with `__all__` before `PUBLIC_MODULES` is updated, include its public symbols.
    extra_public = [m for m in discover_public_sdk_modules(include_unlisted=True) if m not in catalog['modules']]
    if extra_public:
        extra_cat = inspect_modules(extra_public, SDK_ROOT, limits_with({'catalog_bytes': REFERENCE_BYTES}))
        if extra_cat.get('inspection_complete'):
            merged_mods = sorted({*catalog['modules'], *extra_cat['modules']})
            merged_objs = sorted([*catalog['objects'], *extra_cat['objects']], key=lambda entry: entry['id'])
            catalog = {**catalog, 'modules': merged_mods, 'objects': merged_objs}
    return dict(catalog=catalog, catalog_id=content_digest(catalog), sdk_revision=sdk_identity(catalog))


def _first_doc_line(text, limit=120):
    for line in (text or '').splitlines():
        clean = line.strip()
        if clean:
            return clean[:limit]
    return ''


def _is_public_sdk_module_name(mod_name: str) -> bool:
    return mod_name in PUBLIC_MODULES or mod_name in MODULES or mod_name == 'demiflow.training'


def _iter_public_sdk_modules(catalog: dict | None = None) -> tuple[str, ...]:
    """Yield ordered public SDK module names (`MODULES`, `demiflow.training`, `PUBLIC_MODULES`, and public top facades)."""
    ordered: list[str] = []

    def add(name: str):
        if name and name not in ordered and _is_public_sdk_module_name(name):
            ordered.append(name)

    for m in discover_public_sdk_modules(include_unlisted=True):
        add(m)
    if catalog:
        for m in catalog.get('modules', ()):
            add(m)
    for m in PUBLIC_MODULES:
        if m != 'demiflow':
            add(m)
    # Support dynamically loaded or monkeypatched public `demiflow.<facade>` modules with explicit `__all__`.
    for loaded_name, loaded_mod in list(sys.modules.items()):
        if loaded_mod is None or not _is_public_sdk_module_name(loaded_name):
            continue
        if isinstance(vars(loaded_mod).get('__all__'), (list, tuple)):
            add(loaded_name)
    add('demiflow')
    return tuple(ordered)


def _import_verified_public_module(mod_name: str):
    if not _is_public_sdk_module_name(mod_name):
        return None
    try:
        module = importlib.import_module(mod_name)
    except Exception:
        return None
    mod_file = vars(module).get('__file__')
    if mod_file:
        try:
            p = Path(mod_file)
            if p.is_symlink() or not p.resolve().is_relative_to(SDK_ROOT):
                return None
        except OSError:
            return None
    return module


def _resolve_live_public_object(mod_name: str, sym_name: str):
    """Safely resolve an exported object from a public SDK module (`__all__`), supporting lazy `__getattr__`."""
    if not sym_name or sym_name.startswith('_'):
        return None
    module = _import_verified_public_module(mod_name)
    if module is None:
        return None
    top_name, _, member = sym_name.partition('.')
    exported = vars(module).get('__all__')
    if not isinstance(exported, (list, tuple)) or top_name not in exported:
        return None
    try:
        obj = getattr(module, top_name, None)
        if obj is None:
            return None
        if member:
            if '.' in member or member.startswith('_'):
                return None
            obj = getattr(obj, member, None)
        return obj
    except Exception:
        return None


def _public_symbol_directory(catalog: dict, by_id: dict[str, dict]) -> dict[str, str]:
    """Map short public symbol names (`TrainingRecipe`, `ManagedFitContext`, ...) to canonical `module:Symbol` IDs."""
    mod_order = _iter_public_sdk_modules(catalog)
    rank = {m: i for i, m in enumerate(mod_order)}
    mapping: dict[str, tuple[int, str]] = {}

    for item in catalog.get('objects', ()):
        if item.get('origin', {}).get('kind') != 'platform':
            continue
        sym_id = item['id']
        mod, _, sym = sym_id.partition(':')
        if not sym or sym.startswith('_') or sym.endswith(('Error', 'Warning')):
            continue
        if _is_inherited_duplicate(item, mod, sym, by_id):
            continue
        prio = rank.get(mod, 999)
        if sym not in mapping or prio < mapping[sym][0]:
            mapping[sym] = (prio, sym_id)

    for mod_name in mod_order:
        module = _import_verified_public_module(mod_name)
        if module is None:
            continue
        exported = vars(module).get('__all__')
        if not isinstance(exported, (list, tuple)):
            continue
        prio = rank.get(mod_name, 999)
        for name in exported:
            if not isinstance(name, str) or name.startswith('_') or name.endswith(('Error', 'Warning')):
                continue
            if name not in mapping or prio < mapping[name][0]:
                mapping[name] = (prio, f'{mod_name}:{name}')

    return {name: pair[1] for name, pair in mapping.items()}


def _clean_type_label(raw: Any) -> str:
    if isinstance(raw, str):
        text = raw
    elif isinstance(raw, type):
        mod = getattr(raw, '__module__', '')
        qual = getattr(raw, '__qualname__', getattr(raw, '__name__', 'object'))
        text = qual if mod in {'builtins', 'typing', 'collections.abc'} else f'{mod}.{qual}'
    else:
        text = str(raw)
    text = re.sub(r'\b(?:typing|collections\.abc)\.', '', text)
    return text[:120]


def _reflect_public_contract(sym_id: str, by_id: dict[str, dict], *, doc_limit: int = 960) -> dict | None:
    """Build a public contract descriptor (signature, fields, public members, docstring) via reflection."""
    mod_name, _, sym_name = sym_id.partition(':')
    cat_item = by_id.get(sym_id)
    live_obj = _resolve_live_public_object(mod_name, sym_name)

    if cat_item is None and live_obj is None:
        return None

    signature_text = ''
    parameters = ()
    doc_raw = ''
    source = mod_name
    kind = 'class' if isinstance(live_obj, type) else 'function'

    if cat_item is not None:
        kind = cat_item.get('kind', kind)
        sig_info = cat_item.get('signature') or {}
        if sig_info.get('status') == 'available':
            signature_text = sig_info.get('text', '')
            parameters = tuple(sig_info.get('parameters') or ())
        doc_raw = (cat_item.get('documentation') or {}).get('text') or ''
        origin = cat_item.get('origin') or {}
        source = str(SDK_ROOT / origin['path']) if origin.get('kind') == 'platform' and origin.get('path') else origin.get('module', mod_name)
    elif live_obj is not None:
        try:
            sig_info = _signature(live_obj, kind, 16384)
            if sig_info.get('status') == 'available':
                signature_text = sig_info.get('text', '')
                parameters = tuple(sig_info.get('parameters') or ())
        except Exception:
            signature_text = ''
        raw_doc = type.__getattribute__(live_obj, '__dict__').get('__doc__') if isinstance(live_obj, type) else getattr(live_obj, '__doc__', None)
        doc_raw = inspect.cleandoc(raw_doc) if isinstance(raw_doc, str) else ''
        try:
            origin = _origin(live_obj, mod_name, SDK_ROOT)
            source = str(SDK_ROOT / origin['path']) if origin.get('kind') == 'platform' and origin.get('path') else origin.get('module', mod_name)
        except Exception:
            source = mod_name

    fields: list[dict[str, Any]] = []
    members: list[str] = []

    if isinstance(live_obj, type):
        if dataclasses.is_dataclass(live_obj):
            for f in dataclasses.fields(live_obj)[:20]:
                if f.name.startswith('_'):
                    continue
                req = f.default is dataclasses.MISSING and f.default_factory is dataclasses.MISSING
                fields.append({
                    'name': f.name,
                    'type': _clean_type_label(f.type),
                    'required': req,
                })
        else:
            # Also reflect Protocol / plain class type annotations (e.g. FitContext.work_dir, FitContext.model_dir).
            ann_fields: dict[str, Any] = {}
            for cls in reversed(type.__getattribute__(live_obj, '__mro__')[:4]):
                if cls in (object, typing.Generic) or getattr(cls, '__name__', '') == 'Protocol':
                    continue
                cls_ann = type.__getattribute__(cls, '__dict__').get('__annotations__')
                if isinstance(cls_ann, dict):
                    ann_fields.update(cls_ann)
            if ann_fields:
                for a_name, a_type in list(ann_fields.items())[:20]:
                    if a_name.startswith('_'):
                        continue
                    fields.append({'name': a_name, 'type': _clean_type_label(a_type), 'required': True})
            elif parameters:
                for p in parameters[:20]:
                    name = p.get('name', '')
                    if not name or name in {'self', 'cls'} or name.startswith('_'):
                        continue
                    entry: dict[str, Any] = {'name': name, 'required': bool(p.get('required', False))}
                    if p.get('annotation'):
                        entry['type'] = _clean_type_label(p['annotation'])
                    fields.append(entry)

        # Reflect own public methods and properties (including `__call__` on callback Protocols).
        seen_members: set[str] = set()
        for cls in type.__getattribute__(live_obj, '__mro__')[:4]:
            if cls in (object, typing.Generic) or getattr(cls, '__name__', '') == 'Protocol':
                continue
            ns = type.__getattribute__(cls, '__dict__')
            for m_name, m_val in ns.items():
                if m_name in seen_members:
                    continue
                if m_name != '__call__' and m_name.startswith('_'):
                    continue
                seen_members.add(m_name)
                if isinstance(m_val, property):
                    members.append(f'{m_name} (property)')
                else:
                    fn = m_val.__func__ if isinstance(m_val, (staticmethod, classmethod)) else m_val
                    if callable(fn):
                        try:
                            msig = str(inspect.signature(fn, eval_str=False, follow_wrapped=False))
                            msig = re.sub(r'^\(self(?:,\s*)?', '(', msig)
                            msig = re.sub(r'^\(cls(?:,\s*)?', '(', msig)
                        except (TypeError, ValueError):
                            msig = '(...)'
                        members.append(f'{m_name}{msig}')
                if len(members) >= 12:
                    break
            if len(members) >= 12:
                break
    elif parameters:
        for p in parameters[:16]:
            name = p.get('name', '')
            if not name or name in {'self', 'cls'} or name.startswith('_'):
                continue
            entry = {'name': name, 'required': bool(p.get('required', False))}
            if p.get('annotation'):
                entry['type'] = _clean_type_label(p['annotation'])
            fields.append(entry)

    if not members and '.' not in sym_name:
        prefix = f'{sym_id}.'
        for sub_id, sub_item in sorted(by_id.items()):
            if not sub_id.startswith(prefix):
                continue
            member_name = sub_id[len(prefix):]
            if '.' in member_name or member_name.startswith('_'):
                continue
            sub_sig = (sub_item.get('signature') or {}).get('text') or ''
            if sub_item.get('kind') == 'property':
                members.append(f'{member_name} (property)')
            elif sub_sig:
                clean_sig = re.sub(r'^\(self(?:,\s*)?', '(', sub_sig)
                members.append(f'{member_name}{clean_sig}')
            else:
                members.append(member_name)
            if len(members) >= 12:
                break

    if not fields and cat_item is not None and parameters:
        for p in parameters[:20]:
            name = p.get('name', '')
            if not name or name in {'self', 'cls'} or name.startswith('_'):
                continue
            entry = {'name': name, 'required': bool(p.get('required', False))}
            if p.get('annotation'):
                entry['type'] = _clean_type_label(p['annotation'])
            fields.append(entry)

    clean_doc = (doc_raw or '').strip()
    leaf = sym_name.rsplit('.', 1)[-1]
    if clean_doc.startswith(leaf + '('):
        clean_doc = ''
    doc_bytes = clean_doc.encode('utf-8')
    doc_excerpt = doc_bytes[:doc_limit].decode('utf-8', 'ignore')

    contract: dict[str, Any] = {
        'id': sym_id,
        'kind': kind,
        'signature': signature_text,
        'source': source,
        'documentation': doc_excerpt,
        'documentation_truncated': len(doc_bytes) > doc_limit,
    }
    if fields:
        contract['fields'] = fields
    if members:
        contract['members'] = members
    return contract


def _extract_referenced_tokens(text: str) -> list[str]:
    if not text:
        return []
    tokens: list[str] = []
    for match in re.finditer(r'\b([A-Z][A-Za-z0-9_]{2,63}(?:\.[a-z_][A-Za-z0-9_]{1,63})?)\b', text):
        tok = match.group(1)
        base = tok.split('.', 1)[0]
        if base in _EXCLUDED_CONTRACT_TOKENS or base.endswith(('Error', 'Warning')):
            continue
        if tok not in tokens:
            tokens.append(tok)
    return tokens


def _extract_live_object_tokens(live_obj: Any) -> list[str]:
    """Extract all type/contract identifier names from a live public class/callable's annotations, fields, and methods."""
    if live_obj is None:
        return []
    chunks: list[str] = []

    def visit_annotation(ann: Any, depth: int = 0):
        if ann is None or depth > 6:
            return
        if isinstance(ann, str):
            chunks.append(ann)
            return
        if isinstance(ann, type):
            name = getattr(ann, '__name__', '')
            if name and name[0].isupper():
                chunks.append(name)
            return
        chunks.append(str(ann))
        for arg in typing.get_args(ann):
            if isinstance(arg, (list, tuple)):
                for sub in arg:
                    visit_annotation(sub, depth + 1)
            else:
                visit_annotation(arg, depth + 1)

    if isinstance(live_obj, type):
        raw_doc = type.__getattribute__(live_obj, '__dict__').get('__doc__')
        if isinstance(raw_doc, str):
            chunks.append(raw_doc)
        if dataclasses.is_dataclass(live_obj):
            for f in dataclasses.fields(live_obj)[:24]:
                visit_annotation(f.type)
        for cls in type.__getattribute__(live_obj, '__mro__')[:4]:
            if cls in (object, typing.Generic):
                continue
            ns = type.__getattribute__(cls, '__dict__')
            cls_ann = ns.get('__annotations__')
            if isinstance(cls_ann, dict):
                for v in cls_ann.values():
                    visit_annotation(v)
            for m_name, m_val in ns.items():
                if m_name != '__call__' and m_name.startswith('_'):
                    continue
                fn = m_val.__func__ if isinstance(m_val, (staticmethod, classmethod)) else m_val
                if callable(fn):
                    m_doc = getattr(fn, '__doc__', None)
                    if isinstance(m_doc, str):
                        chunks.append(m_doc)
                    fn_ann = getattr(fn, '__annotations__', None)
                    if isinstance(fn_ann, dict):
                        for v in fn_ann.values():
                            visit_annotation(v)
                    try:
                        chunks.append(str(inspect.signature(fn, eval_str=False, follow_wrapped=False)))
                    except (TypeError, ValueError):
                        pass
    elif callable(live_obj):
        c_doc = getattr(live_obj, '__doc__', None)
        if isinstance(c_doc, str):
            chunks.append(c_doc)
        fn_ann = getattr(live_obj, '__annotations__', None)
        if isinstance(fn_ann, dict):
            for v in fn_ann.values():
                visit_annotation(v)
        try:
            chunks.append(str(inspect.signature(live_obj, eval_str=False, follow_wrapped=False)))
        except (TypeError, ValueError):
            pass

    return _extract_referenced_tokens('\n'.join(chunks))


def _related_public_contracts(symbol_id: str, item: dict, catalog: dict, by_id: dict[str, dict],
                              *, exclude_ids: set[str], budget_bytes: int) -> list[dict]:
    """Reflectively discover and format 1-hop & 2-hop callback/value public contracts for an explicit --api query."""
    if budget_bytes <= 256:
        return []
    short_sym = symbol_id.partition(':')[2]
    is_seeded = short_sym in _RELATED_CONTRACT_SEEDS
    semantics = item.get('native_semantics') or {}
    ports = semantics.get('callable_ports') or ()
    if not is_seeded and not ports:
        return []

    pub_dir = _public_symbol_directory(catalog, by_id)
    candidate_ids: list[str] = []

    def add_candidate_id(resolved: str | None) -> bool:
        if not resolved or resolved == symbol_id or resolved in candidate_ids:
            return False
        candidate_ids.append(resolved)
        return True

    def add_candidate_name(name: str) -> str | None:
        resolved = pub_dir.get(name)
        if add_candidate_id(resolved):
            return resolved
        return pub_dir.get(name)

    # 1. Domain-specific public module exports (e.g. `demiflow.training.__all__` for Dataset.fit / predict).
    for dom_mod in _RELATED_PUBLIC_DOMAIN_MODULES.get(short_sym, ()):
        module = _import_verified_public_module(dom_mod)
        exported = vars(module).get('__all__') if module is not None else None
        if isinstance(exported, (list, tuple)):
            for exp_name in exported:
                if isinstance(exp_name, str) and not exp_name.startswith('_') and not exp_name.endswith(('Error', 'Warning')):
                    add_candidate_id(pub_dir.get(exp_name) or f'{dom_mod}:{exp_name}')

    # 2. Seeded priority callback contract names (resolved reflectively against public SDK).
    for name in _RELATED_CONTRACT_SEEDS.get(short_sym, ()):
        add_candidate_name(name)

    # 3. True multi-hop BFS reflective traversal over signatures, live annotations, fields, methods, and docstrings
    #    (Hop 0: Dataset.fit -> Hop 1: TrainingRecipe -> Hop 2: TrainerProtocol / trainer -> Hop 3: FitRequest / ManagedFitContext / FitResult / TrainingSnapshotRef).
    max_hops = 3
    queue: deque[tuple[str, int]] = deque([(symbol_id, 0)])
    for cid in list(candidate_ids):
        queue.append((cid, 1))
    visited_hops: set[str] = set()

    while queue:
        cur_id, depth = queue.popleft()
        if cur_id in visited_hops or depth > max_hops:
            continue
        visited_hops.add(cur_id)

        tokens: list[str] = []
        c_item = by_id.get(cur_id)
        if c_item is not None:
            if depth > 0 and c_item.get('kind') not in {'class', 'function', 'method'}:
                continue
            c_sig = (c_item.get('signature') or {}).get('text') or ''
            c_doc = (c_item.get('documentation') or {}).get('text') or ''
            tokens.extend(_extract_referenced_tokens(c_sig + '\n' + c_doc))

        mod_part, _, sym_part = cur_id.partition(':')
        live_obj = _resolve_live_public_object(mod_part, sym_part)
        if live_obj is not None:
            for tok in _extract_live_object_tokens(live_obj):
                if tok not in tokens:
                    tokens.append(tok)

        if depth == max_hops:
            continue

        for tok in tokens:
            for variant in ((tok, tok.split('.', 1)[0]) if '.' in tok else (tok,)):
                resolved = add_candidate_name(variant)
                if resolved and resolved not in visited_hops:
                    queue.append((resolved, depth + 1))

    # Avoid redundant `Class.method` entries when the owning `Class` contract is already included.
    class_set = {cid for cid in candidate_ids if '.' not in cid.partition(':')[2]}
    filtered_candidates = [
        cid for cid in candidate_ids
        if '.' not in cid.partition(':')[2]
        or f"{cid.partition(':')[0]}:{cid.partition(':')[2].split('.', 1)[0]}" not in class_set
    ]

    contracts: list[dict] = []
    remaining = budget_bytes

    # 4. Native callable port specifications (e.g. `reducer` on reduce_by_key, `when` on map_prompt).
    for port in ports:
        if not isinstance(port, dict) or not port.get('name'):
            continue
        p_name = port['name']
        p_role = port.get('role', 'callable')
        p_opt = bool(port.get('optional', False))
        hint = _CALLBACK_PORT_HINTS.get((short_sym, p_name), '')
        port_row: dict[str, Any] = {
            'id': f'callable_port:{p_name}',
            'kind': 'callable_port',
            'signature': f'{p_name} (role={p_role}, optional={p_opt})',
            'source': item.get('origin', {}).get('module', 'demiflow.data'),
            'documentation': hint or f'回调端口 `{p_name}`（语义角色：{p_role}，可选：{p_opt}）。',
            'documentation_truncated': False,
        }
        size = len(canonical(port_row)) + 1
        if size <= remaining:
            remaining -= size
            contracts.append(port_row)

    # 5. Resolved public SDK contract classes/protocols/functions.
    for cid in filtered_candidates:
        if cid in exclude_ids and len(exclude_ids) > 1:
            continue
        reflected = _reflect_public_contract(cid, by_id, doc_limit=1100)
        if reflected is None:
            continue
        size = len(canonical(reflected)) + 1
        if size > remaining:
            # Retry with compact doc limit when tight on budget so trailing contracts still fit.
            reflected = _reflect_public_contract(cid, by_id, doc_limit=360)
            if reflected is None:
                continue
            size = len(canonical(reflected)) + 1
            if size > remaining:
                continue
        remaining -= size
        contracts.append(reflected)
        if len(contracts) >= 14:
            break

    return contracts


def _format_api_row(symbol, item, *, detailed=False, doc_limit=720):
    origin = item['origin']
    source = str(SDK_ROOT / origin['path']) if origin['kind'] == 'platform' else origin['module']
    documentation = item['documentation']['text'].encode()
    excerpt = documentation[:doc_limit].decode('utf8', 'ignore')
    row = dict(id=symbol, signature=item['signature']['text'], source=source,
               documentation=excerpt, documentation_truncated=len(documentation) > doc_limit,
               native_semantics=(item['native_semantics'] if detailed else
                                 {k: v for k, v in item['native_semantics'].items() if k == 'role'}))
    if detailed:
        src_excerpt, src_trunc = _symbol_source_excerpt(origin, symbol, item['documentation']['text'])
        if src_excerpt:
            row['source_excerpt'] = src_excerpt
            row['source_excerpt_truncated'] = src_trunc
    return row


def select_apis(reference, api=None, *, apis=None, extra_apis=(), maximum=20 * 1024, unresolved=None):
    """Project complete signatures, bounded documentation, and related callback contracts from the public catalogue.

    With an ``unresolved`` list, selectors that name no public symbol are collected there (with suggestions) and the
    rest are still returned; the query fails only when none resolves.
    """
    catalog = reference['catalog']
    if not catalog['inspection_complete']:
        raise ForgeError('SDK catalogue inspection incomplete', code='resource_limit')
    by_id = {item['id']: item for item in catalog['objects']}
    selectors = normalize_api_selectors(api=api, apis=apis)
    explicit = bool(selectors)

    if explicit:
        resolved = []
        for sel in selectors:
            try:
                resolved.append(resolve_api_symbol(sel, catalog, by_id))
            except ForgeError as exc:
                if unresolved is None or exc.code != 'invalid_request':
                    raise
                unresolved.append(dict(selector=sel, detail=str(exc)))
        if not resolved:
            raise ForgeError('; '.join(item['detail'] for item in unresolved), code='invalid_request')
        target_symbols = tuple(dict.fromkeys(resolved))
        per_doc_limit = max(1200, min(6000, (maximum // max(1, len(target_symbols))) // 2))
    else:
        target_symbols = ESSENTIAL
        per_doc_limit = 720

    rows, seen, remaining = [], set(), maximum
    for symbol in target_symbols:
        item = by_id.get(symbol)
        if item is None or item['signature']['status'] != 'available':
            raise ForgeError('SDK signature unavailable: ' + symbol, code='resource_limit')
        row = _format_api_row(symbol, item, detailed=explicit, doc_limit=per_doc_limit)
        size = len(canonical(row)) + 1
        if size > remaining:
            raise ForgeError('Selected SDK signatures exceed context budget', code='resource_limit')
        remaining -= size
        seen.add(symbol)
        rows.append(row)

    if explicit:
        requested_set = set(target_symbols)
        per_contract_budget = max(512, (remaining - 64) // max(1, len(rows)))
        for row in rows:
            symbol = row['id']
            related = _related_public_contracts(
                symbol,
                by_id[symbol],
                catalog,
                by_id,
                exclude_ids=requested_set,
                budget_bytes=min(max(0, remaining - 64), per_contract_budget, 12 * 1024),
            )
            while related and len(canonical(related)) + 32 > remaining:
                related.pop()
            if related:
                row['related_contracts'] = related
                remaining -= len(canonical(related)) + 32
    elif extra_apis:
        extra_doc_limit = min(max(maximum // 4, 2048), 2800)
        allowed_modules = set(catalog.get('modules', ()))
        for symbol in extra_apis:
            if symbol in seen or symbol.partition(':')[0] not in allowed_modules:
                continue
            item = by_id.get(symbol)
            if item is None or item['signature']['status'] != 'available':
                continue
            row = _format_api_row(symbol, item, detailed=False, doc_limit=extra_doc_limit)
            size = len(canonical(row)) + 1
            if size > remaining:
                continue
            remaining -= size
            seen.add(symbol)
            rows.append(row)
    return rows


def api_markdown(apis):
    rows = ['## 当前版本 DemiFlow 原生 API']
    for item in apis:
        facts = f"- {item['id']} {item['signature']}\n  来源：{item['source']}"
        if 'role' not in item['native_semantics']:
            facts += '\n  此方法的原生 flow 静态语义尚未覆盖。'
        else:
            facts += '\n  原生语义：' + canonical(item['native_semantics']).decode()
        if item['documentation']:
            facts += '\n  ' + item['documentation']
            if item['documentation_truncated']:
                facts += '（节选）'
        if item.get('source_excerpt'):
            suffix = '（源码节选）' if item.get('source_excerpt_truncated') else ''
            facts += f"\n  源码定义{suffix}：\n```python\n{item['source_excerpt']}\n```"
        related = item.get('related_contracts') or ()
        if related:
            facts += '\n  关联公开契约：'
            for rel in related:
                sig = f" {rel['signature']}" if rel.get('signature') else ''
                facts += f"\n    - `{rel['id']}`{sig}"
                if rel.get('fields'):
                    f_parts = [
                        f"{f['name']}"
                        + (f": {f['type']}" if f.get('type') else '')
                        + ('' if f.get('required') else '?')
                        for f in rel['fields'][:14]
                    ]
                    facts += '\n      字段契约：' + '、'.join(f_parts)
                if rel.get('members'):
                    facts += '\n      公开成员：' + '、'.join(rel['members'][:8])
                if rel.get('documentation'):
                    first_lines = ' '.join(line.strip() for line in rel['documentation'].splitlines() if line.strip())
                    if first_lines:
                        facts += '\n      说明：' + first_lines[:900] + ('…' if len(first_lines) > 900 else '')
        rows.append(facts)
    return '\n\n'.join(rows)


def module_symbol_index(reference):
    """Build a compact, live-discovered public symbol directory grouped by module."""
    catalog = reference['catalog']
    if not catalog.get('inspection_complete'):
        return {}
    essential = set(ESSENTIAL)
    by_id = {item['id']: item for item in catalog['objects']}
    cat_modules = tuple(catalog.get('modules', ()))
    ordered_mods = tuple(dict.fromkeys((*MODULES, *(m for m in cat_modules if m not in MODULES))))
    grouped = {mod: [] for mod in ordered_mods if mod in cat_modules}
    for item in catalog['objects']:
        if item.get('origin', {}).get('kind') != 'platform':
            continue
        if item.get('signature', {}).get('status') != 'available':
            continue
        mod, _, sym = item['id'].partition(':')
        if mod not in grouped or not sym or item['id'] in essential:
            continue
        if '.' in sym:
            owner, _, member = sym.partition('.')
            if member.startswith('_') or _is_inherited_duplicate(item, mod, sym, by_id):
                continue
            has_flow_semantics = bool(item.get('native_semantics', {}).get('role'))
            if not has_flow_semantics and owner not in _CORE_MEMBER_OWNERS:
                continue
        elif sym.endswith('Error') or sym.endswith('Warning'):
            continue
        grouped[mod].append(sym)
    return {mod: sorted(set(syms)) for mod, syms in grouped.items() if syms}


def flow_api_summaries(reference, *, exclude_ids=(), maximum=8 * 1024):
    """Return bounded live 1-line summaries for all non-duplicate @flow_api public symbols."""
    catalog = reference['catalog']
    if not catalog.get('inspection_complete') or maximum <= 0:
        return []
    excluded = set(exclude_ids)
    by_id = {item['id']: item for item in catalog['objects']}
    allowed_modules = {*MODULES, *catalog.get('modules', ())}
    rows, remaining = [], maximum
    for item in sorted(catalog['objects'], key=lambda entry: entry['id']):
        if item.get('origin', {}).get('kind') != 'platform':
            continue
        if item.get('signature', {}).get('status') != 'available':
            continue
        role = item.get('native_semantics', {}).get('role')
        if not role:
            continue
        sym_id = item['id']
        mod, _, sym = sym_id.partition(':')
        if mod not in allowed_modules or sym_id in excluded:
            continue
        if _is_inherited_duplicate(item, mod, sym, by_id):
            continue
        row = dict(id=sym_id, role=role, summary=_first_doc_line(item['documentation']['text'], limit=120))
        size = len(canonical(row)) + 1
        if size > remaining:
            break
        remaining -= size
        rows.append(row)
    return rows


def discover_project_sdk_symbols(root, reference, *, exclude=()):
    """Dynamically detect non-essential public SDK symbols referenced in a project's code."""
    catalog = reference.get('catalog') if isinstance(reference, dict) else None
    if not catalog or not catalog.get('inspection_complete'):
        return ()
    root = Path(root)
    if not root.is_dir():
        return ()
    essential = set(ESSENTIAL)
    allowed_modules = set(catalog.get('modules', ()))
    by_id = {item['id']: item for item in catalog['objects']}
    valid_ids = set()
    method_candidates = {}
    for item in catalog['objects']:
        if item.get('origin', {}).get('kind') != 'platform':
            continue
        if item.get('signature', {}).get('status') != 'available':
            continue
        sym_id = item['id']
        mod, _, sym = sym_id.partition(':')
        if mod not in allowed_modules or not sym or _is_inherited_duplicate(item, mod, sym, by_id):
            continue
        valid_ids.add(sym_id)
        if '.' in sym and sym_id not in essential and item.get('native_semantics', {}).get('role'):
            method = sym.rsplit('.', 1)[1]
            if not method.startswith('_'):
                method_candidates.setdefault(method, set()).add(sym_id)
    unique_flow_methods = {
        method: next(iter(ids))
        for method, ids in method_candidates.items()
        if len(ids) == 1
    }

    def is_hidden(rel):
        parts = Path(rel).parts
        return (any(part.startswith('.') or part == '__pycache__' for part in parts)
                or any(rel == item or rel.startswith(item + '/') for item in exclude))

    found = set()
    scanned_files = 0
    remaining_bytes = _PROJECT_SCAN_MAX_BYTES
    for role_dir in _PROJECT_SCAN_DIRS:
        base = root / role_dir
        if not base.is_dir() or base.is_symlink():
            continue
        for path in sorted(base.rglob('*.py')):
            if scanned_files >= _PROJECT_SCAN_MAX_FILES or remaining_bytes <= 0:
                break
            if path.is_symlink() or not path.is_file():
                continue
            try:
                rel = path.relative_to(root).as_posix()
            except ValueError:
                continue
            if is_hidden(rel):
                continue
            scanned_files += 1
            try:
                raw = read_bounded(path, min(remaining_bytes, 128 * 1024))
                remaining_bytes -= len(raw)
                tree = ast.parse(raw.decode('utf-8', 'replace'), filename=rel)
            except (OSError, ValueError, SyntaxError, RecursionError, ForgeError):
                continue
            module_aliases = {}
            demiflow_root_aliases = set()
            uses_demiflow = False
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        name = alias.name
                        local = alias.asname or name.split('.')[0]
                        if name == 'demiflow' or name.startswith('demiflow.'):
                            uses_demiflow = True
                        if name == 'demiflow':
                            demiflow_root_aliases.add(local)
                        elif name in allowed_modules:
                            if alias.asname:
                                module_aliases[alias.asname] = name
                            else:
                                demiflow_root_aliases.add('demiflow')
                elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                    mod = node.module
                    if mod == 'demiflow' or mod.startswith('demiflow.'):
                        uses_demiflow = True
                    if mod == 'demiflow':
                        for alias in node.names:
                            sub = f'demiflow.{alias.name}'
                            if sub in allowed_modules:
                                module_aliases[alias.asname or alias.name] = sub
                    elif mod in allowed_modules:
                        for alias in node.names:
                            cand = f'{mod}:{alias.name}'
                            if cand in valid_ids and cand not in essential:
                                found.add(cand)
            if not uses_demiflow:
                continue
            for node in ast.walk(tree):
                if isinstance(node, ast.Attribute):
                    if isinstance(node.value, ast.Name) and node.value.id in module_aliases:
                        cand = f'{module_aliases[node.value.id]}:{node.attr}'
                        if cand in valid_ids and cand not in essential:
                            found.add(cand)
                    elif (isinstance(node.value, ast.Attribute)
                          and isinstance(node.value.value, ast.Name)
                          and node.value.value.id in demiflow_root_aliases):
                        mod = f'demiflow.{node.value.attr}'
                        cand = f'{mod}:{node.attr}'
                        if mod in allowed_modules and cand in valid_ids and cand not in essential:
                            found.add(cand)
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                    mapped = unique_flow_methods.get(node.func.attr)
                    if mapped is not None:
                        found.add(mapped)
    return tuple(sorted(found))


def render_reference(reference, *, maximum=20 * 1024):
    rows = select_apis(reference, maximum=maximum)
    return api_markdown(rows), [item['id'] for item in rows]


__all__ = [
    'DATASET',
    'ESSENTIAL',
    'MODULES',
    'REFERENCE_BYTES',
    'SDK_ROOT',
    'SOURCE_EXCERPT_BYTES',
    'api_markdown',
    'build_reference',
    'discover_project_sdk_symbols',
    'flow_api_summaries',
    'module_symbol_index',
    'normalize_api_selectors',
    'render_reference',
    'resolve_api_symbol',
    'sdk_identity',
    'select_apis',
]
