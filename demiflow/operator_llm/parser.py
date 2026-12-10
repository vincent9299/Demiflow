"""Closed parser for Candidate-owned Operator LLM prompt packs."""
from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any, Mapping

import yaml

from .errors import (
    PromptContractDiagnostic, PromptDefinitionError, PromptPackError,
    PromptPackVersionError, PromptRoleNotFoundError,
)
from .model import PromptDefinition, PromptPack, PromptPackVersion, inspect_prompt_model
from .template import inspect_template
from demiflow.schema import inspect_schema



@dataclass(frozen=True)
class PromptPackInspection:
    schema_version: PromptPackVersion | None
    prompt_definitions: Mapping[str, PromptDefinition]
    diagnostics: tuple[PromptContractDiagnostic, ...]
    content_hash: str


def inspect_prompt_pack(text: str) -> PromptPackInspection:
    content_hash = "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest()
    issues: list[PromptContractDiagnostic] = []
    try:
        raw = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        return PromptPackInspection(None, MappingProxyType({}), (
            PromptContractDiagnostic(
                "prompt_pack_yaml_invalid", f"invalid prompt-pack YAML: {exc}", "$",
            ),
        ), content_hash)
    if not isinstance(raw, Mapping):
        return PromptPackInspection(None, MappingProxyType({}), (
            PromptContractDiagnostic(
                "prompt_pack_not_mapping", "prompt pack must be a YAML mapping", "$",
            ),
        ), content_hash)
    version = None
    try:
        version = PromptPackVersion(str(raw.get("schema_version") or ""))
    except ValueError:
        issues.append(PromptContractDiagnostic(
            "prompt_pack_version_invalid", "unsupported prompt-pack schema",
            "$.schema_version",
        ))
    for name in sorted(set(raw) - {"schema_version", "prompts"}):
        issues.append(PromptContractDiagnostic(
            "prompt_pack_field_unsupported",
            f"prompt pack has unsupported field: {name}", f"$.{name}",
        ))
    prompts_raw = raw.get("prompts")
    if not isinstance(prompts_raw, Mapping) or not prompts_raw:
        issues.append(PromptContractDiagnostic(
            "prompt_pack_prompts_invalid",
            "prompt pack requires non-empty prompts", "$.prompts",
        ))
        return PromptPackInspection(
            version, MappingProxyType({}), tuple(issues), content_hash,
        )
    definitions: dict[str, PromptDefinition] = {}
    for raw_name, value in prompts_raw.items():
        name = str(raw_name)
        definition, prompt_issues = _inspect_prompt(name, value)
        issues.extend(prompt_issues)
        if definition is not None:
            definitions[name] = definition
    return PromptPackInspection(
        version, MappingProxyType(dict(sorted(definitions.items()))),
        tuple(issues), content_hash,
    )


def parse_prompt_pack(text: str) -> PromptPack:
    inspection = inspect_prompt_pack(text)
    if inspection.diagnostics or inspection.schema_version is None:
        error_type = (
            PromptPackVersionError
            if any(item.code == "prompt_pack_version_invalid" for item in inspection.diagnostics)
            else PromptDefinitionError
            if any(item.prompt for item in inspection.diagnostics)
            else PromptPackError
        )
        raise error_type(
            "; ".join(item.message for item in inspection.diagnostics),
            inspection.diagnostics,
        )
    return PromptPack(
        inspection.schema_version,
        tuple(inspection.prompt_definitions.values()),
        inspection.content_hash,
    )


def _inspect_prompt(name: str, raw: Any, *, model=None) -> tuple[PromptDefinition | None, tuple[PromptContractDiagnostic, ...]]:
    issues: list[PromptContractDiagnostic] = []
    if not name or not isinstance(raw, Mapping):
        return None, (PromptContractDiagnostic(
            "prompt_definition_invalid", f"invalid prompt: {name!r}",
            f"$.prompts.{name}", name,
        ),)
    response_format = raw.get('response_format', 'json')
    systemone = raw.get('systemone')
    if response_format == 'image' and model is not None:
        issues.append(PromptContractDiagnostic('prompt_image_invalid',
            'Image output is not supported in agent tasks', 'model', name))
    for field in sorted(set(raw) - {"version", "model", "response_schema", "schema_retries", "template", "response_format", "input_mode", "message_limits", "systemone", "fields"}):
        issues.append(PromptContractDiagnostic(
            "prompt_field_unsupported",
            f"prompt {name!r} has unsupported field: {field}",
            f"$.prompts.{name}.{field}", name,
        ))
    version = str(raw.get("version") or "").strip()
    if not version:
        issues.append(PromptContractDiagnostic(
            "prompt_version_required", f"{name!r} requires non-empty version",
            f"$.prompts.{name}.version", name,
        ))
    unbound = False
    if model is None and 'model' not in raw:
        # No model block: the call supplies the model through map_prompt(model=...).
        from .model import PromptModel, UNBOUND_MODEL_TRANSPORT
        model, unbound = PromptModel('', UNBOUND_MODEL_TRANSPORT), True
    elif model is None:
        model, model_issues = inspect_prompt_model(
            raw.get("model"), label=f"prompt {name!r} model", prompt=name,
            media=response_format == 'image',
        )
        issues.extend(model_issues)
    from .model import CompiledTemplate
    from .messages import message_limits
    mode, limits = raw.get('input_mode', 'template'), {}
    if mode == 'fields':
        template = _inspect_fields(name, raw, unbound=unbound, issues=issues)
    elif 'fields' in raw:
        template = None
        issues.append(PromptContractDiagnostic('prompt_fields_invalid',
            'fields requires input_mode: fields', 'fields', name))
    elif mode == 'messages':
        template = CompiledTemplate('', ())
        try:
            if 'template' in raw or raw.get('schema_retries', 0) != 0:
                raise ValueError('messages mode forbids template and automatic schema retries')
            limits = message_limits(raw.get('message_limits'))
        except ValueError as exc:
            issues.append(PromptContractDiagnostic('prompt_messages_invalid', str(exc), 'input_mode', name))
    else:
        template, template_issues = inspect_template(raw.get("template"), prompt=name)
        issues.extend(template_issues)
        if mode != 'template' or 'message_limits' in raw:
            issues.append(PromptContractDiagnostic('prompt_input_mode_invalid', 'message_limits requires messages mode; input_mode must be template, messages or fields', 'input_mode', name))
    default_schema = None
    if response_format == 'image':
        from .media import IMAGE_RESPONSE_SCHEMA
        default_schema = IMAGE_RESPONSE_SCHEMA
        if (raw.get('response_schema', default_schema) != default_schema
                or raw.get('schema_retries', 0) != 0 or mode != 'template'):
            issues.append(PromptContractDiagnostic('prompt_image_invalid',
                'Image output requires its fixed ObjectRef schema, template mode and zero schema retries',
                'response_schema', name))
    schema, schema_issues = inspect_schema(raw.get("response_schema", default_schema))
    issues.extend(PromptContractDiagnostic(
        "prompt_response_schema_invalid", f"prompt {name!r} response_schema invalid: {message}",
        f"$.prompts.{name}.response_schema{path.removeprefix('$')}", name,
    ) for path, message in schema_issues)
    response_format = raw.get("response_format", "json")
    if response_format not in {"json", "text", "image"}:
        issues.append(PromptContractDiagnostic("prompt_response_format_invalid", "response_format must be json, text or image", f"$.prompts.{name}.response_format", name))
    if response_format == "text" and schema is not None:
        if schema.get("required") != ["result"] or set(schema.get("properties", {})) != {"result"} or schema["properties"]["result"].get("type") != "string":
            issues.append(PromptContractDiagnostic("prompt_text_schema_invalid", "text format requires a single string result property", f"$.prompts.{name}.response_schema", name))
    retries = raw.get("schema_retries", 0)
    if isinstance(retries, bool) or not isinstance(retries, int) or retries not in (0, 1):
        issues.append(PromptContractDiagnostic(
            "prompt_schema_retries_invalid",
            f"prompt {name!r} schema_retries must be 0 or 1",
            f"$.prompts.{name}.schema_retries", name,
        ))
    if model is not None and model.transport == 'systemone':
        from .systemone import validate_definition
        try:
            validate_definition(systemone)
        except (TypeError, ValueError) as exc:
            issues.append(PromptContractDiagnostic(
                'prompt_systemone_invalid', str(exc), 'systemone', name))
        if response_format != 'json' or retries != 0 or mode != 'template':
            issues.append(PromptContractDiagnostic(
                'prompt_systemone_invalid', 'SystemOne noul requires template mode, JSON output and zero schema retries', 'systemone', name))
    elif systemone is not None:
        issues.append(PromptContractDiagnostic(
            'prompt_systemone_invalid', 'systemone requires model.transport=systemone', 'systemone', name))
    if issues or model is None or template is None or schema is None:
        return None, tuple(issues)
    return PromptDefinition(name, version, model, template, schema, retries, response_format, mode, limits, systemone or {}), ()

def _inspect_fields(name, raw, *, unbound, issues):
    """Named inputs without a template: the bound values reach the model by name.

    Only a model supplied by the call can read named inputs, so the prompt
    declares no endpoint. The names are kept as JSON placeholders of an empty
    template; the existing argument and binding checks then apply unchanged.
    """
    import re
    from .model import CompiledTemplate, PlaceholderKind, PromptPlaceholder
    def issue(message):
        issues.append(PromptContractDiagnostic('prompt_fields_invalid', message, 'fields', name))
    names = raw.get('fields')
    if (not isinstance(names, list) or not 1 <= len(names) <= 64
            or any(not isinstance(item, str) or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', item) for item in names)
            or len(set(names)) != len(names)):
        issue('input_mode: fields requires 1..64 distinct field identifiers')
        return None
    if any(key in raw for key in ('template', 'message_limits', 'systemone')):
        issue('input_mode: fields forbids template, message_limits and systemone')
    if raw.get('response_format', 'json') == 'image':
        issue('input_mode: fields supports json and text responses')
    if not unbound:
        issue('input_mode: fields is answered by the model given to map_prompt(model=...); remove the model block')
    return CompiledTemplate('', tuple(PromptPlaceholder(item, PlaceholderKind.JSON, 0, 0) for item in names))


def load_prompt_pack(path: str | Path) -> PromptPack:
    target = Path(path)
    if not target.is_file():
        raise PromptPackError(f"prompt pack not found: {target}")
    return parse_prompt_pack(target.read_text(encoding="utf-8"))


def resolve_prompt(pack: PromptPack, name: str) -> PromptDefinition:
    try:
        return pack.prompt_definitions[str(name)]
    except KeyError as exc:
        raise PromptRoleNotFoundError(f"prompt not found: {name}") from exc


def load_referenced_prompt_packs(bundle_root: str | Path) -> dict[str, PromptPack]:
    """Load prompt configs referenced by the entrypoint source closure."""
    import ast
    from demiflow.pipeline.discovery import discover_pipeline_definition
    from demiflow.execution.seal.pipeline_sources import reachable_pipeline_sources
    root=Path(bundle_root).resolve(); pipeline=root/"pipeline"
    entrypoint=discover_pipeline_definition(root).entrypoint
    values={}
    for source_path in reachable_pipeline_sources(root,entrypoint):
        tree=ast.parse(source_path.read_text(encoding="utf-8"),filename=str(source_path))
        for node in ast.walk(tree):
            if not isinstance(node,ast.Call) or not isinstance(node.func,ast.Attribute) or node.func.attr not in {"map_prompt", "map_agent"}: continue
            keywords={item.arg:item.value for item in node.keywords if item.arg}; value=keywords.get("config")
            if not isinstance(value,ast.Constant) or not isinstance(value.value,str): raise PromptPackError("map_prompt config must be a string literal")
            name=value.value; path=Path(name)
            if path.is_absolute() or len(path.parts)!=1 or path.suffix not in {".yaml",".yml"}: raise PromptPackError("map_prompt config must be a top-level pipeline YAML file")
            family = 'agent' if node.func.attr == 'map_agent' else 'prompt'
            if name in values and values[name] != family:
                raise PromptPackError('agentmap and map_prompt require distinct configuration entries')
            values[name] = family
    result={}
    for name in sorted(values):
        target=pipeline/name
        if target.is_symlink(): raise PromptPackError("map_prompt config symlinks are forbidden")
        if values[name] == 'agent':
            from demiflow.agent import load_agent_config
            result[name] = load_agent_config(target).prompt_pack
        else:
            result[name]=load_prompt_pack(target)
    return result
