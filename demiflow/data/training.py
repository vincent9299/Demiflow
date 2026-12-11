"""Declarative, project-provided training recipes and model selections."""
from __future__ import annotations

from dataclasses import dataclass, field
import inspect
import math
import re
from types import MappingProxyType
from typing import Any, Callable, Mapping, Sequence

from ..schema import compile_schema, validate_instance
from .flow_contract import flow_api, require_fields
from .native_options import parse_native_options, validate_stream_native_options
from .plan import FitDeclaration


def _freeze(value):
    if isinstance(value, Mapping) and all(type(k) is str for k in value):
        return MappingProxyType({k: _freeze(v) for k, v in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(v) for v in value)
    if value is None or type(value) in (bool, int, str) or type(value) is float and math.isfinite(value):
        return value
    raise TypeError("recipe fields require finite JSON values")


def training_json(value):
    if isinstance(value, Mapping):
        return {k: training_json(v) for k, v in value.items()}
    if isinstance(value, tuple):
        return [training_json(v) for v in value]
    return value


def _mapping(value, name):
    if not isinstance(value, Mapping):
        raise TypeError(name + " must be a mapping")
    return _freeze(value)


def _schema(value, name):
    result = _mapping(value, name)
    if any(not k or not isinstance(v, str) or not v for k, v in result.items()):
        raise ValueError(name + " requires nonempty field names and types")
    return result


from .execution_contract import same_declaration_scope as _same_scope


def training_steps(values):
    if (not isinstance(values, Sequence) or isinstance(values, (bytes, str)) or not 1 <= len(values) <= 1024
            or any(type(i) is not int or not 0 < i < 2**63 for i in values)
            or len(set(values)) != len(values)):
        raise ValueError("steps requires 1–1024 unique positive optimizer steps")
    return tuple(values)


def _parameters(arguments):
    declared = arguments.get("parameter_schema")
    schema = compile_schema({"type": "object"} if declared is None else training_json(_mapping(declared, "parameter schema")))
    values = _mapping(arguments["parameters"], "parameters")
    validate_instance(training_json(values), schema, label="recipe parameters")
    return {"parameter_schema": _freeze(schema), "parameters": values}


def responder_values(arguments):
    formats = tuple(arguments.get("model_formats", ()))
    if isinstance(arguments.get("model_formats"), str) or any(type(v) is not str or not v for v in formats):
        raise ValueError("model_formats requires a sequence of format names")
    options = arguments.get("native_options")
    if options is not None:
        options = _mapping(options, "native_options")
        validate_stream_native_options(parse_native_options(training_json(options), family="row_transform"))
    return {**_parameters(arguments), "model_formats": formats, "native_options": options}


def recipe_values(arguments):
    for key in ("base_model_digest", "environment_digest"):
        if type(arguments[key]) is not str or not re.fullmatch("[0-9a-f]{64}", arguments[key]):
            raise ValueError("base model and environment require SHA-256 identities")
    if not isinstance(arguments["model_format"], str) or not arguments["model_format"]:
        raise ValueError("model_format must be nonempty")
    monitors = _mapping(arguments["monitor_schemas"], "monitor_schemas")
    if len(monitors) >= 64:
        raise ValueError("training accepts at most 63 monitor ports")
    for name, schema in monitors.items():
        if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,63}", name) or name in {"train", "parent"}:
            raise ValueError("invalid monitor port " + name)
        _schema(schema, name)
    media = _mapping(arguments.get('media_fields', {}), 'media_fields')
    schemas = {'train': arguments['train_schema'], **monitors}
    for role, fields in media.items():
        if (role not in schemas or not isinstance(fields, tuple)
                or any(type(name) is not str or name not in schemas[role] for name in fields)
                or len(fields) != len(set(fields))):
            raise ValueError("media_fields requires distinct declared columns for each named dataset")
    saved = training_steps(arguments["save_steps"])
    if tuple(sorted(saved)) != saved:
        raise ValueError("save_steps must be increasing")
    budget = _mapping(arguments["budget"], "budget")
    updates = budget.get("optimizer_updates")
    if type(updates) is not int or updates < max(saved):
        raise ValueError("optimizer_updates must cover every saved step")
    return {**_parameters(arguments), "train_schema": _schema(arguments["train_schema"], "training schema"),
            "monitor_schemas": monitors, "media_fields": media, "save_steps": saved, "budget": budget,
            "topology": _mapping(arguments["topology"], "topology")}


# The static inspector calls these pure analyzers with source-level descriptors.
# The inspector and runtime validate the same recipe parameters without importing project code.
def analyze_fit(arguments, *, inputs, callables, resources):
    recipe = arguments["recipe"]
    expected = [recipe["train_schema"], *(recipe["monitor_schemas"][name] for name in sorted(recipe["monitor_schemas"]))]
    if len(inputs) != len(expected):
        raise ValueError("fit requires all named inputs")
    for columns, schema in zip(inputs, expected):
        require_fields(columns, tuple(schema))
    return {"fields": {}, "driver": "pull", "cardinality": "one", "order": "unspecified",
            "topology": recipe["topology"]}


@flow_api("responder_spec", role="value")
@dataclass(frozen=True, kw_only=True)
class ResponderSpec:
    """How a fitted model is loaded and how it answers one request.

    ``Dataset.map_prompt(..., model=fit_ref.select(steps=...))`` renders each row
    into a request and lets the selected model answer it. The platform keeps the
    prompt version, input binding, response validation, error rows, request
    budget, call receipts, image storage and recovery; this value declares only
    the model's own code.

    The worker instantiates ``factory(model=..., parameters=...)`` once per
    selected model, on the first request that is not already answered, and calls
    the instance with one request at a time. ``model`` is a plain mapping with
    ``model["step"]`` (int), ``model["model_format"]``, ``model["manifest_digest"]``
    and ``model["files"]``: ``{logical_name: {"uri": str, "sha256": str,
    "size_bytes": int}}``, where ``uri`` is the local path of a sealed file in the
    managed model store.
    An optional ``close()`` method releases the model when the node ends.

    ``instance(request)`` receives ``request.prompt`` (the rendered template
    text), ``request.images`` (the template's image inputs as encoded bytes, in
    order), ``request.fields`` (the bound inputs by name, for a prompt declared
    with ``input_mode: fields``), ``request.response_format``,
    ``request.response_schema`` and ``request.feedback`` (the validation message
    when the platform asks again after an invalid answer). It returns a string
    for a ``text`` prompt, a mapping or JSON text for a ``json`` prompt, and
    encoded image bytes for an ``image`` prompt.

    Fields:
        factory: Class whose constructor accepts ``(model, parameters)`` and whose
            instances are callable with one request.
        model_formats: Optional tuple of compatible model format identifiers.
        parameter_schema: Optional JSON Schema (object) validating ``parameters``.
        parameters: Finite JSON parameters passed to the constructor.
        native_options: Optional resource declaration of the answering node, in
            the form of ``backend_options``: ``{"ray": {"worker_resources": {...}}}``
            with ``cpu``, ``gpu``, ``memory_bytes`` and ``custom_resources`` (for
            example ``{"ray": {"worker_resources": {"gpu": 1}}}``);
            ``map_prompt(backend_options=...)`` overrides it.
    """
    factory: type
    model_formats: tuple[str, ...] = ()
    parameter_schema: Mapping[str, Any] | None = None
    parameters: Mapping[str, Any] = field(default_factory=dict)
    native_options: Mapping[str, Any] | None = None

    def __post_init__(self):
        if not inspect.isclass(self.factory):
            raise TypeError("responder factory must be a class")
        inspect.signature(self.factory).bind(model=None, parameters={})
        for name, value in responder_values(vars(self)).items():
            object.__setattr__(self, name, value)


@flow_api("training_recipe", role="value")
@dataclass(frozen=True, kw_only=True)
class TrainingRecipe:
    """Immutable declarative training contract passed to ``Dataset.fit(recipe=...)``.

    Fields:
        trainer: Synchronous callable ``trainer(request, context)`` executed by the training worker.
            Write checkpoint files inside ``context.model_dir`` (no internal DemiFlow imports needed)
            and deliver them by returning ``{step: {name: path}}`` (or ``{step: {"files": ...,
            "resume_files": ...}}`` when supplying optimizer resume state) or
            ``{"checkpoints": {step: ...}, "metrics": {...}}``. Optionally call
            ``context.report_snapshot(step, files=..., resume_files=...)`` during training for
            declared ``save_steps`` (keep reported file contents unchanged until import); if all
            required steps including ``budget["optimizer_updates"]`` were reported, ``trainer`` may
            return ``None`` or ``{"metrics": {...}}``. Optional ``trainer.reconcile(request, *,
            model_dir, work_dir)`` may return ``{"step": int, "files": ..., "resume_files": ...}``
            or ``None``.
        train_schema: Mapping ``{column_name: arrow_type}`` required on the training Dataset.
        base_model_digest: 64-char lowercase hex SHA-256 digest identifying the base model.
        environment_digest: 64-char lowercase hex SHA-256 digest identifying the runtime environment.
        budget: Finite JSON mapping containing ``optimizer_updates`` (int ``>= max(save_steps)``).
        save_steps: Strictly increasing sequence of 1..1024 unique positive optimizer step ints.
        model_format: Nonempty artifact format name compatible with ``responder.model_formats``.
        responder: ``ResponderSpec`` declaring how checkpoints of this run answer
            ``Dataset.map_prompt(model=...)`` requests.
        topology: Finite JSON mapping declaring training worker/device topology.
        media_fields: Optional mapping ``{role: (column_name, ...)}`` for media columns in train/monitors.
        monitor_schemas: Optional mapping of up to 63 named monitor Dataset schemas (excluding ``train``/``parent``).
        parameter_schema: Optional JSON Schema (object) validating ``parameters``.
        parameters: Finite JSON training hyperparameters validated against ``parameter_schema``.
    """
    trainer: Callable
    train_schema: Mapping[str, str]
    base_model_digest: str
    environment_digest: str
    budget: Mapping[str, Any]
    save_steps: tuple[int, ...]
    model_format: str
    responder: ResponderSpec
    topology: Mapping[str, Any]
    media_fields: Mapping[str, tuple[str, ...]] = field(default_factory=dict)
    monitor_schemas: Mapping[str, Mapping[str, str]] = field(default_factory=dict)
    parameter_schema: Mapping[str, Any] | None = None
    parameters: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        if isinstance(self.responder, ResponderSpec) and self.responder.model_formats and self.model_format not in self.responder.model_formats:
            raise ValueError("Responder is incompatible with the training model format")
        if not callable(self.trainer) or not isinstance(self.responder, ResponderSpec):
            raise TypeError("training needs a trainer and a ResponderSpec")
        for name, value in recipe_values(vars(self)).items():
            object.__setattr__(self, name, value)


@dataclass(frozen=True)
class FitRef:
    """Handle returned by ``Dataset.fit`` referencing a declared managed training job.

    Use ``fit_ref.select(steps=...)`` to bind one or more saved optimizer steps
    into a ``ModelSelection`` for ``Dataset.map_prompt(model=...)`` or training resume.
    """
    declaration: FitDeclaration

    @flow_api("select_model", role="value")
    def select(self, *, steps):
        """Select 1..1024 unique positive saved optimizer steps and return a ``ModelSelection``."""
        selected = training_steps(steps)
        if not set(selected) <= set(self.declaration.recipe.save_steps):
            raise ValueError('selected steps must be declared in recipe.save_steps')
        return ModelSelection(self.declaration, selected)


@dataclass(frozen=True)
class ModelSelection:
    """One or more selected checkpoint steps from a ``FitRef`` ready to answer or resume.

    Pass this value as ``Dataset.map_prompt(..., model=...)``: every row is then
    answered once by every selected step. Use a single step with
    ``Dataset.fit(resume_from=...)``. This is a passive version selection; it
    never loads or invokes a model.
    """
    declaration: FitDeclaration
    steps: tuple[int, ...]


RETIRED_MODEL_CALL = ('Dataset.map and Dataset.map_batches no longer accept a model selection; '
                      'use Dataset.map_prompt(..., model=fit_ref.select(steps=[...]))')


def prompt_model(dataset, selection, *, model_output, backend_options):
    """Validate a model selection for one prompt node, without I/O.

    Return the responder declaration, its parameters and the node's resource
    declaration. The selection keeps its original training value edge; nothing
    is loaded here.
    """
    from .plan import CallableSpec
    if not isinstance(selection, ModelSelection) or not _same_scope(dataset._executor, selection.declaration.executor):
        raise ValueError('map_prompt model requires a ModelSelection from the same training execution scope')
    if model_output is not None and (type(model_output) is not str or not model_output):
        raise TypeError('model_output must be a nonempty column name')
    if len(selection.steps) > 1 and model_output is None:
        raise ValueError('map_prompt with several selected steps requires model_output to name the answering model')
    spec = selection.declaration.recipe.responder
    options = training_json(spec.native_options) if backend_options is None else backend_options
    validate_stream_native_options(parse_native_options(options, family='row_transform'))
    return CallableSpec.create(spec.factory), spec.parameters, options


def prompt_model_selection(operation):
    """The model selection bound to a native prompt map, or None for every other operation."""
    from .plan import MapOp
    from ..operator_llm.native_actor import is_native_prompt_actor
    if type(operation) is not MapOp:
        return None
    target = operation.callable.target
    target = getattr(target, '__self__', target)
    return target.model_selection if is_native_prompt_actor(target) else None


def declare_fit(dataset, recipe, monitors, retrain_id, resume_from):
    from .dataset import Dataset
    if not isinstance(recipe, TrainingRecipe):
        raise TypeError("fit requires a TrainingRecipe")
    if monitors is None:
        monitors = {}
    if not isinstance(monitors, Mapping) or monitors.keys() != recipe.monitor_schemas.keys():
        raise ValueError("monitor datasets must match the recipe's monitor ports")
    sources = []
    for name, ds in (("train", dataset), *sorted(monitors.items())):
        if not isinstance(ds, Dataset) or not _same_scope(ds._executor, dataset._executor):
            raise ValueError("training inputs require the same execution port")
        sources.append((name, ds._source, ds._plan))
    if retrain_id is not None and (type(retrain_id) is not str or not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", retrain_id)):
        raise ValueError("retrain_id must be a stable operation identifier")
    if isinstance(resume_from, ModelSelection):
        if len(resume_from.steps) != 1 or not _same_scope(resume_from.declaration.executor, dataset._executor):
            raise ValueError("resume_from requires a single model on the same execution port")
    elif resume_from is not None:
        resume_from = _mapping(resume_from, "published parent")
        if set(resume_from) != {"manifest_digest", "step"}:
            raise ValueError("published parent requires manifest_digest and step")
        if not re.fullmatch("[0-9a-f]{64}", str(resume_from["manifest_digest"])):
            raise ValueError("invalid published parent digest")
        training_steps((resume_from["step"],))
    return FitRef(FitDeclaration(tuple(sources), recipe, dataset._executor, retrain_id, resume_from))


def _passive_recipe(recipe):
    """Read original frozen fields and callable names, without construction."""
    from dataclasses import fields
    if type(recipe) is not TrainingRecipe or type(recipe.responder) is not ResponderSpec:
        raise TypeError('Unknown passive training recipe')
    def declared(value):
        if not (inspect.isfunction(value) or inspect.isclass(value)):
            raise TypeError('Passive training callable must be an original function or class')
        return {'callable': value.__module__ + ':' + value.__name__}
    responder = {f.name: getattr(recipe.responder, f.name)
                 for f in fields(ResponderSpec) if f.name != 'factory'}
    responder['factory'] = declared(recipe.responder.factory)
    result = {f.name: getattr(recipe, f.name)
              for f in fields(TrainingRecipe) if f.name not in {'trainer', 'responder'}}
    return {**result, 'trainer': declared(recipe.trainer), 'responder': responder}


def training_binding_facts(value):
    """Project actual training declarations into passive identity and input ports.

    Return None for ordinary operations. References are the existing immutable
    SDK declarations, not an executable plan or a newly constructed factory.
    The host compares fields and traverses these data/value ports using the
    same bounded permission closure as other declarations.
    """
    selection = prompt_model_selection(value)
    if selection is not None:
        return dict(kind='map', arguments=dict(selection=dict(steps=list(selection.steps),
                    recipe=_passive_recipe(selection.declaration.recipe))), inputs=(),
                    values=(selection.declaration,), callables=())
    if type(value) is not FitDeclaration:
        return None
    parent = value.parent
    dependencies = ()
    if type(parent) is ModelSelection:
        dependencies = (parent.declaration,)
        parent = dict(steps=list(parent.steps), recipe=_passive_recipe(parent.declaration.recipe))
    return dict(kind='fit', arguments=dict(recipe=_passive_recipe(value.recipe),
        retrain_id=value.retrain_id, resume_from=parent), inputs=value.inputs,
        values=dependencies, callables=(value.recipe.trainer, value.recipe.responder.factory))


def training_permission_facts(row):
    """Project original source-level training facts without importing business code."""
    raw = row['arguments']
    if row['kind'] == 'fit' and row['role'] == 'value':
        recipe, parent = raw['recipe'], raw['resume_from']
        dependencies = ()
        if type(parent) is dict and 'fit_node' in parent:
            if set(parent) != {'fit_node', 'recipe', 'steps'}:
                raise ValueError('Invalid passive parent selection')
            dependencies = (parent['fit_node'],)
            parent = {key: parent[key] for key in ('recipe', 'steps')}
        monitors = raw['monitors'] or {}
        if set(monitors) != set(recipe['monitor_schemas']):
            raise ValueError('Passive training monitor ports differ')
        return dict(kind='fit', arguments=dict(recipe=recipe, retrain_id=raw['retrain_id'],
                    resume_from=parent), inputs=('train', *sorted(monitors)),
                    input_refs=row['inputs'], values=dependencies)
    selection = raw.get('model') if row['kind'] == 'prompt' else None
    if type(selection) is not dict or 'fit_node' not in selection:
        return None
    if set(selection) != {'fit_node', 'recipe', 'steps'}:
        raise ValueError('Invalid passive model selection')
    return dict(kind='map', arguments=dict(selection={key: selection[key] for key in ('recipe', 'steps')}),
                inputs=(), input_refs=(), values=(selection['fit_node'],))


def __getattr__(name):
    if name == 'PredictorSpec':
        raise AttributeError('PredictorSpec is retired: declare TrainingRecipe(responder=ResponderSpec(...)) and call '
                             'Dataset.map_prompt(..., model=fit_ref.select(steps=[...]))')
    raise AttributeError(f'module {__name__!r} has no attribute {name!r}')
