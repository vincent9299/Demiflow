"""Lazy Dataset readers/types facade; contracts can load without the runtime."""
from importlib import import_module as _import_module

__all__ = [
    'schema',
    'from_items',
    'from_iter',
    'read_records',
    'range',
    'from_arrow',
    'from_numpy',
    'from_pandas',
    'read_parquet',
    'read_json',
    'read_csv',
    'read_text',
    'read_binary_files',
    'read_images',
    'read_sql',
    'read_datasource',
    'read_lance',
    "FitRef",
    "ModelSelection",
    "TrainingRecipe",
    "ResponderSpec",
    "Dataset",
    "MaterializedDataset",
    "BlockMetadata",
    "Datasource",
    "ReadTask",
    "Datasink",
    "FileWriteTarget",
    "WriteResult",
    "AbsMax",
    "AggregateFnV2",
    "Count",
    "Max",
    "Mean",
    "Min",
    "Std",
    "Sum",
]


_EXPORTS = {
    **{name: (".training", name) for name in ("TrainingRecipe", "ResponderSpec", "FitRef", "ModelSelection")},
    **{name: (".dataset", name) for name in ("Dataset", "MaterializedDataset")},
    **{name: (".datasource", name) for name in ("BlockMetadata", "Datasource", "ReadTask")},
    **{name: (".datasink", name) for name in ("Datasink", "FileWriteTarget", "WriteResult")},
    **{name: (".aggregate", name) for name in (
        "AbsMax", "AggregateFnV2", "Count", "Max", "Mean", "Min", "Std", "Sum",
    )},
    "schema": ("..lance.schema", "schema"),
    **{name: (".read_api", name) for name in (
        "from_items", "from_iter", "read_records", "range",
        "from_arrow", "from_numpy", "from_pandas", "read_parquet", "read_json", "read_csv",
        "read_text", "read_binary_files", "read_images", "read_sql", "read_datasource",
        "read_lance",
    )},
}


def __getattr__(name):
    if name == "PredictorSpec":
        from . import training
        return training.PredictorSpec  # raises the retirement hint
    if name not in _EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attribute = _EXPORTS[name]
    value = getattr(_import_module(module_name, __name__), attribute)
    globals()[name] = value
    return value


def __dir__():
    return sorted(set(globals()) | set(__all__))
