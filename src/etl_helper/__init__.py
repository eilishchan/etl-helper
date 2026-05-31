"""etl-helper: A CLI tool for building ETL pipelines with AI-assisted transformations."""

from etl_helper.pipeline import Pipeline
from etl_helper.transformers import (
    filter_rows,
    rename_columns,
    cast_types,
    fill_nulls,
    deduplicate,
    aggregate,
    normalize,
)

__version__ = "0.1.0"
__all__ = [
    "Pipeline",
    "filter_rows",
    "rename_columns",
    "cast_types",
    "fill_nulls",
    "deduplicate",
    "aggregate",
    "normalize",
]
