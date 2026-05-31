# etl-helper

[![PyPI version](https://badge.fury.io/py/etl-helper.svg)](https://pypi.org/project/etl-helper/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)](https://www.python.org/downloads/)

A CLI tool for building ETL pipelines with composable transformations.

## Features

- **Chainable pipeline API** — compose sources, transforms, and sinks fluently
- **Built-in transforms** — filter, rename, cast, deduplicate, aggregate, normalise
- **Multiple sources/sinks** — CSV, JSON, JSON Lines, SQLite
- **CLI interface** — `etl run`, `etl validate`, `etl describe`
- **Type-hinted & documented** — every public function has full annotations and docstrings

## Quick Start

```bash
pip install etl-helper
```

Create a pipeline file `my_pipeline.py`:

```python
from etl_helper import Pipeline
from etl_helper.transformers import filter_rows, rename_columns, aggregate
from etl_helper.sources import CSVSource
from etl_helper.sinks import CSVSink

pipeline = Pipeline(name="sales-etl")
pipeline.add_source(CSVSource("data/sales.csv"))
pipeline.add_transform(filter_rows(lambda r: float(r["amount"]) > 100))
pipeline.add_transform(rename_columns({"cust": "customer"}))
pipeline.add_sink(CSVSink("output/filtered_sales.csv"))
```

Run it:

```bash
# Execute
etl run my_pipeline.py

# Validate only
etl validate my_pipeline.py

# Describe pipeline structure
etl describe my_pipeline.py
```

## Programmatic Usage

```python
from etl_helper import Pipeline, filter_rows, rename_columns, deduplicate

pipe = Pipeline(name="example")
pipe.add_source(lambda: iter([{"name": "Alice", "age": 30}, {"name": "Bob", "age": 25}]))
pipe.add_transform(filter_rows(lambda r: r["age"] >= 30))
pipe.add_transform(rename_columns({"name": "full_name"}))
pipe.add_transform(deduplicate())

result = pipe.execute()
# [{"full_name": "Alice", "age": 30}]
```

## Built-in Transforms

| Transform        | Description                              |
|------------------|------------------------------------------|
| `filter_rows`    | Keep rows matching a predicate           |
| `rename_columns` | Rename columns via a mapping dict        |
| `cast_types`     | Cast column values to int/float/str/bool |
| `fill_nulls`     | Replace None with default values         |
| `deduplicate`    | Remove duplicate rows by key columns     |
| `aggregate`      | Group by columns and aggregate (sum/mean/min/max/count) |
| `normalize`      | Min-max or z-score normalisation         |

## Sources & Sinks

- **CSVSource / CSVSink** — read/write CSV files
- **JSONSource / JSONSink** — read/write JSON and JSONL files
- **SQLiteSource / SQLiteSink** — read/write SQLite databases

## License

MIT
