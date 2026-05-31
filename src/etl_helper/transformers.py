"""Built-in transformation functions for ETL pipelines."""

from __future__ import annotations

import math
from typing import Any, Callable


def filter_rows(predicate: Callable[[dict[str, Any]], bool]) -> Callable[[list[dict[str, Any]]], list[dict[str, Any]]]:
    """Return a transform that keeps only rows matching *predicate*.

    Args:
        predicate: A function that receives a row dict and returns True
            to keep the row.

    Returns:
        A transform callable.

    Example::

        pipe.add_transform(filter_rows(lambda r: r["age"] > 18))
    """

    def _filter(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [r for r in rows if predicate(r)]

    _filter.__name__ = f"filter_rows({getattr(predicate, '__name__', 'anon')})"
    return _filter


def rename_columns(mapping: dict[str, str]) -> Callable[[list[dict[str, Any]]], list[dict[str, Any]]]:
    """Return a transform that renames columns according to *mapping*.

    Args:
        mapping: ``{old_name: new_name}`` dictionary.

    Returns:
        A transform callable.
    """

    def _rename(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        for row in rows:
            new_row: dict[str, Any] = {}
            for k, v in row.items():
                new_row[mapping.get(k, k)] = v
            result.append(new_row)
        return result

    _rename.__name__ = "rename_columns"
    return _rename


def cast_types(mapping: dict[str, type]) -> Callable[[list[dict[str, Any]]], list[dict[str, Any]]]:
    """Return a transform that casts column values to the given types.

    Supported types: ``int``, ``float``, ``str``, ``bool``.

    Args:
        mapping: ``{column_name: target_type}`` dictionary.

    Returns:
        A transform callable.
    """
    _casters: dict[str, Callable[[Any], Any]] = {
        int: lambda v: int(v) if v not in (None, "") else None,
        float: lambda v: float(v) if v not in (None, "") else None,
        str: lambda v: str(v) if v is not None else None,
        bool: lambda v: v not in (None, "", 0, False, "false", "False", "0"),
    }

    def _cast(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        for row in rows:
            new_row = dict(row)
            for col, target in mapping.items():
                if col in new_row and target in _casters:
                    try:
                        new_row[col] = _casters[target](new_row[col])
                    except (ValueError, TypeError):
                        new_row[col] = None
            result.append(new_row)
        return result

    _cast.__name__ = "cast_types"
    return _cast


def fill_nulls(defaults: dict[str, Any]) -> Callable[[list[dict[str, Any]]], list[dict[str, Any]]]:
    """Return a transform that fills None/missing values with defaults.

    Args:
        defaults: ``{column_name: default_value}`` dictionary.

    Returns:
        A transform callable.
    """

    def _fill(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        for row in rows:
            new_row = dict(row)
            for col, default in defaults.items():
                if new_row.get(col) is None:
                    new_row[col] = default
            result.append(new_row)
        return result

    _fill.__name__ = "fill_nulls"
    return _fill


def deduplicate(
    keys: list[str] | None = None,
    keep: str = "first",
) -> Callable[[list[dict[str, Any]]], list[dict[str, Any]]]:
    """Return a transform that removes duplicate rows.

    Args:
        keys: Column names to use for uniqueness. If ``None``, all columns
            are compared.
        keep: ``"first"`` or ``"last"`` — which duplicate to retain.

    Returns:
        A transform callable.
    """

    def _dedup(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        seen: set[tuple[Any, ...]] = set()
        result: list[dict[str, Any]] = []
        iterable = rows if keep == "first" else reversed(rows)
        for row in iterable:
            if keys:
                key_vals = tuple(row.get(k) for k in keys)
            else:
                key_vals = tuple(sorted(row.items()))
            if key_vals not in seen:
                seen.add(key_vals)
                result.append(row)
        if keep == "last":
            result.reverse()
        return result

    _dedup.__name__ = "deduplicate"
    return _dedup


def aggregate(
    group_by: list[str],
    aggs: dict[str, str],
) -> Callable[[list[dict[str, Any]]], list[dict[str, Any]]]:
    """Return a transform that groups rows and aggregates values.

    Args:
        group_by: Columns to group by.
        aggs: ``{column: function}`` where function is one of
            ``"sum"``, ``"mean"``, ``"min"``, ``"max"``, ``"count"``.

    Returns:
        A transform callable.
    """
    _ops: dict[str, Callable[[list[Any]], Any]] = {
        "sum": lambda vals: sum(v for v in vals if v is not None),
        "mean": lambda vals: (
            sum(v for v in vals if v is not None) / max(len([v for v in vals if v is not None]), 1)
        ),
        "min": lambda vals: min((v for v in vals if v is not None), default=None),
        "max": lambda vals: max((v for v in vals if v is not None), default=None),
        "count": lambda vals: len(vals),
    }

    def _agg(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        groups: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
        for row in rows:
            key = tuple(row.get(g) for g in group_by)
        # Fix: accumulate into groups
        groups.clear()
        for row in rows:
            key = tuple(row.get(g) for g in group_by)
            groups.setdefault(key, []).append(row)

        result: list[dict[str, Any]] = []
        for key, group_rows in groups.items():
            out: dict[str, Any] = dict(zip(group_by, key))
            for col, fn_name in aggs.items():
                values = [r.get(col) for r in group_rows]
                out[f"{fn_name}({col})"] = _ops[fn_name](values)
            result.append(out)
        return result

    _agg.__name__ = "aggregate"
    return _agg


def normalize(
    columns: list[str],
    method: str = "minmax",
) -> Callable[[list[dict[str, Any]]], list[dict[str, Any]]]:
    """Return a transform that normalises numeric columns.

    Args:
        columns: Columns to normalise.
        method: ``"minmax"`` scales to [0, 1]; ``"zscore"`` standardises.

    Returns:
        A transform callable.
    """

    def _norm(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if not rows:
            return rows
        result = [dict(r) for r in rows]
        for col in columns:
            values = [r.get(col) for r in result]
            numeric = [float(v) for v in values if v is not None and isinstance(v, (int, float))]
            if not numeric:
                continue
            lo, hi = min(numeric), max(numeric)
            mean_val = sum(numeric) / len(numeric)
            std_val = math.sqrt(sum((x - mean_val) ** 2 for x in numeric) / len(numeric)) or 1.0
            for row in result:
                v = row.get(col)
                if v is None or not isinstance(v, (int, float)):
                    continue
                if method == "minmax":
                    row[col] = (float(v) - lo) / (hi - lo) if hi != lo else 0.0
                elif method == "zscore":
                    row[col] = (float(v) - mean_val) / std_val
        return result

    _norm.__name__ = "normalize"
    return _norm
