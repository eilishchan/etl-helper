"""Sink adapters for writing data from ETL pipelines."""

from __future__ import annotations

import csv
import json
import sqlite3
from pathlib import Path
from typing import Any


class CSVSink:
    """Write rows to a CSV file.

    Args:
        path: Output file path.
        encoding: File encoding (default ``utf-8``).

    Example::

        sink = CSVSink("output/result.csv")
        sink([{"name": "Alice", "age": 30}])
    """

    def __init__(self, path: str | Path, encoding: str = "utf-8") -> None:
        self.path = Path(path)
        self.encoding = encoding

    def __call__(self, rows: list[dict[str, Any]]) -> None:
        """Write rows to the CSV file."""
        if not rows:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fieldnames = list(rows[0].keys())
        with open(self.path, "w", encoding=self.encoding, newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)

    def __repr__(self) -> str:
        return f"CSVSink({self.path!s})"


class JSONSink:
    """Write rows to a JSON file.

    Args:
        path: Output file path.
        jsonl: If ``True``, write one JSON object per line.
        indent: JSON indentation (only used when ``jsonl=False``).

    Example::

        sink = JSONSink("output/records.json", indent=2)
    """

    def __init__(self, path: str | Path, jsonl: bool = False, indent: int | None = 2) -> None:
        self.path = Path(path)
        self.jsonl = jsonl
        self.indent = indent

    def __call__(self, rows: list[dict[str, Any]]) -> None:
        """Write rows to the JSON file."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.path, "w", encoding="utf-8") as fh:
            if self.jsonl:
                for row in rows:
                    fh.write(json.dumps(row, default=str) + "\n")
            else:
                json.dump(rows, fh, indent=self.indent, default=str)

    def __repr__(self) -> str:
        return f"JSONSink({self.path!s})"


class SQLiteSink:
    """Write rows to a SQLite database table.

    The table is created automatically if it does not exist.

    Args:
        db_path: Path to the SQLite database file.
        table: Target table name.

    Example::

        sink = SQLiteSink("output.db", table="results")
        sink([{"name": "Alice", "score": 95}])
    """

    def __init__(self, db_path: str | Path, table: str = "output") -> None:
        self.db_path = Path(db_path)
        self.table = table

    def __call__(self, rows: list[dict[str, Any]]) -> None:
        """Write rows to the SQLite table."""
        if not rows:
            return
        columns = list(rows[0].keys())
        placeholders = ", ".join("?" for _ in columns)
        col_defs = ", ".join(f'"{c}" TEXT' for c in columns)
        col_names = ", ".join(f'"{c}"' for c in columns)
        sql_create = f'CREATE TABLE IF NOT EXISTS "{self.table}" ({col_defs})'
        sql_insert = f'INSERT INTO "{self.table}" ({col_names}) VALUES ({placeholders})'

        conn = sqlite3.connect(str(self.db_path))
        try:
            conn.execute(sql_create)
            for row in rows:
                values = [row.get(c) for c in columns]
                conn.execute(sql_insert, values)
            conn.commit()
        finally:
            conn.close()

    def __repr__(self) -> str:
        return f"SQLiteSink({self.db_path!s}, table={self.table!r})"
