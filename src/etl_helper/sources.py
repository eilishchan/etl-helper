"""Source adapters for reading data into ETL pipelines."""

from __future__ import annotations

import csv
import json
import sqlite3
from pathlib import Path
from typing import Any, Iterator


class CSVSource:
    """Read rows from a CSV file.

    Args:
        path: Path to the CSV file.
        encoding: File encoding (default ``utf-8``).
        delimiter: Column delimiter (default ``,``).

    Example::

        source = CSVSource("data/input.csv")
        rows = list(source())
    """

    def __init__(self, path: str | Path, encoding: str = "utf-8", delimiter: str = ",") -> None:
        self.path = Path(path)
        self.encoding = encoding
        self.delimiter = delimiter

    def __call__(self) -> Iterator[dict[str, Any]]:
        """Yield rows as dictionaries."""
        with open(self.path, encoding=self.encoding, newline="") as fh:
            reader = csv.DictReader(fh, delimiter=self.delimiter)
            for row in reader:
                yield dict(row)

    def __repr__(self) -> str:
        return f"CSVSource({self.path!s})"


class JSONSource:
    """Read rows from a JSON or JSON Lines file.

    Args:
        path: Path to the JSON file.
        jsonl: If ``True``, treat the file as JSON Lines (one object per line).

    Example::

        source = JSONSource("data/records.json", jsonl=False)
    """

    def __init__(self, path: str | Path, jsonl: bool = False) -> None:
        self.path = Path(path)
        self.jsonl = jsonl

    def __call__(self) -> Iterator[dict[str, Any]]:
        """Yield rows as dictionaries."""
        with open(self.path, encoding="utf-8") as fh:
            if self.jsonl:
                for line in fh:
                    line = line.strip()
                    if line:
                        yield json.loads(line)
            else:
                data = json.load(fh)
                if isinstance(data, list):
                    yield from data
                elif isinstance(data, dict):
                    yield data

    def __repr__(self) -> str:
        return f"JSONSource({self.path!s})"


class SQLiteSource:
    """Read rows from a SQLite database query.

    Args:
        db_path: Path to the SQLite database file.
        query: SQL query to execute.
        params: Optional query parameters.

    Example::

        source = SQLiteSource("app.db", "SELECT * FROM users WHERE active = ?", params=[1])
    """

    def __init__(
        self,
        db_path: str | Path,
        query: str,
        params: list[Any] | None = None,
    ) -> None:
        self.db_path = Path(db_path)
        self.query = query
        self.params = params or []

    def __call__(self) -> Iterator[dict[str, Any]]:
        """Yield query result rows as dictionaries."""
        conn = sqlite3.connect(str(self.db_path))
        conn.row_factory = sqlite3.Row
        try:
            cursor = conn.execute(self.query, self.params)
            for row in cursor:
                yield dict(row)
        finally:
            conn.close()

    def __repr__(self) -> str:
        return f"SQLiteSource({self.db_path!s})"
