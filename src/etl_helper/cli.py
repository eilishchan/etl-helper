"""CLI interface for etl-helper."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from typing import Any

import click

from etl_helper import __version__
from etl_helper.pipeline import Pipeline


@click.group()
@click.version_option(version=__version__, prog_name="etl")
def cli() -> None:
    """etl-helper — build and run ETL pipelines from the command line."""


@cli.command()
@click.argument("pipeline_file", type=click.Path(exists=True))
@click.option("--dry-run", is_flag=True, help="Validate only, do not execute.")
def run(pipeline_file: str, dry_run: bool) -> None:
    """Execute an ETL pipeline defined in a Python file.

    The file must define a variable called ``pipeline`` that is an
    instance of ``etl_helper.Pipeline``.
    """
    path = Path(pipeline_file)
    spec = importlib.util.spec_from_file_location("pipeline_mod", path)
    if spec is None or spec.loader is None:
        click.echo(f"Error: cannot load {path}", err=True)
        sys.exit(1)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    pipe: Pipeline | None = getattr(mod, "pipeline", None)
    if pipe is None:
        click.echo("Error: pipeline file must define a 'pipeline' variable", err=True)
        sys.exit(1)

    issues = pipe.validate()
    if issues:
        for issue in issues:
            click.echo(f"Warning: {issue}", err=True)
        if dry_run:
            sys.exit(1)

    if dry_run:
        click.echo("Pipeline is valid.")
        click.echo(pipe.describe())
        return

    result = pipe.execute()
    click.echo(f"Pipeline complete — {len(result)} rows processed.")


@cli.command()
@click.argument("pipeline_file", type=click.Path(exists=True))
def validate(pipeline_file: str) -> None:
    """Validate an ETL pipeline file without running it."""
    path = Path(pipeline_file)
    spec = importlib.util.spec_from_file_location("pipeline_mod", path)
    if spec is None or spec.loader is None:
        click.echo(f"Error: cannot load {path}", err=True)
        sys.exit(1)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    pipe: Pipeline | None = getattr(mod, "pipeline", None)
    if pipe is None:
        click.echo("Error: pipeline file must define a 'pipeline' variable", err=True)
        sys.exit(1)

    issues = pipe.validate()
    if issues:
        for issue in issues:
            click.echo(f"⚠ {issue}")
        sys.exit(1)
    else:
        click.echo("✓ Pipeline configuration is valid.")


@cli.command()
@click.argument("pipeline_file", type=click.Path(exists=True))
def describe(pipeline_file: str) -> None:
    """Print a human-readable description of an ETL pipeline."""
    path = Path(pipeline_file)
    spec = importlib.util.spec_from_file_location("pipeline_mod", path)
    if spec is None or spec.loader is None:
        click.echo(f"Error: cannot load {path}", err=True)
        sys.exit(1)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    pipe: Pipeline | None = getattr(mod, "pipeline", None)
    if pipe is None:
        click.echo("Error: pipeline file must define a 'pipeline' variable", err=True)
        sys.exit(1)

    click.echo(pipe.describe())
