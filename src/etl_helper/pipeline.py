"""Pipeline orchestration for ETL workflows."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any, Callable, Iterator

logger = logging.getLogger(__name__)

SourceFn = Callable[[], Iterator[dict[str, Any]]]
TransformFn = Callable[[list[dict[str, Any]]], list[dict[str, Any]]]
SinkFn = Callable[[list[dict[str, Any]]], None]


@dataclass
class Pipeline:
    """An ETL pipeline that chains sources, transforms, and sinks.

    Example::

        pipe = Pipeline(name="my-etl")
        pipe.add_source(CSVSource("input.csv"))
        pipe.add_transform(filter_rows(lambda r: r["age"] > 18))
        pipe.add_transform(rename_columns({"name": "full_name"}))
        pipe.add_sink(CSVSink("output.csv"))
        result = pipe.execute()

    Attributes:
        name: Human-readable pipeline name.
        sources: Registered source callables.
        transforms: Registered transform callables.
        sinks: Registered sink callables.
    """

    name: str = "pipeline"
    sources: list[SourceFn] = field(default_factory=list)
    transforms: list[TransformFn] = field(default_factory=list)
    sinks: list[SinkFn] = field(default_factory=list)

    def add_source(self, source: SourceFn) -> Pipeline:
        """Register a data source.

        Args:
            source: A callable that returns an iterator of row dicts.

        Returns:
            Self, for method chaining.
        """
        self.sources.append(source)
        return self

    def add_transform(self, transform: TransformFn) -> Pipeline:
        """Register a transformation step.

        Args:
            transform: A callable that takes a list of rows and returns
                a transformed list of rows.

        Returns:
            Self, for method chaining.
        """
        self.transforms.append(transform)
        return self

    def add_sink(self, sink: SinkFn) -> Pipeline:
        """Register a data sink.

        Args:
            sink: A callable that accepts a list of row dicts.

        Returns:
            Self, for method chaining.
        """
        self.sinks.append(sink)
        return self

    @classmethod
    def chain(cls, *steps: SourceFn | TransformFn | SinkFn, name: str = "pipeline") -> Pipeline:
        """Create a pipeline from an ordered sequence of steps.

        The first callable is treated as a source, the last as a sink,
        and everything in between as transforms.

        Args:
            *steps: Ordered callables (source, transforms..., sink).
            name: Pipeline name.

        Returns:
            A configured Pipeline instance.

        Raises:
            ValueError: If fewer than two steps are provided.
        """
        if len(steps) < 2:
            raise ValueError("chain() requires at least a source and a sink")
        pipe = cls(name=name)
        pipe.add_source(steps[0])
        for step in steps[1:-1]:
            pipe.add_transform(step)
        pipe.add_sink(steps[-1])
        return pipe

    def execute(self) -> list[dict[str, Any]]:
        """Run the full ETL pipeline.

        Returns:
            The final transformed dataset (list of row dicts).

        Raises:
            RuntimeError: If no sources or sinks are registered.
        """
        if not self.sources:
            raise RuntimeError("Pipeline has no sources registered")
        if not self.sinks:
            raise RuntimeError("Pipeline has no sinks registered")

        logger.info("Pipeline '%s': extracting from %d source(s)", self.name, len(self.sources))

        # Extract
        data: list[dict[str, Any]] = []
        for src in self.sources:
            data.extend(src())
        logger.info("Extracted %d rows", len(data))

        # Transform
        for i, tfn in enumerate(self.transforms):
            before = len(data)
            data = tfn(data)
            logger.info("Transform %d: %d -> %d rows", i + 1, before, len(data))

        # Load
        for sink in self.sinks:
            sink(data)
        logger.info("Loaded %d rows to %d sink(s)", len(data), len(self.sinks))

        return data

    def validate(self) -> list[str]:
        """Validate pipeline configuration.

        Returns:
            List of warning/error messages. Empty if valid.
        """
        issues: list[str] = []
        if not self.sources:
            issues.append("No sources registered")
        if not self.sinks:
            issues.append("No sinks registered")
        return issues

    def describe(self) -> str:
        """Return a human-readable description of the pipeline.

        Returns:
            Multi-line string summarising the pipeline steps.
        """
        lines = [f"Pipeline: {self.name}"]
        lines.append(f"  Sources:    {len(self.sources)}")
        lines.append(f"  Transforms: {len(self.transforms)}")
        lines.append(f"  Sinks:      {len(self.sinks)}")
        for i, src in enumerate(self.sources):
            lines.append(f"  [{i+1}] Source: {getattr(src, '__name__', repr(src))}")
        for i, tfn in enumerate(self.transforms):
            lines.append(f"  [{i+1}] Transform: {getattr(tfn, '__name__', repr(tfn))}")
        for i, snk in enumerate(self.sinks):
            lines.append(f"  [{i+1}] Sink: {getattr(snk, '__name__', repr(snk))}")
        return "\n".join(lines)
