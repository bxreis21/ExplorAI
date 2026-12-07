"""Contracts for preprocessing JSON documents into JSON Lines."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class PreprocessInput:
    """Source JSON path and destination for normalized JSON Lines."""

    input_path: str | Path
    output_path: str | Path


@dataclass(frozen=True)
class PreprocessOutput:
    """Path containing JSON Lines documents ready for profiling."""

    prepared_input_path: Path
