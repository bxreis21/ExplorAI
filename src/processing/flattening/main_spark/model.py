"""Contracts for the Spark flattening service."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame


@dataclass(frozen=True)
class FlattenInput:
    """Represent a Spark DataFrame containing document objects."""

    documents: DataFrame


@dataclass(frozen=True)
class FlattenOutput:
    """Represent catalog and lazily evaluated Spark output tables."""

    catalog: DataFrame
    tables: dict[str, DataFrame]
