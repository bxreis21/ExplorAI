"""Contracts for the Spark JSON profiling service."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, TypedDict

from pyspark.sql import DataFrame


class TypeMetric(TypedDict):
    """Count and percentage for one observed JSON type."""

    count: int
    percentage: float


class ValueMetric(TypedDict):
    """Count and percentage for one categorical value."""

    type: str
    value: Any
    count: int
    percentage: float


class NumericStatistics(TypedDict):
    """Descriptive statistics for numeric values."""

    count: int
    mean: float
    stddev: float | None
    min: int | float
    max: int | float


class Sample(TypedDict):
    """One sampled field value."""

    type: str
    value: Any


class PresenceMetric(TypedDict):
    """Count and percentage for a field-presence state."""

    count: int
    percentage: float


class LocalPresence(TypedDict):
    """Presence metrics relative to the field's applicable parent contexts."""

    present: PresenceMetric
    missing: PresenceMetric
    null: PresenceMetric


class DocumentPresence(TypedDict):
    """Document-level occurrence of a field path."""

    count: int
    percentage: float


class FieldPresence(TypedDict):
    """Local states, hierarchy projection, and observed document reach."""

    local: LocalPresence
    document: DocumentPresence
    hierarchy_projected_percentage: float


class ProfileEntry(TypedDict):
    """Profile metadata and statistics for a hierarchical JSON field."""

    field_name: str
    field_path: str
    parent_path: str
    presence: FieldPresence
    type_distribution: dict[str, TypeMetric]
    numeric_statistics: NumericStatistics | None
    is_categorical: bool
    value_distribution: list[ValueMetric]
    samples: list[Sample]


Catalog = dict[str, ProfileEntry]


@dataclass(frozen=True)
class ProfileInput:
    """Input documents and categorical-cardinality threshold."""

    raw_documents: DataFrame
    categorical_limit: int = 10


class ProfileOutput(TypedDict):
    """JSON-compatible profile output containing the hierarchical catalog."""

    catalog: Catalog
