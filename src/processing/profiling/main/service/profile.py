"""Distributed profiling of hierarchical JSON documents with Spark."""

from __future__ import annotations

import hashlib
import json
import math
from typing import Any, Iterator

from pyspark.sql import Row

from ..model import (
    NumericStatistics,
    ProfileEntry,
    ProfileInput,
    ProfileOutput,
    Sample,
    TypeMetric,
    ValueMetric,
)

_SAMPLE_LIMIT = 10
_SCALAR_TYPES = {"boolean", "float", "integer", "string"}


class Profile:
    """Build a hierarchical profile catalog from JSON Lines documents."""

    def __init__(self, input_data: ProfileInput) -> None:
        """Store the input contract after validating the cardinality limit."""
        if input_data.categorical_limit < 1:
            raise ValueError("categorical_limit must be greater than zero")
        self._input = input_data

    @staticmethod
    def _type_name(value: Any) -> str:
        """Map a decoded JSON value to its catalog type label."""
        if value is None:
            return "null"
        if isinstance(value, bool):
            return "boolean"
        if isinstance(value, int):
            return "integer"
        if isinstance(value, float):
            return "float"
        if isinstance(value, str):
            return "string"
        if isinstance(value, dict):
            return "object"
        if isinstance(value, list):
            return "array"
        raise TypeError(f"Unsupported JSON value type: {type(value).__name__}")

    @staticmethod
    def _observe_number(value: int | float, summary: dict[str, Any]) -> None:
        """Update the Welford accumulator and extrema for one number."""
        count = summary["numeric_count"] + 1
        delta = float(value) - summary["numeric_mean"]
        mean = summary["numeric_mean"] + delta / count
        summary["numeric_m2"] += delta * (float(value) - mean)
        summary["numeric_mean"] = mean
        summary["numeric_count"] = count
        summary["numeric_min"] = (
            value
            if summary["numeric_min"] is None
            else min(summary["numeric_min"], value)
        )
        summary["numeric_max"] = (
            value
            if summary["numeric_max"] is None
            else max(summary["numeric_max"], value)
        )

    @staticmethod
    def _observe_categorical_value(
        value: Any,
        summary: dict[str, Any],
        categorical_limit: int,
    ) -> None:
        """Count a scalar category until its cardinality exceeds the limit."""
        serialized = json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        value_counts = summary["value_counts"]
        if serialized in value_counts:
            stored_value, count = value_counts[serialized]
            value_counts[serialized] = stored_value, count + 1
        elif len(value_counts) < categorical_limit:
            value_counts[serialized] = value, 1
        else:
            summary["value_overflow"] = True
            value_counts.clear()

    @staticmethod
    def _empty_summary(
        parent_path: str,
        is_array_item: bool = False,
    ) -> dict[str, Any]:
        """Create an empty mutable summary for one field path."""
        return {
            "parent_path": parent_path,
            "is_array_item": is_array_item,
            "observed_count": 0,
            "type_counts": {},
            "non_null_types": set(),
            "numeric_count": 0,
            "numeric_mean": 0.0,
            "numeric_m2": 0.0,
            "numeric_min": None,
            "numeric_max": None,
            "value_counts": {},
            "value_overflow": False,
            "samples": {},
        }

    @staticmethod
    def _percentage(count: int, denominator: int) -> float:
        """Return a percentage, with zero for an empty applicable scope."""
        if denominator == 0:
            return 0.0
        return count * 100.0 / denominator

    @staticmethod
    def _numeric_statistics(
        summary: dict[str, Any],
    ) -> NumericStatistics | None:
        """Return numeric metrics or None when no numbers were observed."""
        count = summary["numeric_count"]
        if count == 0:
            return None
        stddev = (
            math.sqrt(summary["numeric_m2"] / (count - 1))
            if count > 1
            else None
        )
        return {
            "count": count,
            "mean": summary["numeric_mean"],
            "stddev": stddev,
            "min": summary["numeric_min"],
            "max": summary["numeric_max"],
        }

    @staticmethod
    def _select_samples(
        candidates_by_type: dict[str, list[tuple[int, str]]],
    ) -> list[Sample]:
        """Select up to ten samples while retaining representation by type."""
        selected: list[tuple[int, str, str]] = []
        remaining: list[tuple[int, str, str]] = []
        for value_type, candidates in candidates_by_type.items():
            ordered = sorted(candidates, key=lambda candidate: candidate[0])
            if ordered:
                priority, value = ordered[0]
                selected.append((priority, value_type, value))
                remaining.extend(
                    (priority, value_type, value)
                    for priority, value in ordered[1:]
                )
        selected.extend(
            sorted(remaining, key=lambda candidate: candidate[0])[
                :_SAMPLE_LIMIT - len(selected)
            ]
        )
        return [
            {"type": value_type, "value": json.loads(value)}
            for _, value_type, value in sorted(
                selected[:_SAMPLE_LIMIT],
                key=lambda candidate: candidate[0],
            )
        ]

    @staticmethod
    def _merge_numeric_statistics(
        merged: dict[str, Any],
        right: dict[str, Any],
    ) -> None:
        """Combine two parallel numeric-statistics accumulators."""
        left_count = merged["numeric_count"]
        right_count = right["numeric_count"]
        if right_count == 0:
            return
        if left_count == 0:
            for key in (
                "numeric_count",
                "numeric_mean",
                "numeric_m2",
                "numeric_min",
                "numeric_max",
            ):
                merged[key] = right[key]
            return

        count = left_count + right_count
        delta = right["numeric_mean"] - merged["numeric_mean"]
        merged["numeric_mean"] += delta * right_count / count
        merged["numeric_m2"] += (
            right["numeric_m2"]
            + delta * delta * left_count * right_count / count
        )
        merged["numeric_count"] = count
        merged["numeric_min"] = min(
            merged["numeric_min"],
            right["numeric_min"],
        )
        merged["numeric_max"] = max(
            merged["numeric_max"],
            right["numeric_max"],
        )

    @staticmethod
    def _merge_categorical_values(
        merged: dict[str, Any],
        right: dict[str, Any],
        categorical_limit: int,
    ) -> None:
        """Merge bounded categorical counts and detect excess cardinality."""
        if merged["value_overflow"] or right["value_overflow"]:
            merged["value_overflow"] = True
            merged["value_counts"] = {}
            return

        value_counts = dict(merged["value_counts"])
        for key, (value, count) in right["value_counts"].items():
            if key in value_counts:
                existing_value, existing_count = value_counts[key]
                value_counts[key] = existing_value, existing_count + count
            else:
                value_counts[key] = value, count
            if len(value_counts) > categorical_limit:
                merged["value_overflow"] = True
                merged["value_counts"] = {}
                return
        merged["value_counts"] = value_counts

    @staticmethod
    def _merge_samples(
        left: dict[str, list[tuple[int, str]]],
        right: dict[str, list[tuple[int, str]]],
    ) -> dict[str, list[tuple[int, str]]]:
        """Keep the lowest-priority bounded samples for each observed type."""
        samples: dict[str, list[tuple[int, str]]] = {}
        for value_type in left.keys() | right.keys():
            candidates = left.get(value_type, []) + right.get(value_type, [])
            samples[value_type] = sorted(
                candidates,
                key=lambda candidate: candidate[0],
            )[:_SAMPLE_LIMIT]
        return samples

    @classmethod
    def _observe_value(
        cls,
        value: Any,
        path: str,
        document_id: int,
        sequence: int,
        summary: dict[str, Any],
        categorical_limit: int,
    ) -> None:
        """Update type, numeric, categorical, and sample metrics for one value."""
        value_type = cls._type_name(value)
        type_counts = summary["type_counts"]
        type_counts[value_type] = type_counts.get(value_type, 0) + 1

        if value is not None:
            summary["non_null_types"].add(value_type)

        if value_type in {"integer", "float"}:
            cls._observe_number(value, summary)

        if value_type in _SCALAR_TYPES:
            cls._observe_categorical_value(
                value,
                summary,
                categorical_limit,
            )

        serialized_value = json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        sample_priority = int.from_bytes(
            hashlib.blake2b(
                f"{document_id}:{sequence}:{path}".encode("utf-8"),
                digest_size=8,
            ).digest(),
            byteorder="big",
        )
        candidates = summary["samples"].setdefault(value_type, [])
        candidates.append((sample_priority, serialized_value))
        candidates.sort(key=lambda candidate: candidate[0])
        del candidates[_SAMPLE_LIMIT:]

    @classmethod
    def _observe_field(
        cls,
        value: Any,
        path: str,
        parent_path: str,
        document_id: int,
        sequence: int,
        fields: dict[str, dict[str, Any]],
        scopes: dict[str, int],
        document_paths: set[str],
        categorical_limit: int,
        is_array_item: bool = False,
    ) -> None:
        """Observe one property or array item and recursively visit nested data."""
        summary = fields.setdefault(
            path,
            cls._empty_summary(parent_path, is_array_item),
        )
        summary["observed_count"] += 1
        document_paths.add(path)
        cls._observe_value(
            value,
            path,
            document_id,
            sequence,
            summary,
            categorical_limit,
        )

        if isinstance(value, dict):
            scopes[path] = scopes.get(path, 0) + 1
            for child_name, child_value in value.items():
                child_path = f"{path}.{child_name}"
                cls._observe_field(
                    child_value,
                    child_path,
                    path,
                    document_id,
                    sequence + 1,
                    fields,
                    scopes,
                    document_paths,
                    categorical_limit,
                )
        elif isinstance(value, list):
            item_path = f"{path}[]"
            for index, item in enumerate(value):
                cls._observe_field(
                    item,
                    item_path,
                    path,
                    document_id,
                    sequence + index + 1,
                    fields,
                    scopes,
                    document_paths,
                    categorical_limit,
                    is_array_item=True,
                )

    @classmethod
    def _merge_records(
        cls,
        left: Any,
        right: Any,
        categorical_limit: int,
    ) -> Any:
        """Merge field summaries or applicable-context counts by key type."""
        if isinstance(left, int):
            return left + right

        merged = dict(left)
        merged["type_counts"] = dict(left["type_counts"])
        for value_type, count in right["type_counts"].items():
            merged["type_counts"][value_type] = (
                merged["type_counts"].get(value_type, 0) + count
            )
        merged["non_null_types"] = (
            left["non_null_types"] | right["non_null_types"]
        )
        merged["observed_count"] = (
            left["observed_count"] + right["observed_count"]
        )
        merged["is_array_item"] = (
            left["is_array_item"] or right["is_array_item"]
        )
        cls._merge_numeric_statistics(merged, right)
        cls._merge_categorical_values(merged, right, categorical_limit)
        merged["samples"] = cls._merge_samples(left["samples"], right["samples"])
        return merged

    @classmethod
    def _summarize_partition(
        cls,
        rows: Iterator[tuple[Row, int]],
        categorical_limit: int,
    ) -> Iterator[tuple[tuple[Any, ...], Any]]:
        """Summarize each JSON document once and emit partition-local records."""
        fields: dict[str, dict[str, Any]] = {}
        scopes: dict[str, int] = {}
        sequence = 0

        for row, document_id in rows:
            raw_document = row[0]
            if raw_document is None or not raw_document.strip():
                continue
            document = json.loads(raw_document)
            if not isinstance(document, dict):
                raise ValueError("Each JSON document must be an object")

            scopes["$"] = scopes.get("$", 0) + 1
            document_paths: set[str] = set()
            for field_name, value in document.items():
                sequence += 1
                path = f"$.{field_name}"
                cls._observe_field(
                    value,
                    path,
                    "$",
                    document_id,
                    sequence,
                    fields,
                    scopes,
                    document_paths,
                    categorical_limit,
                )

            for path in document_paths:
                yield ("document", path, document_id), 1

        for path, summary in fields.items():
            yield ("field", path), summary
        for path, count in scopes.items():
            yield ("scope", path), count

    @classmethod
    def _to_profile_entry(
        cls,
        path: str,
        summary: dict[str, Any],
        scopes: dict[str, int],
        hierarchy_projected_percentages: dict[str, float],
        categorical_limit: int,
    ) -> ProfileEntry:
        """Finalize one field summary using its applicable parent contexts."""
        applicable_count = (
            summary["observed_count"]
            if summary["is_array_item"]
            else scopes.get(summary["parent_path"], 0)
        )
        missing_count = applicable_count - summary["observed_count"]
        type_counts = summary["type_counts"]
        null_count = type_counts.get("null", 0)
        non_null_count = sum(
            count
            for value_type, count in type_counts.items()
            if value_type != "null"
        )
        type_distribution: dict[str, TypeMetric] = {
            value_type: {
                "count": count,
                "percentage": cls._percentage(count, applicable_count),
            }
            for value_type, count in sorted(type_counts.items())
        }

        is_categorical = (
            len(summary["non_null_types"]) == 1
            and summary["non_null_types"].issubset(_SCALAR_TYPES)
            and not summary["value_overflow"]
            and len(summary["value_counts"]) <= categorical_limit
        )
        value_distribution: list[ValueMetric] = []
        samples: list[Sample] = []
        if is_categorical:
            value_distribution = [
                {
                    "type": next(iter(summary["non_null_types"])),
                    "value": value,
                    "count": count,
                    "percentage": cls._percentage(count, applicable_count),
                }
                for _, (value, count) in sorted(
                    summary["value_counts"].items()
                )
            ]
            if null_count:
                value_distribution.append(
                    {
                        "type": "null",
                        "value": None,
                        "count": null_count,
                        "percentage": cls._percentage(
                            null_count,
                            applicable_count,
                        ),
                    }
                )
        else:
            samples = cls._select_samples(summary["samples"])

        numeric_statistics = cls._numeric_statistics(summary)
        local_present_percentage = cls._percentage(
            non_null_count,
            applicable_count,
        )
        parent_hierarchy_percentage = (
            100.0
            if summary["parent_path"] == "$"
            else hierarchy_projected_percentages[summary["parent_path"]]
        )
        return {
            "field_name": path.rsplit(".", 1)[-1],
            "field_path": path,
            "parent_path": summary["parent_path"],
            "presence": {
                "local": {
                    "present": {
                        "count": non_null_count,
                        "percentage": cls._percentage(
                            non_null_count,
                            applicable_count,
                        ),
                    },
                    "missing": {
                        "count": missing_count,
                        "percentage": cls._percentage(
                            missing_count,
                            applicable_count,
                        ),
                    },
                    "null": {
                        "count": null_count,
                        "percentage": cls._percentage(
                            null_count,
                            applicable_count,
                        ),
                    },
                },
                "document": {
                    "count": summary["document_count"],
                    "percentage": cls._percentage(
                        summary["document_count"],
                        scopes["$"],
                    ),
                },
                "hierarchy_projected_percentage": (
                    parent_hierarchy_percentage
                    * local_present_percentage
                    / 100.0
                ),
            },
            "type_distribution": type_distribution,
            "numeric_statistics": numeric_statistics,
            "is_categorical": is_categorical,
            "value_distribution": value_distribution,
            "samples": samples,
        }

    @staticmethod
    def _aggregate_document_record(
        record: tuple[tuple[Any, ...], Any],
    ) -> tuple[tuple[str, str], Any]:
        """Convert each unique document-field observation into a field count."""
        key, value = record
        if key[0] == "document":
            return ("document_count", key[1]), value
        return (key[0], key[1]), value

    @property
    def result(self) -> ProfileOutput:
        """Return the catalog aggregated from all input partitions."""
        categorical_limit = self._input.categorical_limit
        partition_records = (
            self._input.raw_documents.rdd
            .zipWithUniqueId()
            .mapPartitions(
                lambda rows: Profile._summarize_partition(
                    rows,
                    categorical_limit,
                )
            )
        )
        unique_records = partition_records.reduceByKey(
            lambda left, right: Profile._merge_records(
                left,
                right,
                categorical_limit,
            )
        )
        aggregated_records = (
            unique_records
            .map(Profile._aggregate_document_record)
            .reduceByKey(
                lambda left, right: Profile._merge_records(
                    left,
                    right,
                    categorical_limit,
                )
            )
        )

        fields: dict[str, dict[str, Any]] = {}
        scopes: dict[str, int] = {}
        document_counts: dict[str, int] = {}
        for (record_type, path), summary in aggregated_records.collect():
            if record_type == "field":
                fields[path] = summary
            elif record_type == "scope":
                scopes[path] = summary
            else:
                document_counts[path] = summary

        for path, summary in fields.items():
            summary["document_count"] = document_counts.get(path, 0)

        catalog: dict[str, ProfileEntry] = {}
        hierarchy_projected_percentages: dict[str, float] = {}
        for path in sorted(fields, key=len):
            entry = self._to_profile_entry(
                path,
                fields[path],
                scopes,
                hierarchy_projected_percentages,
                categorical_limit,
            )
            catalog[path] = entry
            hierarchy_projected_percentages[path] = entry["presence"][
                "hierarchy_projected_percentage"
            ]
        return {"catalog": catalog}
