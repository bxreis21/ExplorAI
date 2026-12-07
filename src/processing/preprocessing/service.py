"""Normalize JSON files into JSON Lines for distributed profiling."""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterator, TextIO

import ijson

from .models import PreprocessInput, PreprocessOutput


class Preprocess:
    """Convert object, array, or multiline JSON inputs to JSON Lines."""

    def __init__(self, input_data: PreprocessInput) -> None:
        """Store the input and output paths."""
        self._input = input_data

    @staticmethod
    def _validate_document(value: Any, source: Path) -> dict[str, Any]:
        """Require each profiling input document to be a JSON object."""
        if not isinstance(value, dict):
            raise ValueError(
                f"Expected each JSON document in {source} to be an object"
            )
        return value

    @staticmethod
    def _iter_documents(source: Path) -> Iterator[dict[str, Any]]:
        """Stream JSON Lines, arrays, and consecutive JSON documents."""
        with source.open("rb") as stream:
            first_nonempty_line = next(
                (line for line in stream if line.strip()),
                b"",
            )
            stream.seek(0)

            try:
                first_value = json.loads(first_nonempty_line)
            except json.JSONDecodeError:
                first_value = None

            if isinstance(first_value, dict):
                for line_number, line in enumerate(stream, start=1):
                    if not line.strip():
                        continue
                    try:
                        value = json.loads(line)
                    except json.JSONDecodeError as error:
                        raise ValueError(
                            f"Invalid JSON Lines record in {source} "
                            f"at line {line_number}: {error.msg}"
                        ) from error
                    yield Preprocess._validate_document(value, source)
                return

            stream.seek(0)
            first_character = stream.read(1)
            while first_character and first_character.isspace():
                first_character = stream.read(1)
            stream.seek(0)

            if first_character == b"[":
                documents = ijson.items(stream, "item")
            else:
                documents = ijson.items(stream, "", multiple_values=True)
            for document in documents:
                yield Preprocess._validate_document(document, source)

    @staticmethod
    def _encode_json(value: Any) -> str:
        """Encode one JSON value while preserving arbitrary-precision numbers."""
        if value is None:
            return "null"
        if isinstance(value, bool):
            return "true" if value else "false"
        if isinstance(value, (int, float)):
            return json.dumps(value, allow_nan=False)
        if isinstance(value, Decimal):
            return str(value)
        if isinstance(value, str):
            return json.dumps(value, ensure_ascii=False)
        if isinstance(value, list):
            return f"[{','.join(Preprocess._encode_json(item) for item in value)}]"
        if isinstance(value, dict):
            return (
                "{"
                + ",".join(
                    f"{json.dumps(key, ensure_ascii=False)}:"
                    f"{Preprocess._encode_json(item)}"
                    for key, item in value.items()
                )
                + "}"
            )
        raise TypeError(f"Unsupported JSON value type: {type(value).__name__}")

    @staticmethod
    def _write_json_lines(
        documents: Iterator[dict[str, Any]],
        output: TextIO,
    ) -> None:
        """Write one compact JSON object followed by a newline per document."""
        for document in documents:
            output.write(Preprocess._encode_json(document))
            output.write("\n")

    @staticmethod
    def _source_files(input_path: Path, output_path: Path) -> list[Path]:
        """Find supported inputs without scanning generated output files."""
        if input_path.is_file():
            return [input_path]
        if not input_path.is_dir():
            raise FileNotFoundError(f"Input path does not exist: {input_path}")

        output_resolved = output_path.resolve()
        files = [
            path
            for path in input_path.rglob("*")
            if path.is_file()
            and path.suffix.lower() in {".json", ".jsonl"}
            and output_resolved not in path.resolve().parents
        ]
        return sorted(files)

    @staticmethod
    def _is_json_lines_candidate(source: Path) -> bool:
        """Check whether the first non-empty line is a JSON object."""
        with source.open("rb") as stream:
            first_nonempty_line = next(
                (line for line in stream if line.strip()),
                b"",
            )
        if not first_nonempty_line:
            return True
        try:
            first_value = json.loads(first_nonempty_line)
        except json.JSONDecodeError:
            return False
        return isinstance(first_value, dict)

    @property
    def result(self) -> PreprocessOutput:
        """Return the directory containing profiling-ready JSON Lines."""
        source = Path(self._input.input_path).resolve()
        destination = Path(self._input.output_path).resolve()
        files = self._source_files(source, destination)
        if not files:
            raise FileNotFoundError(f"No .json or .jsonl inputs found in {source}")
        if all(self._is_json_lines_candidate(path) for path in files):
            return PreprocessOutput(prepared_input_path=source)

        destination.mkdir(parents=True, exist_ok=True)
        for source_file in files:
            relative = (
                Path(source_file.name)
                if source.is_file()
                else source_file.relative_to(source)
            )
            output_file = destination / relative.with_suffix(".jsonl")
            if output_file == source_file:
                raise ValueError(
                    f"Output would overwrite input file: {source_file}"
                )
            output_file.parent.mkdir(parents=True, exist_ok=True)
            temporary_file = output_file.with_suffix(".jsonl.tmp")
            try:
                with temporary_file.open(
                    "w",
                    encoding="utf-8",
                    newline="\n",
                ) as output:
                    self._write_json_lines(
                        self._iter_documents(source_file),
                        output,
                    )
                temporary_file.replace(output_file)
            finally:
                if temporary_file.exists():
                    temporary_file.unlink()

        return PreprocessOutput(prepared_input_path=destination)
