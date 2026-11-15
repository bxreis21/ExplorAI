"""Run the flattening service with the mock JSON input."""

from __future__ import annotations

import json
from pathlib import Path
import sys
from typing import Any

SERVICE_DIRECTORY = Path(__file__).parents[2]
sys.path.insert(0, str(SERVICE_DIRECTORY))

from main.model import FlattenInput
from main.repository import ParquetRepository
from main.service import Flatten


INPUT_ROOT_DIRECTORY = SERVICE_DIRECTORY / "test" / "mock" / "input"
OUTPUT_DIRECTORY = SERVICE_DIRECTORY / "test" / "mock" / "output"


def select_input_directory(input_root_directory: Path) -> Path:
    """Ask the user to select one input scenario directory."""
    input_directories = sorted(
        directory
        for directory in input_root_directory.iterdir()
        if directory.is_dir()
    )
    if not input_directories:
        raise FileNotFoundError(
            f"No input scenario directories found in {input_root_directory}"
        )

    print("Available input scenarios:")
    for index, directory in enumerate(input_directories, start=1):
        print(f"{index}. {directory.name}")

    selected_index = input("Select an input scenario: ").strip()
    try:
        directory = input_directories[int(selected_index) - 1]
    except (ValueError, IndexError) as error:
        raise ValueError("Select one of the listed scenario numbers") from error
    return directory


def load_documents(input_directory: Path) -> list[dict[str, Any]]:
    """Load JSON objects from the input directory in filename order."""
    documents: list[dict[str, Any]] = []
    for input_file in sorted(input_directory.glob("*.json")):
        with input_file.open(encoding="utf-8") as file:
            document = json.load(file)
        if not isinstance(document, dict):
            raise TypeError(f"{input_file} must contain a JSON object")
        documents.append(document)
    return documents


def main() -> None:
    """Flatten mock input and persist the resulting tables."""
    input_directory = select_input_directory(INPUT_ROOT_DIRECTORY)
    documents = load_documents(input_directory)
    output = Flatten(FlattenInput(documents=documents)).result
    ParquetRepository(OUTPUT_DIRECTORY).save(output, input_directory.name)
    print(
        f"Saved {len(output.tables) + 1} tables and catalog to "
        f"{OUTPUT_DIRECTORY / input_directory.name}"
    )


if __name__ == "__main__":
    main()
