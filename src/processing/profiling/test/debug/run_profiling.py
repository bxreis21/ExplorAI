"""Run the Spark JSON profiling service with the mock input."""

from __future__ import annotations

import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

SERVICE_DIRECTORY = Path(__file__).parents[2]
SOURCE_DIRECTORY = SERVICE_DIRECTORY.parents[1]
sys.path.insert(0, str(SOURCE_DIRECTORY))
sys.path.insert(0, str(SERVICE_DIRECTORY))
existing_pythonpath = os.environ.get("PYTHONPATH")
os.environ["PYTHONPATH"] = os.pathsep.join(
    path
    for path in (str(SERVICE_DIRECTORY), existing_pythonpath)
    if path
)

from main.model import ProfileInput
from main.repository import JsonCatalogRepository
from main.service import Profile
from processing.preprocessing import Preprocess, PreprocessInput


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


def create_spark_session() -> SparkSession:
    """Create the local Spark session used by the debug runner."""
    return (
        SparkSession.builder
        .appName("ExplorAI Profiling Debug")
        .master("local[*]")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.log.level", "ERROR")
        .config(
            "spark.driver.extraJavaOptions",
            "--enable-native-access=ALL-UNNAMED "
            "--enable-final-field-mutation=ALL-UNNAMED",
        )
        .config(
            "spark.executor.extraJavaOptions",
            "--enable-native-access=ALL-UNNAMED "
            "--enable-final-field-mutation=ALL-UNNAMED",
        )
        .getOrCreate()
    )


def main() -> None:
    """Profile mock input with Spark and persist its catalog."""
    input_directory = select_input_directory(INPUT_ROOT_DIRECTORY)
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        with TemporaryDirectory(prefix="explorai-jsonl-") as input_path:
            prepared_input_path = Preprocess(
                PreprocessInput(
                    input_path=input_directory,
                    output_path=input_path,
                )
            ).result.prepared_input_path
            raw_documents = (
                spark.read
                .option("recursiveFileLookup", "true")
                .text(str(prepared_input_path))
            )
            output = Profile(
                ProfileInput(
                    raw_documents=raw_documents,
                )
            ).result
            OUTPUT_DIRECTORY.mkdir(parents=True, exist_ok=True)
            JsonCatalogRepository(spark, OUTPUT_DIRECTORY).save(
                output,
                input_directory.name,
            )
            print(
                f"Saved profile catalog to "
                f"{OUTPUT_DIRECTORY / input_directory.name}"
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
