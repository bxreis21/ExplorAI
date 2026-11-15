"""Run the Spark flattening service with the mock JSON input."""

from __future__ import annotations

from pathlib import Path
import sys

from pyspark.sql import SparkSession

SERVICE_DIRECTORY = Path(__file__).parents[2]
sys.path.insert(0, str(SERVICE_DIRECTORY))

from main_spark.model import FlattenInput
from main_spark.repository import ParquetRepository
from main_spark.service import Flatten


INPUT_ROOT_DIRECTORY = SERVICE_DIRECTORY / "test" / "mock" / "input"
OUTPUT_DIRECTORY = SERVICE_DIRECTORY / "test_spark" / "mock" / "output"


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
        .appName("ExplorAI Flattening Spark Debug")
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
    """Flatten mock input with Spark and persist the resulting tables."""
    input_directory = select_input_directory(INPUT_ROOT_DIRECTORY)
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        documents = (
            spark.read
            .option("multiLine", True)
            .json(str(input_directory))
        )
        output = Flatten(FlattenInput(documents=documents)).result
        OUTPUT_DIRECTORY.mkdir(parents=True, exist_ok=True)
        ParquetRepository(OUTPUT_DIRECTORY).save(output, input_directory.name)
        print(
            f"Saved {len(output.tables) + 1} tables and catalog to "
            f"{OUTPUT_DIRECTORY / input_directory.name}"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
