"""
Data Ingestion Module — downloads and loads the UCI Online Retail dataset.
"""
import logging
import os
import sys
import time
import urllib.request
from pathlib import Path

# Allow running directly
sys.path.insert(0, str(Path(__file__).parent.parent))
from src.config import (
    RAW_DATASET_PATH, JAVA_HOME, SPARK_HOME,
    SPARK_APP_NAME, SPARK_DRIVER_MEM, JAVA_OPTS,
    UCI_DATASET_URL, LOGS_DIR
)

os.environ.setdefault("JAVA_HOME",  JAVA_HOME)
os.environ.setdefault("SPARK_HOME", SPARK_HOME)

from pyspark.sql import SparkSession

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(str(LOGS_DIR / "ingestion.log"), mode="a"),
    ]
)
log = logging.getLogger("data_ingestion")


def download_dataset(dest: Path = RAW_DATASET_PATH, force: bool = False) -> Path:
    """Download the UCI Online Retail dataset if not already present."""
    if dest.exists() and not force:
        log.info("Dataset already exists at %s — skipping download.", dest)
        return dest

    dest.parent.mkdir(parents=True, exist_ok=True)
    log.info("Downloading UCI Online Retail dataset to %s …", dest)

    urls = [UCI_DATASET_URL]
    for url in urls:
        try:
            log.info("Trying URL: %s", url)
            start = time.time()
            urllib.request.urlretrieve(url, str(dest))
            elapsed = time.time() - start
            size_mb = dest.stat().st_size / 1_048_576
            log.info("Downloaded %.2f MB in %.1f seconds.", size_mb, elapsed)
            return dest
        except Exception as exc:
            log.warning("URL failed: %s — %s", url, exc)
            if dest.exists():
                dest.unlink()

    raise RuntimeError(
        "All download URLs failed. Please manually download the UCI Online Retail "
        "dataset from https://archive.ics.uci.edu/dataset/352/online+retail "
        "and place it at: " + str(dest)
    )


def create_spark_session(app_name: str = SPARK_APP_NAME, master: str = "local[*]") -> SparkSession:
    """Create a configured SparkSession for data loading."""
    return (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.driver.memory", SPARK_DRIVER_MEM)
        .config("spark.driver.extraJavaOptions", JAVA_OPTS)
        .config("spark.executor.extraJavaOptions", JAVA_OPTS)
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def load_raw_dataset(spark: SparkSession, path: Path = RAW_DATASET_PATH):
    """Load the raw Excel dataset using pandas → Spark."""
    log.info("Loading dataset from %s …", path)
    try:
        import pandas as pd
        pdf = pd.read_excel(str(path), engine="openpyxl")
    except Exception as exc:
        log.error("Failed to read Excel file: %s", exc)
        raise

    log.info("Pandas loaded %d rows × %d columns.", len(pdf), len(pdf.columns))
    log.info("Columns: %s", list(pdf.columns))

    # Convert to Spark DataFrame
    sdf = spark.createDataFrame(pdf)
    log.info("Spark schema:")
    sdf.printSchema()

    total = sdf.count()
    log.info("Total raw records: %d", total)
    return sdf, total


def inspect_dataset(sdf) -> dict:
    """Inspect raw dataset for nulls and basic stats."""
    from pyspark.sql.functions import col, count, when, isnan

    log.info("Inspecting dataset for nulls …")
    null_counts = {}
    for c in sdf.columns:
        n = sdf.filter(col(c).isNull()).count()
        null_counts[c] = n
        if n > 0:
            log.warning("Column '%s' has %d nulls.", c, n)

    total = sdf.count()
    log.info("Dataset inspection complete. Total rows: %d", total)
    log.info("Null counts per column: %s", null_counts)

    return {"total_rows": total, "null_counts": null_counts, "columns": sdf.columns}


def run_ingestion(force_download: bool = False):
    """Full ingestion pipeline: download → load → inspect."""
    log.info("=" * 60)
    log.info("Starting Data Ingestion")
    log.info("=" * 60)

    # 1. Download
    path = download_dataset(force=force_download)

    # 2. Spark session
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # 3. Load
    sdf, total = load_raw_dataset(spark, path)

    # 4. Inspect
    stats = inspect_dataset(sdf)

    log.info("Ingestion complete. %d rows loaded.", total)
    return spark, sdf, stats


if __name__ == "__main__":
    spark, sdf, stats = run_ingestion()
    print("\n=== INGESTION SUMMARY ===")
    print(f"Total rows: {stats['total_rows']}")
    print("Null counts:", stats["null_counts"])
    spark.stop()
