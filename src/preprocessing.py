"""
Data Preprocessing Module — cleans the UCI Online Retail dataset.
Records removal counts for every cleaning step.
"""
import logging
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from src.config import (
    CLEAN_DATASET_PATH, INTERACTIONS_PATH,
    JAVA_HOME, SPARK_HOME, LOGS_DIR,
    FEATURE_START, FEATURE_END, TARGET_START, TARGET_END
)

os.environ.setdefault("JAVA_HOME",  JAVA_HOME)
os.environ.setdefault("SPARK_HOME", SPARK_HOME)

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType
from pyspark.ml.feature import StringIndexer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(str(LOGS_DIR / "preprocessing.log"), mode="a"),
    ]
)
log = logging.getLogger("preprocessing")


def clean_dataset(sdf: DataFrame) -> tuple[DataFrame, dict]:
    """
    Clean the raw dataset with full audit trail.
    Returns cleaned DataFrame and dict of removal counts per step.
    """
    removals = {}
    n0 = sdf.count()
    log.info("Starting cleaning. Initial row count: %d", n0)

    # Step 1: Remove rows with null CustomerID
    sdf1 = sdf.filter(F.col("CustomerID").isNotNull())
    n1 = sdf1.count()
    removals["missing_CustomerID"] = n0 - n1
    log.info("Step 1 (remove null CustomerID): removed %d rows, %d remain.", n0 - n1, n1)

    # Step 2: Remove cancelled invoices (InvoiceNo starts with 'C')
    sdf2 = sdf1.filter(~F.col("InvoiceNo").cast("string").startswith("C"))
    n2 = sdf2.count()
    removals["cancelled_invoices"] = n1 - n2
    log.info("Step 2 (remove cancelled): removed %d rows, %d remain.", n1 - n2, n2)

    # Step 3: Remove negative or zero quantities
    sdf3 = sdf2.filter(F.col("Quantity") > 0)
    n3 = sdf3.count()
    removals["non_positive_quantity"] = n2 - n3
    log.info("Step 3 (remove qty<=0): removed %d rows, %d remain.", n2 - n3, n3)

    # Step 4: Remove zero or negative unit prices
    sdf4 = sdf3.filter(F.col("UnitPrice") > 0)
    n4 = sdf4.count()
    removals["non_positive_price"] = n3 - n4
    log.info("Step 4 (remove price<=0): removed %d rows, %d remain.", n3 - n4, n4)

    # Step 5: Remove null StockCode/Description
    sdf5 = sdf4.filter(
        F.col("StockCode").isNotNull() & F.col("Description").isNotNull()
    )
    n5 = sdf5.count()
    removals["null_stock_desc"] = n4 - n5
    log.info("Step 5 (remove null stock/desc): removed %d rows, %d remain.", n4 - n5, n5)

    # Step 6: Remove duplicate rows
    sdf6 = sdf5.dropDuplicates()
    n6 = sdf6.count()
    removals["duplicates"] = n5 - n6
    log.info("Step 6 (remove duplicates): removed %d rows, %d remain.", n5 - n6, n6)

    # Step 7: Cast types properly
    sdf7 = (
        sdf6
        .withColumn("CustomerID",  F.col("CustomerID").cast("long"))
        .withColumn("Quantity",    F.col("Quantity").cast("integer"))
        .withColumn("UnitPrice",   F.col("UnitPrice").cast("double"))
        .withColumn("InvoiceDate", F.to_timestamp(F.col("InvoiceDate")))
        .withColumn("Revenue",     F.col("Quantity") * F.col("UnitPrice"))
    )

    # Step 8: Add integer IDs for ML (ALS requires integer/long)
    # Map CustomerID (long) → customer_idx
    cust_ids = sdf7.select("CustomerID").distinct()
    cust_ids = cust_ids.withColumn(
        "customer_idx",
        F.dense_rank().over(
            __import__("pyspark.sql.window", fromlist=["Window"]).Window.orderBy("CustomerID")
        ).cast(IntegerType())
    )
    sdf8 = sdf7.join(cust_ids, "CustomerID", "left")

    prod_ids = sdf8.select("StockCode").distinct()
    prod_ids = prod_ids.withColumn(
        "product_idx",
        F.dense_rank().over(
            __import__("pyspark.sql.window", fromlist=["Window"]).Window.orderBy("StockCode")
        ).cast(IntegerType())
    )
    sdf9 = sdf8.join(prod_ids, "StockCode", "left")

    removals["total_removed"] = n0 - n6
    removals["final_count"]   = n6
    removals["initial_count"] = n0

    log.info("Cleaning complete. Total removed: %d / %d. Final: %d rows.",
             removals["total_removed"], n0, n6)
    return sdf9, removals


def build_interactions(sdf: DataFrame) -> DataFrame:
    """
    Build customer-product interaction matrix (for ALS).
    interaction_count = number of times customer bought product.
    """
    interactions = (
        sdf
        .groupBy("customer_idx", "product_idx", "CustomerID", "StockCode", "Description")
        .agg(
            F.sum("Quantity").alias("total_quantity"),
            F.count("InvoiceNo").alias("interaction_count"),
            F.sum("Revenue").alias("total_revenue"),
        )
    )
    log.info("Built interaction matrix: %d rows.", interactions.count())
    return interactions


def save_processed(sdf: DataFrame, path: Path = CLEAN_DATASET_PATH) -> None:
    """Save cleaned DataFrame as Parquet."""
    path.parent.mkdir(parents=True, exist_ok=True)
    sdf.write.mode("overwrite").parquet(str(path))
    log.info("Saved cleaned dataset to %s.", path)


def save_interactions(interactions: DataFrame, path: Path = INTERACTIONS_PATH) -> None:
    """Save interaction matrix as Parquet."""
    path.parent.mkdir(parents=True, exist_ok=True)
    interactions.write.mode("overwrite").parquet(str(path))
    log.info("Saved interactions to %s.", path)


def run_preprocessing(sdf: DataFrame) -> tuple[DataFrame, DataFrame, dict]:
    """Full preprocessing pipeline."""
    log.info("=" * 60)
    log.info("Starting Preprocessing")
    log.info("=" * 60)
    cleaned, removals = clean_dataset(sdf)
    interactions = build_interactions(cleaned)
    save_processed(cleaned)
    save_interactions(interactions)
    return cleaned, interactions, removals


if __name__ == "__main__":
    from src.data_ingestion import create_spark_session, load_raw_dataset, download_dataset
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    path = download_dataset()
    sdf, _ = load_raw_dataset(spark, path)
    cleaned, interactions, removals = run_preprocessing(sdf)
    print("\n=== PREPROCESSING SUMMARY ===")
    for k, v in removals.items():
        print(f"  {k}: {v}")
    spark.stop()
