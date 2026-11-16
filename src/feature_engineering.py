"""
Feature Engineering — builds RFM features and temporal train/test split.
"""
import logging
import os
import sys
from pathlib import Path
from datetime import datetime

sys.path.insert(0, str(Path(__file__).parent.parent))
from src.config import (
    CLEAN_DATASET_PATH, FEATURES_PATH,
    JAVA_HOME, SPARK_HOME, LOGS_DIR,
    FEATURE_START, FEATURE_END, TARGET_START, TARGET_END, RANDOM_SEED
)

os.environ.setdefault("JAVA_HOME",  JAVA_HOME)
os.environ.setdefault("SPARK_HOME", SPARK_HOME)

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml import Pipeline

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(str(LOGS_DIR / "features.log"), mode="a"),
    ]
)
log = logging.getLogger("feature_engineering")

SNAPSHOT_DATE = "2011-12-10"  # Reference date for Recency


def build_rfm_features(sdf: DataFrame) -> DataFrame:
    """
    Build RFM (Recency, Frequency, Monetary) + extended features per customer.
    Uses only FEATURE_START to FEATURE_END window to avoid temporal leakage.
    """
    snapshot = F.to_timestamp(F.lit(SNAPSHOT_DATE))
    feat_start = F.to_timestamp(F.lit(FEATURE_START))
    feat_end   = F.to_timestamp(F.lit(FEATURE_END + " 23:59:59"))

    feature_df = sdf.filter(
        (F.col("InvoiceDate") >= feat_start) & (F.col("InvoiceDate") <= feat_end)
    )
    log.info("Feature window rows: %d", feature_df.count())

    rfm = (
        feature_df
        .groupBy("CustomerID", "customer_idx")
        .agg(
            F.datediff(snapshot, F.max("InvoiceDate")).alias("recency_days"),
            F.countDistinct("InvoiceNo").alias("frequency"),
            F.sum("Revenue").alias("monetary"),
            F.mean("Revenue").alias("avg_order_value"),
            F.countDistinct("StockCode").alias("unique_products"),
            F.sum("Quantity").alias("total_quantity"),
            F.countDistinct("InvoiceDate").alias("active_days"),
        )
    )
    log.info("RFM built for %d customers.", rfm.count())
    return rfm


def build_purchase_labels(sdf: DataFrame, rfm: DataFrame) -> DataFrame:
    """
    Build binary purchase label: did customer buy in December 2011?
    Join with RFM features to create the full training dataset.
    """
    target_start = F.to_timestamp(F.lit(TARGET_START))
    target_end   = F.to_timestamp(F.lit(TARGET_END + " 23:59:59"))

    dec_buyers = (
        sdf
        .filter(
            (F.col("InvoiceDate") >= target_start) & (F.col("InvoiceDate") <= target_end)
        )
        .select("CustomerID")
        .distinct()
        .withColumn("label", F.lit(1))
    )
    log.info("December buyers: %d", dec_buyers.count())

    # All customers in feature window
    all_cust = rfm.select("CustomerID", "customer_idx")

    # Left join — customers not in dec_buyers get label=0
    labeled = (
        all_cust
        .join(dec_buyers, "CustomerID", "left")
        .fillna({"label": 0})
    )
    pos = labeled.filter(F.col("label") == 1).count()
    neg = labeled.filter(F.col("label") == 0).count()
    log.info("Label distribution — positive (1): %d, negative (0): %d", pos, neg)

    # Join with RFM features
    full = labeled.join(rfm, ["CustomerID", "customer_idx"], "left")
    return full


def vectorize_features(df: DataFrame, feature_cols: list) -> DataFrame:
    """Assemble and scale feature vector."""
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="raw_features", handleInvalid="skip")
    scaler    = StandardScaler(inputCol="raw_features", outputCol="features",
                                withMean=True, withStd=True)
    pipeline  = Pipeline(stages=[assembler, scaler])
    model     = pipeline.fit(df)
    return model.transform(df), model


def run_feature_engineering(sdf: DataFrame) -> tuple:
    """Full feature engineering pipeline."""
    log.info("=" * 60)
    log.info("Starting Feature Engineering")
    log.info("=" * 60)

    rfm = build_rfm_features(sdf)
    labeled = build_purchase_labels(sdf, rfm)

    feature_cols = [
        "recency_days", "frequency", "monetary",
        "avg_order_value", "unique_products", "total_quantity", "active_days"
    ]
    labeled_clean = labeled.dropna(subset=feature_cols)
    featured, pipeline_model = vectorize_features(labeled_clean, feature_cols)

    featured.write.mode("overwrite").parquet(str(FEATURES_PATH))
    log.info("Features saved to %s. Total: %d rows.", FEATURES_PATH, featured.count())

    return featured, rfm, pipeline_model


if __name__ == "__main__":
    from data_ingestion import create_spark_session, load_raw_dataset, download_dataset
    from preprocessing import run_preprocessing
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    path = download_dataset()
    sdf, _ = load_raw_dataset(spark, path)
    cleaned, interactions, _ = run_preprocessing(sdf)
    featured, rfm, model = run_feature_engineering(cleaned)
    print(f"Features built for {featured.count()} customers.")
    spark.stop()
