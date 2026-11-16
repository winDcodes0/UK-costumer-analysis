"""
Master Pipeline Orchestrator — executes all stages end-to-end.
Stages:
  1. Data Ingestion (UCI Online Retail)
  2. Data Preprocessing & Cleaning (with audit trail)
  3. Feature Engineering (RFM + temporal split)
  4. Collaborative Filtering Recommendation (ALS)
  5. Customer Segmentation (KMeans)
  6. Purchase Prediction (Classification: LR, RF, GBT)
  7. Graph Preparation (Customer-Product bipartite edges for GraphX)
"""
import logging
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from src.config import (
    RAW_DATASET_PATH, CLEAN_DATASET_PATH, FEATURES_PATH, INTERACTIONS_PATH,
    GRAPHX_EDGES_PATH, GRAPHX_VERTICES_PATH, OUTPUT_GRAPHX,
    JAVA_HOME, SPARK_HOME, LOGS_DIR, LOG_FILE
)

os.environ.setdefault("JAVA_HOME",  JAVA_HOME)
os.environ.setdefault("SPARK_HOME", SPARK_HOME)

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.data_ingestion import create_spark_session, download_dataset, load_raw_dataset, inspect_dataset
from src.preprocessing import run_preprocessing
from src.feature_engineering import run_feature_engineering
from src.recommendation import run_recommendations
from src.customer_segmentation import run_customer_segmentation
from src.purchase_prediction import run_purchase_prediction

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(str(LOG_FILE), mode="a"),
    ]
)
log = logging.getLogger("orchestrator")


def prepare_graphx_data(interactions, cleaned_df):
    """
    Prepare bipartite customer-product graph data:
    - Vertices: Customer vertices (positive ID) & Product vertices (offset ID)
    - Edges: src (customer), dst (product), weight (interaction count)
    Exports to CSV for Spark GraphX processing.
    """
    log.info("Preparing GraphX data...")
    OUTPUT_GRAPHX.mkdir(parents=True, exist_ok=True)

    # Offset product vertex IDs so customer IDs and product IDs don't collide
    # Product IDs get an offset: 1_000_000 + product_idx
    PRODUCT_OFFSET = 1000000

    # Edges: customer_idx -> product_idx + offset
    edges = (
        interactions
        .select(
            F.col("customer_idx").alias("src"),
            (F.col("product_idx") + F.lit(PRODUCT_OFFSET)).alias("dst"),
            F.col("interaction_count").alias("weight"),
            F.col("total_quantity").alias("quantity"),
            F.col("total_revenue").alias("revenue")
        )
        .filter(F.col("src").isNotNull() & F.col("dst").isNotNull())
    )

    # Vertices
    cust_vertices = (
        interactions
        .select(
            F.col("customer_idx").alias("id"),
            F.col("CustomerID").cast("string").alias("name"),
            F.lit("customer").alias("type")
        )
        .distinct()
    )

    prod_vertices = (
        interactions
        .select(
            (F.col("product_idx") + F.lit(PRODUCT_OFFSET)).alias("id"),
            F.col("Description").alias("name"),
            F.lit("product").alias("type")
        )
        .distinct()
    )

    all_vertices = cust_vertices.unionByName(prod_vertices)

    # Export to CSV (single file for ease of Scala GraphX reading)
    edges_pd = edges.toPandas()
    edges_pd.to_csv(str(GRAPHX_EDGES_PATH), index=False)
    log.info("Exported %d graph edges to %s", len(edges_pd), GRAPHX_EDGES_PATH)

    vertices_pd = all_vertices.toPandas()
    vertices_pd.to_csv(str(GRAPHX_VERTICES_PATH), index=False)
    log.info("Exported %d graph vertices to %s", len(vertices_pd), GRAPHX_VERTICES_PATH)


def run_full_pipeline(force_download: bool = False):
    """Run all pipeline stages sequentially."""
    start_time = time.time()
    log.info("=" * 80)
    log.info("STARTING INT315 E-COMMERCE BIG DATA PIPELINE")
    log.info("=" * 80)

    # 0. Initialize Spark
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        # 1. Ingestion
        log.info("\n>>> STAGE 1: Data Ingestion")
        raw_path = download_dataset(force=force_download)
        raw_df, total_raw = load_raw_dataset(spark, raw_path)
        log.info("Stage 1 complete: %d raw transactions loaded.", total_raw)

        # 2. Preprocessing
        log.info("\n>>> STAGE 2: Preprocessing & Cleaning")
        cleaned_df, interactions, removals = run_preprocessing(raw_df)
        log.info("Stage 2 complete: %d clean records, %d removed.",
                 removals["final_count"], removals["total_removed"])

        # 3. Feature Engineering
        log.info("\n>>> STAGE 3: Feature Engineering")
        features_df, rfm_df, _ = run_feature_engineering(cleaned_df)
        log.info("Stage 3 complete: Features generated for %d customers.", features_df.count())

        # 4. ALS Recommendations
        log.info("\n>>> STAGE 4: Collaborative Filtering (ALS)")
        als_model, recs, als_rmse = run_recommendations(spark, interactions)
        log.info("Stage 4 complete: ALS RMSE = %.4f", als_rmse)

        # 5. Customer Segmentation (KMeans)
        log.info("\n>>> STAGE 5: Customer Segmentation (KMeans)")
        km_model, clusters, profile, silhouette = run_customer_segmentation(spark, features_df)
        log.info("Stage 5 complete: KMeans Silhouette = %.4f", silhouette)

        # 6. Purchase Prediction (Classification)
        log.info("\n>>> STAGE 6: Purchase Prediction (Classification)")
        best_clf, best_name, clf_metrics, _ = run_purchase_prediction(spark, features_df)
        log.info("Stage 6 complete: Best model = %s (AUC = %.4f)",
                 best_name, clf_metrics.iloc[0]["auc_roc"])

        # 7. Graph Data Export
        log.info("\n>>> STAGE 7: GraphX Preparation")
        prepare_graphx_data(interactions, cleaned_df)
        log.info("Stage 7 complete: Graph edges & vertices saved.")

        total_time = time.time() - start_time
        log.info("=" * 80)
        log.info("ALL PIPELINE STAGES COMPLETED SUCCESSFULLY in %.2f minutes (%.1fs)",
                 total_time / 60, total_time)
        log.info("=" * 80)

    finally:
        spark.stop()
        log.info("SparkSession stopped.")


if __name__ == "__main__":
    run_full_pipeline()
