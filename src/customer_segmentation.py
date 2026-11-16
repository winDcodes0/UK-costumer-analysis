"""
Customer Segmentation Module — KMeans Clustering on RFM features.
Segments customers into behavioral personas and generates cluster profiles.
"""
import logging
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from src.config import (
    FEATURES_PATH, OUTPUT_SEG, OUTPUT_EVAL, MODELS_DIR,
    JAVA_HOME, SPARK_HOME, LOGS_DIR, RANDOM_SEED,
    KMEANS_K, KMEANS_MAX_ITER
)

os.environ.setdefault("JAVA_HOME",  JAVA_HOME)
os.environ.setdefault("SPARK_HOME", SPARK_HOME)

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(str(LOGS_DIR / "segmentation.log"), mode="a"),
    ]
)
log = logging.getLogger("customer_segmentation")


def train_kmeans(features_df: DataFrame, k: int = KMEANS_K):
    """
    Train KMeans on scaled RFM feature vector.
    Returns (model, clustered_df, silhouette_score).
    """
    log.info("Training KMeans with k=%d, maxIter=%d...", k, KMEANS_MAX_ITER)
    kmeans = KMeans(
        k=k,
        maxIter=KMEANS_MAX_ITER,
        seed=RANDOM_SEED,
        featuresCol="features",
        predictionCol="cluster"
    )

    start = time.time()
    model = kmeans.fit(features_df)
    fit_time = time.time() - start
    log.info("KMeans model trained in %.2f seconds.", fit_time)

    clustered = model.transform(features_df)

    evaluator = ClusteringEvaluator(
        predictionCol="cluster",
        featuresCol="features",
        metricName="silhouette",
        distanceMeasure="squaredEuclidean"
    )
    silhouette = evaluator.evaluate(clustered)
    log.info("Silhouette with squared Euclidean distance: %.4f", silhouette)

    return model, clustered, silhouette


def profile_clusters(clustered_df: DataFrame) -> DataFrame:
    """
    Generate aggregate statistics per cluster for persona identification.
    """
    profile = (
        clustered_df
        .groupBy("cluster")
        .agg(
            F.count("CustomerID").alias("customer_count"),
            F.round(F.mean("recency_days"), 1).alias("avg_recency"),
            F.round(F.mean("frequency"), 1).alias("avg_frequency"),
            F.round(F.mean("monetary"), 2).alias("avg_monetary"),
            F.round(F.mean("avg_order_value"), 2).alias("avg_order_value"),
            F.round(F.mean("unique_products"), 1).alias("avg_unique_products"),
            F.round(F.mean("active_days"), 1).alias("avg_active_days"),
        )
        .orderBy("cluster")
    )
    return profile


def map_segment_names(clustered_df: DataFrame, profile_df: DataFrame) -> DataFrame:
    """
    Map clusters to meaningful human personas based on RFM profile.
    """
    pdf = profile_df.toPandas()
    
    # Sort by monetary / frequency to define persona logic
    personas = {}
    for _, row in pdf.iterrows():
        c = int(row["cluster"])
        r = row["avg_recency"]
        f = row["avg_frequency"]
        m = row["avg_monetary"]

        if m >= pdf["avg_monetary"].quantile(0.8) or f >= pdf["avg_frequency"].quantile(0.8):
            personas[c] = "VIP / Champions"
        elif r <= pdf["avg_recency"].quantile(0.35) and m >= pdf["avg_monetary"].median():
            personas[c] = "Loyal Customers"
        elif r <= pdf["avg_recency"].median() and f <= pdf["avg_frequency"].median():
            personas[c] = "Recent / Promising"
        elif r > pdf["avg_recency"].quantile(0.65) and m >= pdf["avg_monetary"].median():
            personas[c] = "At Risk High-Value"
        else:
            personas[c] = "Hibernating / Inactive"

    # Map persona in PySpark DataFrame
    mapping_expr = F.create_map([F.lit(x) for i in personas.items() for x in i])
    labeled_clusters = clustered_df.withColumn("segment_name", mapping_expr[F.col("cluster")])
    return labeled_clusters, personas


def save_segmentation_results(model, labeled_df: DataFrame, profile_df: DataFrame, silhouette: float, personas: dict):
    """Save segmentation models, cluster assignments, profiles, and metrics."""
    OUTPUT_SEG.mkdir(parents=True, exist_ok=True)
    OUTPUT_EVAL.mkdir(parents=True, exist_ok=True)
    MODELS_DIR.mkdir(parents=True, exist_ok=True)

    # Save model
    model_path = str(MODELS_DIR / "kmeans_model")
    try:
        model.write().overwrite().save(model_path)
        log.info("Saved KMeans model to %s", model_path)
    except Exception as e:
        log.warning("Could not save Spark KMeans model: %s", e)

    # Save assigned clusters (dropping vector columns for easy reading/reporting)
    save_cols = [
        "CustomerID", "customer_idx", "cluster", "segment_name",
        "recency_days", "frequency", "monetary", "avg_order_value",
        "unique_products", "total_quantity", "active_days", "label"
    ]
    save_df = labeled_df.select([c for c in save_cols if c in labeled_df.columns])
    clusters_path = str(OUTPUT_SEG / "customer_clusters.parquet")
    save_df.write.mode("overwrite").parquet(clusters_path)
    log.info("Saved clustered customers to %s", clusters_path)

    # Save cluster profile CSV
    prof_pandas = profile_df.toPandas()
    prof_pandas["segment_name"] = prof_pandas["cluster"].map(personas)
    profile_csv = OUTPUT_SEG / "cluster_profiles.csv"
    prof_pandas.to_csv(profile_csv, index=False)
    log.info("Saved cluster profiles to %s", profile_csv)

    # Save metrics
    import pandas as pd
    metrics_df = pd.DataFrame([{
        "model": "KMeans Clustering",
        "k": KMEANS_K,
        "max_iter": KMEANS_MAX_ITER,
        "silhouette_score": silhouette
    }])
    metrics_csv = OUTPUT_EVAL / "segmentation_metrics.csv"
    metrics_df.to_csv(metrics_csv, index=False)
    log.info("Saved segmentation metrics to %s", metrics_csv)


def run_customer_segmentation(spark: SparkSession, features_df: DataFrame = None):
    """Full customer segmentation pipeline."""
    log.info("=" * 60)
    log.info("Starting Customer Segmentation Pipeline (KMeans)")
    log.info("=" * 60)

    if features_df is None:
        if not FEATURES_PATH.exists():
            raise FileNotFoundError(f"Features not found at {FEATURES_PATH}")
        features_df = spark.read.parquet(str(FEATURES_PATH))

    model, clustered, silhouette = train_kmeans(features_df, k=KMEANS_K)
    profile = profile_clusters(clustered)
    labeled, personas = map_segment_names(clustered, profile)
    save_segmentation_results(model, labeled, profile, silhouette, personas)

    log.info("Customer segmentation completed successfully.")
    return model, labeled, profile, silhouette


if __name__ == "__main__":
    from src.data_ingestion import create_spark_session
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    model, labeled, profile, silhouette = run_customer_segmentation(spark)
    print("\n=== SEGMENTATION SUMMARY ===")
    print(f"Silhouette Score: {silhouette:.4f}")
    profile.show(truncate=False)
    spark.stop()
