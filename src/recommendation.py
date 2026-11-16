"""
Recommendation Module — Collaborative Filtering with Spark MLlib ALS.
Builds implicit-feedback product recommendations for customers.
"""
import logging
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from src.config import (
    INTERACTIONS_PATH, OUTPUT_RECS, OUTPUT_EVAL, MODELS_DIR,
    JAVA_HOME, SPARK_HOME, LOGS_DIR, RANDOM_SEED,
    ALS_MAX_ITER, ALS_RANK, ALS_REG_PARAM, ALS_ALPHA, ALS_TOP_N
)

os.environ.setdefault("JAVA_HOME",  JAVA_HOME)
os.environ.setdefault("SPARK_HOME", SPARK_HOME)

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.ml.recommendation import ALS
from pyspark.ml.evaluation import RegressionEvaluator

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(str(LOGS_DIR / "recommendation.log"), mode="a"),
    ]
)
log = logging.getLogger("recommendation")


def train_als(interactions: DataFrame):
    """
    Train ALS model with implicit feedback.
    Returns (model, rmse, test_predictions).
    """
    log.info("Preparing data for ALS...")
    # Use interaction_count or total_quantity as rating
    data = (
        interactions
        .select(
            F.col("customer_idx").cast("integer"),
            F.col("product_idx").cast("integer"),
            F.col("interaction_count").cast("double").alias("rating")
        )
        .filter(F.col("customer_idx").isNotNull() & F.col("product_idx").isNotNull())
    )

    train_data, test_data = data.randomSplit([0.8, 0.2], seed=RANDOM_SEED)
    log.info("Train rows: %d, Test rows: %d", train_data.count(), test_data.count())

    als = ALS(
        maxIter=ALS_MAX_ITER,
        regParam=ALS_REG_PARAM,
        rank=ALS_RANK,
        alpha=ALS_ALPHA,
        userCol="customer_idx",
        itemCol="product_idx",
        ratingCol="rating",
        implicitPrefs=True,
        coldStartStrategy="drop",
        seed=RANDOM_SEED
    )

    start = time.time()
    log.info("Fitting ALS model (rank=%d, maxIter=%d, regParam=%.2f)...",
             ALS_RANK, ALS_MAX_ITER, ALS_REG_PARAM)
    model = als.fit(train_data)
    fit_time = time.time() - start
    log.info("Model fitted in %.2f seconds.", fit_time)

    # Evaluate on test set
    predictions = model.transform(test_data)
    evaluator = RegressionEvaluator(
        metricName="rmse",
        labelCol="rating",
        predictionCol="prediction"
    )
    rmse = evaluator.evaluate(predictions)
    log.info("ALS Model Test RMSE: %.4f", rmse)

    return model, rmse, predictions


def generate_recommendations(model, interactions: DataFrame, top_n: int = ALS_TOP_N):
    """
    Generate top-N recommendations for all customers.
    Join with product descriptions for human-readable output.
    """
    log.info("Generating top-%d recommendations for all users...", top_n)
    user_recs = model.recommendForAllUsers(top_n)

    # Explode recommendations: recommendations is array of structs (product_idx, rating)
    exploded = user_recs.select(
        F.col("customer_idx"),
        F.explode(F.col("recommendations")).alias("rec")
    ).select(
        F.col("customer_idx"),
        F.col("rec.product_idx").alias("product_idx"),
        F.col("rec.rating").alias("predicted_score")
    )

    # Lookup CustomerID and Product details from interactions
    cust_map = interactions.select("customer_idx", "CustomerID").distinct()
    prod_map = interactions.select("product_idx", "StockCode", "Description").distinct()

    enriched = (
        exploded
        .join(cust_map, on="customer_idx", how="left")
        .join(prod_map, on="product_idx", how="left")
        .select(
            "CustomerID", "customer_idx", "product_idx",
            "StockCode", "Description", "predicted_score"
        )
    )

    return enriched


def save_results(model, recommendations: DataFrame, rmse: float):
    """Save model artifacts, recommendations, and evaluation metrics."""
    OUTPUT_RECS.mkdir(parents=True, exist_ok=True)
    OUTPUT_EVAL.mkdir(parents=True, exist_ok=True)
    MODELS_DIR.mkdir(parents=True, exist_ok=True)

    # Save model
    model_path = str(MODELS_DIR / "als_model")
    try:
        model.write().overwrite().save(model_path)
        log.info("Saved ALS model to %s", model_path)
    except Exception as e:
        log.warning("Could not save Spark model directly: %s", e)

    # Save recommendations
    recs_path = str(OUTPUT_RECS / "top10_recommendations.parquet")
    recommendations.write.mode("overwrite").parquet(recs_path)
    log.info("Saved recommendations to %s", recs_path)

    # Save sample CSV
    sample_df = recommendations.limit(100).toPandas()
    sample_csv = OUTPUT_RECS / "sample_recommendations.csv"
    sample_df.to_csv(sample_csv, index=False)
    log.info("Saved sample recommendations to %s", sample_csv)

    # Save metrics
    import pandas as pd
    metrics_df = pd.DataFrame([{
        "model": "ALS Collaborative Filtering",
        "rank": ALS_RANK,
        "max_iter": ALS_MAX_ITER,
        "reg_param": ALS_REG_PARAM,
        "alpha": ALS_ALPHA,
        "rmse": rmse
    }])
    metrics_csv = OUTPUT_EVAL / "recommendation_metrics.csv"
    metrics_df.to_csv(metrics_csv, index=False)
    log.info("Saved recommendation metrics to %s", metrics_csv)


def run_recommendations(spark: SparkSession, interactions: DataFrame = None):
    """Full recommendation pipeline."""
    log.info("=" * 60)
    log.info("Starting Recommendation Pipeline (ALS)")
    log.info("=" * 60)

    if interactions is None:
        if not INTERACTIONS_PATH.exists():
            raise FileNotFoundError(f"Interactions not found at {INTERACTIONS_PATH}")
        interactions = spark.read.parquet(str(INTERACTIONS_PATH))

    model, rmse, _ = train_als(interactions)
    recs = generate_recommendations(model, interactions, top_n=ALS_TOP_N)
    save_results(model, recs, rmse)

    log.info("Recommendation pipeline completed successfully.")
    return model, recs, rmse


if __name__ == "__main__":
    from src.data_ingestion import create_spark_session
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    model, recs, rmse = run_recommendations(spark)
    print("\n=== RECOMMENDATION SUMMARY ===")
    print(f"RMSE: {rmse:.4f}")
    recs.show(10, truncate=False)
    spark.stop()
