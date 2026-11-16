"""
Purchase Prediction Module — Binary Classification Pipeline.
Predicts whether a customer will purchase in December 2011 using:
  1. Logistic Regression
  2. Random Forest
  3. Gradient Boosted Trees
Compares all models on AUC-ROC, Accuracy, Precision, Recall, and F1.
"""
import logging
import os
import sys
import time
from pathlib import Path
import pandas as pd

sys.path.insert(0, str(Path(__file__).parent.parent))
from src.config import (
    FEATURES_PATH, OUTPUT_PRED, OUTPUT_EVAL, MODELS_DIR,
    JAVA_HOME, SPARK_HOME, LOGS_DIR, RANDOM_SEED,
    CLASS_MAX_ITER, CLASS_MAX_DEPTH, CLASS_NUM_TREES
)

os.environ.setdefault("JAVA_HOME",  JAVA_HOME)
os.environ.setdefault("SPARK_HOME", SPARK_HOME)

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier, GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(str(LOGS_DIR / "prediction.log"), mode="a"),
    ]
)
log = logging.getLogger("purchase_prediction")


def evaluate_model(predictions: DataFrame, model_name: str) -> dict:
    """Evaluate predictions using ROC, PR, Accuracy, Precision, Recall, F1."""
    roc_eval = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC")
    pr_eval  = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR")
    
    acc_eval = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction", metricName="accuracy")
    prec_eval = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction", metricName="weightedPrecision")
    rec_eval = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction", metricName="weightedRecall")
    f1_eval  = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction", metricName="f1")

    auc_roc = roc_eval.evaluate(predictions)
    auc_pr  = pr_eval.evaluate(predictions)
    acc     = acc_eval.evaluate(predictions)
    prec    = prec_eval.evaluate(predictions)
    rec     = rec_eval.evaluate(predictions)
    f1      = f1_eval.evaluate(predictions)

    log.info("[%s] AUC-ROC: %.4f | AUC-PR: %.4f | Accuracy: %.4f | Precision: %.4f | Recall: %.4f | F1: %.4f",
             model_name, auc_roc, auc_pr, acc, prec, rec, f1)

    return {
        "model": model_name,
        "auc_roc": round(auc_roc, 4),
        "auc_pr": round(auc_pr, 4),
        "accuracy": round(acc, 4),
        "precision": round(prec, 4),
        "recall": round(rec, 4),
        "f1": round(f1, 4),
    }


def train_and_evaluate_all(features_df: DataFrame):
    """
    Train LR, RF, and GBT on train split, evaluate on test split.
    Returns (best_model, best_name, comparison_metrics_df, test_predictions).
    """
    # Clean nulls in features / label
    clean_data = features_df.select("CustomerID", "customer_idx", "features", "label").dropna()

    train_data, test_data = clean_data.randomSplit([0.8, 0.2], seed=RANDOM_SEED)
    log.info("Classification split — Train: %d, Test: %d", train_data.count(), test_data.count())

    models = {
        "Logistic Regression": LogisticRegression(
            featuresCol="features",
            labelCol="label",
            maxIter=CLASS_MAX_ITER,
            regParam=0.1
        ),
        "Random Forest": RandomForestClassifier(
            featuresCol="features",
            labelCol="label",
            numTrees=CLASS_NUM_TREES,
            maxDepth=CLASS_MAX_DEPTH,
            seed=RANDOM_SEED
        ),
        "Gradient-Boosted Trees": GBTClassifier(
            featuresCol="features",
            labelCol="label",
            maxIter=CLASS_MAX_ITER,
            maxDepth=CLASS_MAX_DEPTH,
            seed=RANDOM_SEED
        )
    }

    results = []
    trained_models = {}
    test_preds = {}

    for name, clf in models.items():
        log.info("Training %s...", name)
        start = time.time()
        fit_model = clf.fit(train_data)
        elapsed = time.time() - start
        log.info("%s trained in %.2f seconds.", name, elapsed)

        preds = fit_model.transform(test_data)
        metrics = evaluate_model(preds, name)
        metrics["train_time_sec"] = round(elapsed, 2)
        results.append(metrics)
        trained_models[name] = fit_model
        test_preds[name] = preds

    metrics_df = pd.DataFrame(results).sort_values("auc_roc", ascending=False)
    best_name = metrics_df.iloc[0]["model"]
    best_model = trained_models[best_name]
    best_predictions = test_preds[best_name]

    log.info("Best model selected: %s with AUC-ROC = %.4f",
             best_name, metrics_df.iloc[0]["auc_roc"])

    return best_model, best_name, metrics_df, best_predictions


def save_prediction_results(best_model, best_name: str, metrics_df: pd.DataFrame, predictions: DataFrame):
    """Save model, test predictions, and evaluation metrics."""
    OUTPUT_PRED.mkdir(parents=True, exist_ok=True)
    OUTPUT_EVAL.mkdir(parents=True, exist_ok=True)
    MODELS_DIR.mkdir(parents=True, exist_ok=True)

    # Save best model
    model_path = str(MODELS_DIR / "purchase_prediction_best_model")
    try:
        best_model.write().overwrite().save(model_path)
        log.info("Saved best model (%s) to %s", best_name, model_path)
    except Exception as e:
        log.warning("Could not save best model: %s", e)

    # Save test predictions
    save_cols = ["CustomerID", "customer_idx", "label", "prediction", "probability"]
    avail_cols = [c for c in save_cols if c in predictions.columns]
    pred_path = str(OUTPUT_PRED / "test_predictions.parquet")
    predictions.select(avail_cols).write.mode("overwrite").parquet(pred_path)
    log.info("Saved test predictions to %s", pred_path)

    # Save metrics CSV
    metrics_csv = OUTPUT_EVAL / "classification_metrics.csv"
    metrics_df.to_csv(metrics_csv, index=False)
    log.info("Saved classification metrics to %s", metrics_csv)


def run_purchase_prediction(spark: SparkSession, features_df: DataFrame = None):
    """Full purchase prediction pipeline."""
    log.info("=" * 60)
    log.info("Starting Purchase Prediction Pipeline")
    log.info("=" * 60)

    if features_df is None:
        if not FEATURES_PATH.exists():
            raise FileNotFoundError(f"Features not found at {FEATURES_PATH}")
        features_df = spark.read.parquet(str(FEATURES_PATH))

    best_model, best_name, metrics_df, preds = train_and_evaluate_all(features_df)
    save_prediction_results(best_model, best_name, metrics_df, preds)

    log.info("Purchase prediction completed successfully.")
    return best_model, best_name, metrics_df, preds


if __name__ == "__main__":
    from src.data_ingestion import create_spark_session
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    best_model, best_name, metrics_df, preds = run_purchase_prediction(spark)
    print("\n=== CLASSIFICATION MODEL COMPARISON ===")
    print(metrics_df.to_string(index=False))
    spark.stop()
