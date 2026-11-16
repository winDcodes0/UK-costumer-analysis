"""
Central configuration for the INT315 E-Commerce Recommendation System.
All paths, Spark settings, and ML hyperparameters live here.
"""
import os
from pathlib import Path

# ─── Project Root ────────────────────────────────────────────────────────────
PROJECT_ROOT = Path(__file__).parent.parent.resolve()

# ─── Environment ─────────────────────────────────────────────────────────────
JAVA_HOME  = os.environ.get("JAVA_HOME",  "/usr/lib/jvm/java-21-openjdk-amd64")
SPARK_HOME = os.environ.get("SPARK_HOME", "/opt/spark")

# Set for child processes
os.environ.setdefault("JAVA_HOME",  JAVA_HOME)
os.environ.setdefault("SPARK_HOME", SPARK_HOME)

# ─── Paths ───────────────────────────────────────────────────────────────────
DATA_DIR        = PROJECT_ROOT / "data"
RAW_DIR         = DATA_DIR / "raw"
PROCESSED_DIR   = DATA_DIR / "processed"

MODELS_DIR      = PROJECT_ROOT / "models"
OUTPUT_DIR      = PROJECT_ROOT / "output"
LOGS_DIR        = PROJECT_ROOT / "logs"

OUTPUT_RECS     = OUTPUT_DIR / "recommendations"
OUTPUT_SEG      = OUTPUT_DIR / "segmentation"
OUTPUT_PRED     = OUTPUT_DIR / "predictions"
OUTPUT_GRAPHX   = OUTPUT_DIR / "graphx"
OUTPUT_EVAL     = OUTPUT_DIR / "evaluation"

# ─── Dataset ─────────────────────────────────────────────────────────────────
RAW_DATASET_PATH   = RAW_DIR / "online_retail.xlsx"
CLEAN_DATASET_PATH = PROCESSED_DIR / "online_retail_clean.parquet"
FEATURES_PATH      = PROCESSED_DIR / "customer_features.parquet"
INTERACTIONS_PATH  = PROCESSED_DIR / "customer_product_interactions.parquet"
GRAPHX_EDGES_PATH  = OUTPUT_DIR / "graphx" / "edges.csv"
GRAPHX_VERTICES_PATH = OUTPUT_DIR / "graphx" / "vertices.csv"

UCI_DATASET_URL    = "https://archive.ics.uci.edu/ml/machine-learning-databases/00352/Online%20Retail.xlsx"
UCI_ALT_URL        = "https://archive.ics.uci.edu/static/public/352/online+retail.zip"

# ─── Spark Configuration ─────────────────────────────────────────────────────
SPARK_MASTER        = os.environ.get("SPARK_MASTER", "local[*]")
SPARK_APP_NAME      = "INT315-EcommerceRecommendation"
SPARK_DRIVER_MEM    = "2g"
SPARK_EXECUTOR_MEM  = "1g"
SPARK_SHUFFLE_PARTS = 8
SPARK_PARALLELISM   = 8

JAVA_OPTS = " ".join([
    "--add-opens java.base/sun.nio.ch=ALL-UNNAMED",
    "--add-opens java.base/java.lang=ALL-UNNAMED",
    "--add-opens java.base/java.lang.reflect=ALL-UNNAMED",
    "--add-opens java.base/java.io=ALL-UNNAMED",
    "--add-opens java.base/java.util=ALL-UNNAMED",
])

# ─── ML Hyperparameters ──────────────────────────────────────────────────────
RANDOM_SEED = 42

# ALS
ALS_MAX_ITER    = 10
ALS_RANK        = 10
ALS_REG_PARAM   = 0.1
ALS_ALPHA       = 1.0
ALS_TOP_N       = 10

# KMeans
KMEANS_K        = 5
KMEANS_MAX_ITER = 20

# Classifiers
CLASS_MAX_ITER  = 10
CLASS_MAX_DEPTH = 5
CLASS_NUM_TREES = 50

# ─── Temporal Split ──────────────────────────────────────────────────────────
FEATURE_START   = "2011-01-01"
FEATURE_END     = "2011-11-30"
TARGET_START    = "2011-12-01"
TARGET_END      = "2011-12-31"

# ─── Logging ─────────────────────────────────────────────────────────────────
LOG_LEVEL = "INFO"
LOG_FILE  = LOGS_DIR / "pipeline.log"
