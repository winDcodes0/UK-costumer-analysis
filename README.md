# INT315 E-Commerce Recommendation System

> **Course:** INT315 — Big Data Analytics  
> **Dataset:** UCI Online Retail (541,909 transactions, 2010–2011)  
> **Stack:** Apache Spark 3.5.9 · PySpark · Spark GraphX · Scala 2.12 · Python 3.12 · Streamlit

---

## Project Overview

This project builds a complete e-commerce analytics and recommendation pipeline using Apache Spark on the [UCI Online Retail dataset](https://archive.ics.uci.edu/dataset/352/online+retail). It covers:

| Component | Description |
|-----------|-------------|
| **Data Ingestion** | Download & load raw Excel dataset into Spark |
| **Preprocessing** | 6-step cleaning pipeline with full audit trail |
| **Feature Engineering** | RFM features + temporal train/test split |
| **Collaborative Filtering** | ALS-based product recommendations (Spark MLlib) |
| **Customer Segmentation** | KMeans clustering on RFM features |
| **Purchase Prediction** | Binary classification (RF + LR + GBT) |
| **Graph Analytics** | GraphX PageRank on customer-product bipartite graph |
| **Dashboard** | Interactive Streamlit visualisation |

---

## Project Structure

```
INT315_PROJECT/
├── src/
│   ├── config.py                  # Central configuration (paths, Spark, hyperparams)
│   ├── data_ingestion.py          # Download & load UCI dataset
│   ├── preprocessing.py           # Data cleaning pipeline
│   ├── feature_engineering.py     # RFM feature building & labelling
│   ├── recommendation.py          # ALS collaborative filtering
│   ├── customer_segmentation.py   # KMeans customer clustering
│   ├── purchase_prediction.py     # ML classification pipeline
│   └── run_pipeline.py            # Orchestrator — runs all stages
├── graphx/
│   ├── build.sbt                  # Scala/sbt project file
│   ├── project/plugins.sbt        # sbt-assembly plugin
│   └── src/main/scala/com/ecommerce/
│       └── GraphXAnalysis.scala   # PageRank + community detection
├── dashboard/
│   ├── app.py                     # Streamlit entry point
│   └── components/                # Reusable UI components
├── data/
│   ├── raw/                       # online_retail.xlsx (downloaded)
│   └── processed/                 # Parquet files (generated)
├── models/                        # Saved ML models
├── output/
│   ├── recommendations/           # ALS top-N results
│   ├── segmentation/              # Cluster assignments
│   ├── predictions/               # Classification results
│   ├── graphx/                    # PageRank scores, edges, vertices
│   └── evaluation/                # Metrics CSVs
├── screenshots/                   # Dashboard screenshots for report
├── reports/                       # Final PDF report
├── tests/                         # Unit tests
├── logs/                          # Pipeline run logs
├── requirements.txt               # Python dependencies
├── run_project.sh                 # One-command pipeline runner
└── README.md
```

---

## Environment

| Requirement | Version |
|-------------|---------|
| Java | 21.0.13 (OpenJDK) |
| Apache Spark | 3.5.9 |
| Python | 3.12.3 |
| Scala | 2.12.18 |
| OS | Ubuntu (WSL2) |

---

## Quick Start

### 1. Setup environment

```bash
cd /home/tapis/INT315_PROJECT

# Create virtual environment and install dependencies
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 2. Run the full pipeline

```bash
bash run_project.sh all
```

### 3. Run individual stages

```bash
bash run_project.sh ingest       # Download & load dataset
bash run_project.sh preprocess   # Clean data
bash run_project.sh features     # Build RFM features
bash run_project.sh recommend    # ALS recommendations
bash run_project.sh segment      # Customer segmentation
bash run_project.sh predict      # Purchase prediction
bash run_project.sh dashboard    # Launch Streamlit dashboard
```

### 4. Build GraphX Scala component

```bash
cd graphx
sbt assembly
spark-submit --class com.ecommerce.GraphXAnalysis \
  target/scala-2.12/INT315GraphX-assembly-1.0.0.jar
```

---

## Pipeline Architecture

```
Raw Excel (online_retail.xlsx)
        │
        ▼
  Data Ingestion  ──────────────────────────────────────────► logs/ingestion.log
        │
        ▼
  Preprocessing   (6 cleaning steps, audit trail)  ─────────► data/processed/online_retail_clean.parquet
        │                                                       data/processed/customer_product_interactions.parquet
        ▼
  Feature Eng.    (RFM + temporal split + scaling)  ─────────► data/processed/customer_features.parquet
        │
        ├──► ALS Recommendation   ─────────────────────────── output/recommendations/
        ├──► KMeans Segmentation  ─────────────────────────── output/segmentation/
        ├──► Purchase Prediction  ─────────────────────────── output/predictions/
        └──► GraphX PageRank      ─────────────────────────── output/graphx/
                                                               │
                                                               ▼
                                                         Streamlit Dashboard
```

---

## Configuration

All settings live in [`src/config.py`](src/config.py):

- **`SPARK_DRIVER_MEM`** / **`SPARK_EXECUTOR_MEM`** — tune for your RAM (default: 2g/1g)
- **`ALS_RANK`**, **`ALS_REG_PARAM`** — ALS hyperparameters
- **`KMEANS_K`** — number of customer segments
- **`FEATURE_START`** / **`FEATURE_END`** / **`TARGET_START`** / **`TARGET_END`** — temporal split dates

---

## Dataset

The [UCI Online Retail dataset](https://archive.ics.uci.edu/dataset/352/online+retail) contains all transactions for a UK-based online retail company from 01/12/2010 to 09/12/2011.

- **541,909** transactions
- **4,372** unique customers
- **3,958** unique products (StockCodes)
- **38** countries

The dataset is automatically downloaded on first run to `data/raw/online_retail.xlsx`.

---

## Cleaning Pipeline

| Step | Action | Typical Rows Removed |
|------|--------|---------------------|
| 1 | Remove null CustomerID | ~135,080 |
| 2 | Remove cancelled invoices (InvoiceNo starts with C) | ~9,288 |
| 3 | Remove Quantity ≤ 0 | ~3,849 |
| 4 | Remove UnitPrice ≤ 0 | ~40 |
| 5 | Remove null StockCode/Description | ~0 |
| 6 | Remove duplicates | ~5,268 |

---

## ML Models

### Collaborative Filtering (ALS)
- **Algorithm:** Alternating Least Squares (implicit feedback)
- **Metric:** RMSE on held-out interactions
- **Output:** Top-10 product recommendations per customer

### Customer Segmentation (KMeans)
- **Features:** Recency, Frequency, Monetary, Avg Order Value, Unique Products, Total Quantity, Active Days
- **Clusters:** 5 segments (configurable via `KMEANS_K`)

### Purchase Prediction (Classification)
- **Models:** Random Forest · Logistic Regression · Gradient Boosted Trees
- **Target:** Will customer purchase in December 2011? (binary)
- **Metrics:** AUC-ROC, Accuracy, Precision, Recall, F1

### Graph Analytics (Spark GraphX)
- **Graph:** Bipartite customer–product interaction graph
- **Algorithms:** PageRank, Connected Components, Triangle Counting
- **Output:** Ranked products and influential customers

---

## Results

> Results are populated after running the pipeline. See `output/evaluation/` for metric CSVs and the Streamlit dashboard for interactive charts.

---

## License

For academic use — INT315, Thapar Institute of Engineering & Technology.
