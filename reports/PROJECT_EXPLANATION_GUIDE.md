# INT315 Big Data Analytics: Comprehensive Masterclass & Defense Guide
**Project:** End-to-End Distributed E-Commerce Intelligence, Recommendation & Graph Analytics Platform  
**Course:** INT315 — Big Data Analytics  
**Engine:** Apache Spark 3.5.9 · PySpark · Spark MLlib · Spark GraphX (Scala 2.12) · Streamlit

---

# TABLE OF CONTENTS
1. **The 30-Second Elevator Pitch**
2. **Technology Stack & Architecture (What We Used & Why)**
3. **The Dataset: In-Depth Understanding & Anomalies**
4. **The 6-Stage Cleaning Pipeline (How & Why)**
5. **The Feature Engineering Bridge (Temporal Splitting & RFM)**
6. **The Machine Learning & Graph Engines (Why Each Algorithm & Chain of Logic)**
7. **Hands-On Blueprint: File-by-File Breakdown & Code Flow (Where Code Lives & What It Does)**
8. **Final Academic & Business Results**
9. **Anticipated Teacher Q&A Defense**

---

# 1. THE 30-SECOND ELEVATOR PITCH (HOW TO OPEN IN FRONT OF YOUR TEACHER)
> *"Respected Sir/Ma'am, for our INT315 Big Data Analytics project, we didn't just build a simple Python script or basic machine learning model in Pandas. We engineered an industrial-grade, distributed Big Data analytics platform using **Apache Spark 3.5.9** and **Spark GraphX**.*  
> 
> *Using over **541,000 real-world e-commerce transactions** from the UCI Online Retail dataset, our system covers the entire e-commerce intelligence lifecycle across 4 distributed engines:*
> 1. *Personalized Top-N Recommendations using **ALS Collaborative Filtering** on Spark MLlib.*
> 2. *Customer Segmentation using **K-Means Clustering** on RFM behavioral features (achieving a **0.696 Silhouette score**).*
> 3. *Customer Retention Prediction using a supervised classification pipeline comparing **Random Forest (86.8% accuracy, 0.756 AUC)**, **Logistic Regression**, and **Gradient-Boosted Trees**.*
> 4. *Network-level Graph Analytics using **Scala Spark GraphX PageRank** to detect influential products and customer hubs.*
> 
> *Everything is tied together into an automated pipeline and visualized in an interactive **Streamlit dashboard**."*

---

# 2. TECHNOLOGY STACK & ARCHITECTURE (WHAT WE USED & WHY)

### 1. Ubuntu 22.04 LTS on WSL2 (Windows Subsystem for Linux)
- **Why used:** Big data engines (Hadoop, Spark) were architected natively for POSIX/Linux kernels. Running Spark natively on Windows requires fragile workarounds like `winutils.exe` and suffers from filesystem permission issues and path-length limitations. WSL2 provides a native Linux kernel with full hardware virtualization and zero overhead.

### 2. Java 21 (OpenJDK 64-Bit Server VM)
- **Why used:** Apache Spark runs on top of the Java Virtual Machine (JVM). Java 21 LTS brings advanced garbage collection (ZGC and G1GC) and generational memory management, preventing Out-Of-Memory (OOM) pauses when handling multi-gigabyte shuffle operations.

### 3. Apache Spark 3.5.9 (The Core Distributed Engine)
- **Why not standard Pandas / Scikit-Learn?**
  - **Memory Ceiling:** Pandas is single-threaded and strictly in-memory. If a dataset exceeds available RAM, Pandas crashes with an Out-of-Memory (OOM) error.
  - **Single Core vs. Multi-Core/Multi-Node:** Scikit-Learn cannot natively distribute training across multiple machines.
  - **Spark's Architecture:** Spark uses a Directed Acyclic Graph (DAG) execution engine with Catalyst query optimization. It splits datasets into distributed partitions and operates using lazy evaluation, computing transformations only when an action is called.
  - **Scalability:** The exact same Spark pipeline running on a local workstation can be submitted to an Amazon EMR, Databricks, or Google Cloud Dataproc cluster with 500 nodes without changing a single line of code.

### 4. PySpark & Spark MLlib
- **Why used:** Combines Python's ease of expression with the distributed speed of the Spark JVM. Spark MLlib provides distributed implementations of machine learning algorithms (ALS, KMeans, Random Forest, GBT) designed to run on Resilient Distributed Datasets (RDDs) and DataFrames.

### 5. Apache Spark GraphX in Scala 2.12
- **Why Scala & GraphX instead of Python NetworkX?**
  - Graph analytics (like PageRank) is inherently iterative. Running iterative graph algorithms in Python via NetworkX or igraph causes massive memory overhead because the entire graph must fit into single-process memory.
  - PySpark does **not** have a native wrapper for GraphX.
  - Scala is Spark’s native programming language. Writing the graph module in Scala allows GraphX to compile into JVM bytecode, using the Pregel API and distributed vertex/edge partitions with maximum performance.

### 6. Apache Parquet Storage Format
- **Why not CSV?**
  - CSV is row-oriented, uncompressed plain text. Parsing CSV requires reading every single byte, with no schema enforcement.
  - Parquet is a columnar storage format with snappy compression. It supports dictionary encoding and **predicate pushdown** (Spark reads only the specific columns needed for a query without scanning entire files), reducing disk footprint by up to 75% and query time by up to 10x.

### 7. Streamlit Web Dashboard
- **Why used:** Bridges the technical big data backend into an executive business intelligence dashboard. It allows business stakeholders to test customer recommendations in real-time, inspect RFM segments, and explore model performance metrics interactively.

---

# 3. THE DATASET: IN-DEPTH UNDERSTANDING & ANOMALIES

### The Source Data
The dataset is the **UCI Online Retail Dataset**, comprising **541,909 transactions** recorded between **December 1, 2010 and December 9, 2011** from a UK-based online retailer specializing in unique all-occasion gifts and homeware.

### The 8 Raw Features:
1. `InvoiceNo` (Nominal): 6-digit transaction identifier. An integer indicates a successful sale; if prefixed with `'C'`, it indicates a cancellation.
2. `StockCode` (Nominal): 5-digit product code (~3,958 distinct products).
3. `Description` (Nominal): Product name in plain text.
4. `Quantity` (Numeric): The number of units of that product per transaction line.
5. `InvoiceDate` (Timestamp): Date and time when the transaction took place.
6. `UnitPrice` (Numeric): Price per item in British Pounds (£).
7. `CustomerID` (Nominal): 5-digit unique customer ID (~4,372 distinct customers).
8. `Country` (Nominal): Name of the country where the customer resides (>90% in the UK).

### What the Data Tells Us (Anomalies & Critical Findings):
1. **Unregistered / Guest Checkouts:** ~135,080 transactions (nearly 25% of the entire dataset) had a `NULL` CustomerID. These were anonymous purchases.
2. **Cancelled Orders & Negative Quantities:** Transactions with negative quantities (as low as -80,995 units) represented customer returns, broken stock, or accounting adjustments.
3. **Price Inconsistencies:** Multiple rows had `UnitPrice = 0.0` with descriptions such as "Damaged", "Adjust bad debt", "Manual", or "Amazon fee".
4. **Extreme Wholesale Skewness:** While the majority of customers were individual retail shoppers spending £10 to £50 per order, a small subset were business wholesalers ordering tens of thousands of units (e.g., Customer 14646 spending over £1.38M).
5. **Holiday Seasonality:** The transaction velocity in October and November was over 3x higher than in spring and summer, peaking just before Christmas.

---

# 4. THE 6-STAGE CLEANING PIPELINE (HOW & WHY)

Every cleaning step in `src/preprocessing.py` was executed with a full audit trail:

```
Initial Raw Dataset: 541,909 rows
 │
 ├── Step 1: Filter CustomerID is NOT NULL  ──► Dropped 135,080 rows (406,829 remain)
 ├── Step 2: Filter InvoiceNo does NOT start with 'C' ──► Dropped 9,288 rows (397,541 remain)
 ├── Step 3: Filter Quantity > 0  ─────────────► Dropped 3,849 rows (393,692 remain)
 ├── Step 4: Filter UnitPrice > 0 ─────────────► Dropped 40 rows (393,652 remain)
 ├── Step 5: Filter StockCode & Description NOT NULL ──► Dropped 0 rows (393,652 remain)
 └── Step 6: Drop Duplicate Records ───────────► Dropped 5,268 rows
                                                ▼
                             Clean Dataset: 388,384 rows (Partitioned Parquet)
```

### Detailed Rationale for Each Cleaning Step:
- **Step 1 (Why drop missing CustomerID?):** Downstream models (Collaborative Filtering, RFM Customer Segmentation, Churn Prediction) operate at the individual customer level. Anonymous guest purchases cannot be linked to any profile, tracked across time, or recommended to in the future.
- **Step 2 (Why drop cancelled invoices 'C'?):** Cancellations represent voided transactions. Keeping them would artificially inflate a customer's order frequency and distort lifetime customer value.
- **Step 3 (Why filter Quantity > 0?):** Negative quantities reflect item returns or stock write-offs. Since we are modeling consumer purchase propensity and positive item preferences, negative counts would distort the implicit collaborative filtering matrix.
- **Step 4 (Why filter UnitPrice > 0?):** Rows with price £0.00 were administrative adjustments, sample giveaways, or logging errors. A transaction without financial value skews monetary analysis and basket values.
- **Step 5 (Why ensure StockCode and Description are non-null?):** Products require valid identity codes so that the recommendation system and bipartite graph can map items correctly.
- **Step 6 (Why drop duplicates?):** Retransmissions, POS system errors, or double-clicks during checkout create duplicate line items. Removing them prevents artificial inflation of interaction weights.
- **Step 7 (Type Transformations & ID Indexing):**
  - Added calculated column: `Revenue = Quantity * UnitPrice`.
  - ALS and GraphX require zero-based or dense contiguous integer/long identifiers. We mapped raw string IDs into `customer_idx` and `product_idx` using Spark's `dense_rank` and `StringIndexer`.

---

# 5. THE BRIDGE: FEATURE ENGINEERING & TEMPORAL SPLITTING

### Why couldn't we feed cleaned rows directly into Machine Learning?
Cleaned data consists of individual basket item rows (e.g., "Customer 12345 bought 2 mugs at 10:15 AM"). You cannot perform customer segmentation or future purchase prediction on raw transactional rows. You must aggregate transaction histories into a single holistic behavioral profile for each customer.

### The Fatal Flaw of Random Splitting (Data Leakage):
In standard machine learning, beginners apply `train_test_split(test_size=0.2, random_state=42)`.  
**In time-series retail, this is a catastrophic mistake.**
- If Customer A buys in March, August, and December, a random split puts March and December into the training set and August into the test set.
- The model uses future December data to "predict" past August purchases. This is **look-ahead bias (data leakage)** and produces unrealistically high, invalid test metrics.

### Our Solution: Strict Temporal Cutoff
We split our timeline into two disjoint chronological periods:
1. **Feature Observation Window:** January 1, 2011 to November 30, 2011 (11 months).
   - Used to compute historical shopping behaviors.
2. **Prediction Target Window:** December 1, 2011 to December 31, 2011 (1 month).
   - Used exclusively to verify whether the customer returned to buy ($Y = 1$) or churned/remained inactive ($Y = 0$).

### The 7 RFM Behavioral Features Built per Customer:
1. **Recency ($R$):** Days elapsed between the customer's last purchase and the snapshot date (`2011-12-10`). (Lower is better).
2. **Frequency ($F$):** Total count of unique `InvoiceNo` orders placed. (Higher indicates customer loyalty).
3. **Monetary ($M$):** Total monetary revenue (£) generated by the customer.
4. **Average Order Value (AOV):** Mean spend per transaction basket ($\frac{\text{Monetary}}{\text{Frequency}}$).
5. **Unique Products:** Total number of distinct `StockCode` catalog items purchased.
6. **Total Quantity:** Cumulative units of merchandise bought.
7. **Active Days:** Number of unique calendar days the customer engaged in shopping.

### Vector Pipeline:
Because Monetary spend can reach £100,000+ while Frequency is typically 1 to 10, unscaled features would cause Euclidean distance-based algorithms (like KMeans) to be completely dominated by Monetary value.
- We assembled all 7 features using Spark MLlib `VectorAssembler`.
- We scaled all features using `StandardScaler` (centering to mean 0 and unit variance).

---

# 6. THE MACHINE LEARNING & GRAPH ENGINES (CHAIN OF LOGIC)

```
                       CLEAN PARQUET DATA
                               │
            ┌──────────────────┴──────────────────┐
            ▼                                     ▼
   Interactions Matrix                    RFM Customer Matrix
 (customer_idx, product_idx)           (7 scaled behavioral features)
            │                                     │
            ▼                                     ├──► Engine 2: KMeans Customer Segmentation
 Engine 1: ALS Collaborative                      │    (k=5, Silhouette = 0.696)
 Filtering (Implicit Feedback)                    │
 (RMSE = 6.54, Top-10 Recs)                       └──► Engine 3: Supervised Classification
                                                       (Predicting Dec 2011 Purchases)
                                                       (Random Forest AUC=0.756, Acc=86.8%)
                                                                  │
                                                                  ▼
                                                       Engine 4: Spark GraphX PageRank
                                                       (Scala Bipartite Network Analysis)
                                                                  │
                                                                  ▼
                                                       Engine 5: Streamlit Dashboard
```

### ENGINE 1: Collaborative Filtering Recommendation (`src/recommendation.py`)
- **Algorithm:** Spark MLlib ALS (Alternating Least Squares) with Implicit Feedback.
- **Why Implicit Feedback?** In retail, customers do not rate items 1–5 stars. We convert purchase frequencies $r_{ui}$ into a confidence measure: $c_{ui} = 1 + \alpha r_{ui}$.
- **Hyperparameters:** `rank=10`, `maxIter=10`, `regParam=0.1`, `alpha=1.0`.
- **Result:** **RMSE = 6.54** on test interactions. Generated Top-10 personalized recommendations per user.
- *Why the next step?* Recommendations suggest *what* to buy, but do not classify *who* the customer is or their business tier. That leads to Customer Segmentation.

### ENGINE 2: Customer Segmentation (`src/customer_segmentation.py`)
- **Algorithm:** Spark MLlib K-Means Clustering ($k=5$).
- **Result:** **Silhouette Score = 0.696** (strong cluster cohesion).
- **The 5 Discovered Personas:**
  1. *Recent / Promising (3,059 customers):* Recency ~45.6 days, spend £1,851. (Cross-sell target).
  2. *VIP / Champions (1 customer):* Mega-wholesaler with £1.38M spend, 1,228 orders. (Dedicated B2B account).
  3. *Loyal Customers (15 customers):* Average spend £97,269 with ~71 repeat orders. (Loyalty perks).
  4. *At-Risk High-Value (1 customer):* Past spend £77,183, but inactive for 326 days. (Urgent win-back).
  5. *Hibernating / Lost (1,098 customers):* Inactive for 224+ days, spend £545. (Low-cost discount campaigns).
- *Why the next step?* Segmentation is retrospective (what happened in the past). We need a forward-looking model to predict who will return next month.

### ENGINE 3: Supervised Purchase Prediction (`src/purchase_prediction.py`)
- **Objective:** Predict if a customer will buy in December 2011 ($1 = \text{Yes}, 0 = \text{No}$).
- **Models Benchmarked:**
  - **Random Forest (Winner):** AUC-ROC = **0.7555**, Accuracy = **86.79%**, Precision = **83.49%**, F1 = **0.8260**.
  - **Logistic Regression:** AUC-ROC = **0.7418**, Accuracy = **86.41%**, F1 = **0.8059**.
  - **Gradient-Boosted Trees (GBT):** AUC-ROC = **0.7295**, Accuracy = **87.05%**, F1 = **0.8342**.
- *Why the next step?* Tabular models treat customers as independent rows and miss the interconnected web of co-purchased products.

### ENGINE 4: Graph Analytics with Spark GraphX (`graphx/...`)
- Built in **Scala 2.12** using Spark's native graph engine.
- **Graph Modeling:** Bipartite graph ($V$: Customer IDs & Product StockCodes, $E$: Transactions).
- **PageRank:** Finds "Gateway Products" (items bridging distinct customer groups) and "Hub Customers".
- *Why the next step?* Terminal scripts are inaccessible to business managers. We need a live executive UI.

### ENGINE 5: Executive Dashboard (`dashboard/app.py`)
- Interactive multi-page Streamlit dashboard with real-time KPI metrics, customer 360 viewer, live ALS recommendation tester, and cluster scatterplots.

---

# 7. HANDS-ON BLUEPRINT: FILE-BY-FILE BREAKDOWN & CODE FLOW

Here is how the entire codebase was engineered and organized:

```
INT315_PROJECT/
├── conf/                          # Spark configuration files
├── data/
│   ├── raw/                       # online_retail.xlsx (downloaded raw dataset)
│   └── processed/                 # Parquet tables (clean data, features, interactions)
├── src/                           # Core Python / PySpark source code
│   ├── config.py                  # Central configuration, paths & hyperparameters
│   ├── data_ingestion.py          # Data downloader & Spark DataFrame loader
│   ├── preprocessing.py           # 6-step audited cleaning pipeline
│   ├── feature_engineering.py     # RFM matrix builder & temporal splitter
│   ├── recommendation.py          # Spark MLlib ALS collaborative filtering
│   ├── customer_segmentation.py   # Spark MLlib KMeans clustering
│   ├── purchase_prediction.py     # Binary classification benchmark (LR, RF, GBT)
│   └── run_pipeline.py            # Master orchestrator running all stages end-to-end
├── graphx/                        # Scala 2.12 GraphX subproject
│   ├── build.sbt                  # Scala build definition & Spark dependencies
│   ├── project/plugins.sbt        # sbt-assembly plugin
│   └── src/main/scala/com/ecommerce/
│       └── GraphXAnalysis.scala   # Graph construction & PageRank execution
├── dashboard/                     # Web presentation layer
│   ├── app.py                     # Interactive Streamlit application
│   └── components/                # Modular UI widgets
├── output/                        # Generated models, metrics, CSVs & Parquets
│   ├── recommendations/           # Top-10 recommendations per customer
│   ├── segmentation/              # Cluster profiles & customer assignments
│   ├── predictions/               # Predictions & scored test sets
│   ├── graphx/                    # Vertices & edges CSVs, PageRank results
│   └── evaluation/                # Benchmark metrics CSVs
├── reports/                       # Academic guides & project documentation
├── run_project.sh                 # Single bash runner for all pipeline steps
├── requirements.txt               # Python package dependencies
└── README.md                      # Primary project overview
```

---

### File-by-File Breakdown: What Each File Does

#### 1. `src/config.py` (The Central Command)
- **What it does:** Defines all global settings in one place so that no paths or hyperparameters are hardcoded across multiple scripts.
- **Key contents:**
  - Paths: `DATA_DIR`, `RAW_DIR`, `PROCESSED_DIR`, `OUTPUT_DIR`, `MODELS_DIR`.
  - Spark settings: `SPARK_DRIVER_MEM = "2g"`, `SPARK_EXECUTOR_MEM = "1g"`, `SPARK_SHUFFLE_PARTS = 8`.
  - Machine learning hyperparameters: `ALS_RANK = 10`, `ALS_REG_PARAM = 0.1`, `KMEANS_K = 5`, `CLASS_NUM_TREES = 50`.
  - Temporal split dates: `FEATURE_START = "2011-01-01"`, `FEATURE_END = "2011-11-30"`, `TARGET_START = "2011-12-01"`.

#### 2. `src/data_ingestion.py` (The Downloader & Loader)
- **What it does:** Automates the downloading and loading of the dataset into Apache Spark.
- **Functions:**
  - `download_dataset()`: Connects to the UCI Machine Learning repository, checks if `data/raw/online_retail.xlsx` exists, and downloads it if missing.
  - `create_spark_session()`: Initializes a local SparkSession with optimized Java options (`--add-opens java.base/sun.nio.ch=ALL-UNNAMED`).
  - `load_raw_dataset()`: Reads the Excel file into pandas, enforces proper column naming, and converts it into a distributed Spark DataFrame.

#### 3. `src/preprocessing.py` (The Quality Assurance Engine)
- **What it does:** Executes the 6-stage data cleaning filter with an exact audit trail.
- **Functions:**
  - `clean_dataset()`: Sequentially filters null `CustomerID`, removes invoices starting with `'C'`, filters non-positive `Quantity` and `UnitPrice`, drops null descriptions, and removes duplicates.
  - Generates integer mappings: `customer_idx` and `product_idx` using Spark's `dense_rank()`.
  - Exports: Saves clean data as `online_retail_clean.parquet` and customer-product interaction pairs as `customer_product_interactions.parquet`.

#### 4. `src/feature_engineering.py` (The Behavioral Matrix Builder)
- **What it does:** Transforms transactional line items into customer-level RFM features using the temporal split.
- **Functions:**
  - `build_rfm_features()`: Filters data strictly between `2011-01-01` and `2011-11-30`. Performs `groupBy("CustomerID")` to compute Recency, Frequency, Monetary, Average Order Value, Unique Products, and Active Days.
  - `build_purchase_labels()`: Inspects the future December 2011 window, flags customers who placed an order as `label = 1` and non-purchasers as `label = 0`.
  - `run_feature_engineering()`: Assembles features via `VectorAssembler`, normalizes them via `StandardScaler`, and writes `customer_features.parquet`.

#### 5. `src/recommendation.py` (Collaborative Filtering Engine)
- **What it does:** Trains the distributed ALS recommendation model and generates Top-10 personalized products.
- **Functions:**
  - `train_als()`: Splits interaction data 80/20, instantiates Spark MLlib `ALS(implicitPrefs=True, rank=10, regParam=0.1)`, fits the model, and calculates RMSE on test predictions.
  - `generate_recommendations()`: Calls `model.recommendForAllUsers(10)` to produce the top 10 recommended product indices for every customer.
  - Exports: Saves evaluation metrics to `output/evaluation/recommendation_metrics.csv` and recommendations to `output/recommendations/top10_recommendations.parquet`.

#### 6. `src/customer_segmentation.py` (Clustering Engine)
- **What it does:** Segments customers into behavioral groups using K-Means.
- **Functions:**
  - `train_kmeans()`: Trains `KMeans(k=5, maxIter=20)` on normalized RFM vectors.
  - `evaluate_clusters()`: Computes the Silhouette score using Spark's `ClusteringEvaluator`.
  - `profile_clusters()`: Computes the mean Recency, Frequency, and Monetary values for each cluster, assigns human-readable persona names (Champions, Loyal, Promising, At-Risk, Hibernating), and saves `output/segmentation/cluster_profiles.csv`.

#### 7. `src/purchase_prediction.py` (Supervised Classification Pipeline)
- **What it does:** Benchmarks Random Forest, Logistic Regression, and Gradient-Boosted Trees to predict December 2011 purchases.
- **Functions:**
  - `train_logistic_regression()`, `train_random_forest()`, `train_gbt()`: Fits each model on the training partition.
  - `evaluate_model()`: Computes AUC-ROC, AUC-PR, Accuracy, Precision, Recall, and F1-score using `BinaryClassificationEvaluator` and `MulticlassClassificationEvaluator`.
  - Exports: Compiles comparison table into `output/evaluation/classification_metrics.csv`.

#### 8. `src/run_pipeline.py` (The Master Orchestrator)
- **What it does:** Chains all modules into a single, cohesive, automated workflow.
- **Functions:**
  - `prepare_graphx_data()`: Offsets product vertex IDs by +1,000,000 to prevent collisions with customer IDs, creates vertices and edges, and exports `edges.csv` and `vertices.csv` for GraphX.
  - `main()`: Sequentially triggers ingestion $\rightarrow$ preprocessing $\rightarrow$ feature engineering $\rightarrow$ recommendations $\rightarrow$ segmentation $\rightarrow$ prediction $\rightarrow$ graph preparation with timing logs.

#### 9. `graphx/src/main/scala/com/ecommerce/GraphXAnalysis.scala` (The Scala Graph Engine)
- **What it does:** Compiles with `sbt assembly` into a fat JAR. Loads `edges.csv` and `vertices.csv` into a Spark GraphX bipartite graph.
- **Execution:** Runs `graph.pageRank(0.001, 0.15)` and `graph.connectedComponents()`, saving ranked results to `output/graphx/pagerank_results.csv`.

#### 10. `dashboard/app.py` (The Interactive Streamlit Dashboard)
- **What it does:** Reads parquet tables and CSV metrics from `output/` and renders a multi-page interactive web interface.
- **Tabs:**
  - *Overview & KPIs:* High-level metrics and architecture diagram.
  - *Data Cleaning Audit:* Interactive bar charts of rows dropped at each stage.
  - *Customer Segmentation:* Plotly scatter plots of RFM clusters and persona tables.
  - *ALS Recommendations:* Customer search box with live Top-10 personalized products.
  - *Purchase Prediction:* Model comparison charts (AUC, Accuracy, F1).
  - *GraphX PageRank:* Tables of influential products and key customers.

#### 11. `run_project.sh` (The Single Command Automation Script)
- **What it does:** Allows running individual stages or the entire pipeline from the terminal:
  - `bash run_project.sh ingest` — Downloads data.
  - `bash run_project.sh preprocess` — Cleans data.
  - `bash run_project.sh features` — Builds RFM features.
  - `bash run_project.sh recommend` — Trains ALS model.
  - `bash run_project.sh segment` — Runs KMeans clustering.
  - `bash run_project.sh predict` — Trains classification models.
  - `bash run_project.sh all` — Executes orchestrator end-to-end.
  - `bash run_project.sh dashboard` — Launches the Streamlit UI.

---

# 8. FINAL ACADEMIC & BUSINESS RESULTS

| Area | Model / Component | Key Metric | Business Significance |
|---|---|---|---|
| **Data Quality** | 6-Stage Filter | 28.3% invalid records removed | Created a clean, reliable, audited data foundation. |
| **Recommendations** | Spark MLlib ALS | RMSE = 6.54 | Delivers Top-10 personalized cross-sell products per customer. |
| **Segmentation** | Spark MLlib KMeans ($k=5$) | Silhouette = 0.696 | Discovered 5 clear personas (Champions, Loyal, Promising, At-Risk, Hibernating). |
| **Purchase Prediction** | Random Forest Classifier | **AUC-ROC = 0.7555, Acc = 86.8%** | Predicts customer return propensity ahead of time to prevent churn. |
| **Graph Analytics** | Spark GraphX PageRank | Damping = 0.85 | Uncovered "Gateway Products" that bridge different shopping categories. |
| **Business Interface** | Streamlit Web App | Real-Time Dashboard | Provides business managers with live customer 360 lookup and KPI tracking. |

---

# 9. ANTICIPATED TEACHER Q&A DEFENSE

**Q1: "Where is the Big Data in this project if the dataset is 540k rows?"**
> **Answer:** *"The raw dataset is 541,909 rows, which is large enough to test multi-threaded distributed processing. More importantly, every single line of code—from the cleaning pipeline and feature vector transformations to ALS, KMeans, and GraphX—was written natively on Apache Spark's distributed architecture. It does not use single-node libraries like Pandas or Scikit-Learn for training. If given an Amazon or Walmart dataset with 500 million transactions, this exact code runs without modification on an AWS EMR or Databricks cluster."*

**Q2: "Why did you use Random Forest as your primary classifier over Gradient-Boosted Trees?"**
> **Answer:** *"While GBT achieved a slightly higher raw accuracy (87.05% vs 86.79%), in imbalanced customer churn/purchase prediction, raw accuracy is misleading because predicting the majority class (non-purchaser) inflates accuracy. Random Forest achieved a significantly higher AUC-ROC (0.7555 vs 0.7295) and better precision-recall balance with faster distributed training time."*

**Q3: "How do ALS and GraphX complement each other?"**
> **Answer:** *"ALS uses matrix factorization to discover hidden latent tastes between users and items. GraphX models the physical transaction graph. GraphX PageRank reveals structural item centrality—products that act as 'gateway items' connecting different customer clusters—which collaborative filtering alone cannot detect."*

**Q4: "How does the Streamlit dashboard communicate with Spark?"**
> **Answer:** *"Running heavy Spark training inside a web server causes latency. Following industry best practices, our Spark pipeline operates as an asynchronous batch engine that persists high-performance Parquet tables and metric CSVs to the `output/` directory. The Streamlit dashboard uses `@st.cache_data` to load these precomputed artifacts in sub-second time for business stakeholders."*
