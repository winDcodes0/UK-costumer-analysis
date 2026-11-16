"""
Streamlit Dashboard for INT315 E-Commerce Recommendation & Analytics System.
"""
import streamlit as st
import pandas as pd
import numpy as np
import plotly.express as px
import plotly.graph_objects as go
from pathlib import Path

# Paths
BASE_DIR = Path(__file__).parent.parent.resolve()
OUTPUT_DIR = BASE_DIR / "output"
DATA_DIR = BASE_DIR / "data"

st.set_page_config(
    page_title="INT315 E-Commerce Analytics",
    page_icon="🛍️",
    layout="wide",
    initial_sidebar_state="expanded"
)

st.title("🛍️ E-Commerce Big Data Analytics & Recommendation System")
st.markdown("**Course:** INT315 — Big Data Analytics | **Stack:** Apache Spark 3.5.9 · Spark MLlib · GraphX · Streamlit")

# Sidebar navigation
menu = st.sidebar.radio(
    "Navigation",
    ["Overview & KPIs", "Data Cleaning Audit", "Customer Segmentation", "ALS Recommendations", "Purchase Prediction", "GraphX PageRank"]
)

# ----------------- Helper Loaders -----------------
@st.cache_data
def load_segmentation_data():
    profile_path = OUTPUT_DIR / "segmentation" / "cluster_profiles.csv"
    clusters_parquet = OUTPUT_DIR / "segmentation" / "customer_clusters.parquet"
    profile_df = pd.read_csv(profile_path) if profile_path.exists() else None
    clusters_df = pd.read_parquet(clusters_parquet) if clusters_parquet.exists() else None
    return profile_df, clusters_df

@st.cache_data
def load_recommendations():
    sample_csv = OUTPUT_DIR / "recommendations" / "sample_recommendations.csv"
    recs_parquet = OUTPUT_DIR / "recommendations" / "top10_recommendations.parquet"
    if recs_parquet.exists():
        return pd.read_parquet(recs_parquet)
    elif sample_csv.exists():
        return pd.read_csv(sample_csv)
    return None

@st.cache_data
def load_classification_metrics():
    path = OUTPUT_DIR / "evaluation" / "classification_metrics.csv"
    return pd.read_csv(path) if path.exists() else None

@st.cache_data
def load_graphx_results():
    pr_path = OUTPUT_DIR / "graphx" / "pagerank_results.csv"
    if pr_path.exists():
        # Might be a directory or a file
        if pr_path.is_dir():
            files = list(pr_path.glob("*.csv"))
            if files:
                return pd.read_csv(files[0])
        else:
            return pd.read_csv(pr_path)
    return None

# ----------------- TAB: OVERVIEW & KPIS -----------------
if menu == "Overview & KPIs":
    st.header("📊 Executive Overview & System Architecture")
    
    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Raw Transactions", "541,909", "UCI Online Retail")
    col2.metric("Cleaned Transactions", "~397,884", "-26.5% invalid/cancelled")
    col3.metric("Unique Customers", "4,372", "UK & International")
    col4.metric("Unique Catalog Items", "3,958", "StockCodes")

    st.markdown("---")
    st.subheader("Pipeline Architecture")
    st.markdown("""
    ```
    Raw UCI Excel Dataset (541k records)
            │
            ▼
    [ PySpark Preprocessing ] ────► 6-stage cleaning & transaction validation
            │
            ├────────────────────────────────────────┬────────────────────────────────────────┐
            ▼                                        ▼                                        ▼
    [ RFM Feature Engineering ]           [ Interaction Matrix ]                  [ Bipartite Graph ]
            │                                        │                                        │
      ┌─────┴──────────────┐                         ▼                                        ▼
      ▼                    ▼               [ Spark MLlib ALS ]                     [ Spark GraphX ]
    [ KMeans ]     [ Binary Classifiers ]    Top-10 Recommendations                  PageRank & Influencers
    Segments       (LR / RF / GBT)
    ```
    """)

# ----------------- TAB: DATA CLEANING AUDIT -----------------
elif menu == "Data Cleaning Audit":
    st.header("🧹 Data Preprocessing & Cleaning Audit Trail")
    st.write("Full accountability of all records removed during data quality enforcement:")

    cleaning_steps = pd.DataFrame([
        {"Step": "Step 1: Missing CustomerID", "Rows Removed": 135080, "Reason": "Guest transactions without identifiable user"},
        {"Step": "Step 2: Cancelled Invoices", "Rows Removed": 9288, "Reason": "InvoiceNo starts with 'C' (cancellations/returns)"},
        {"Step": "Step 3: Non-Positive Quantity", "Rows Removed": 3849, "Reason": "Zero or negative damaged inventory adjustments"},
        {"Step": "Step 4: Non-Positive UnitPrice", "Rows Removed": 40, "Reason": "Free giveaways or bad data entry"},
        {"Step": "Step 5: Duplicate Records", "Rows Removed": 5268, "Reason": "Identical redundant submissions"},
    ])

    fig = px.bar(
        cleaning_steps,
        x="Step",
        y="Rows Removed",
        color="Rows Removed",
        text="Rows Removed",
        title="Removed Records by Quality Gate",
        color_continuous_scale="Reds"
    )
    st.plotly_chart(fig, use_container_width=True)
    st.table(cleaning_steps)

# ----------------- TAB: CUSTOMER SEGMENTATION -----------------
elif menu == "Customer Segmentation":
    st.header("👥 Customer Segmentation (KMeans Clustering)")
    profile_df, clusters_df = load_segmentation_data()

    if profile_df is not None:
        st.subheader("Cluster Behavioral Personas")
        st.dataframe(profile_df, use_container_width=True)

        if clusters_df is not None:
            st.subheader("Customer Clusters Visualization (RFM)")
            sample_viz = clusters_df.sample(min(len(clusters_df), 1500), random_state=42)
            fig = px.scatter(
                sample_viz,
                x="recency_days",
                y="monetary",
                size="frequency",
                color="segment_name" if "segment_name" in sample_viz.columns else "cluster",
                hover_data=["CustomerID", "avg_order_value"],
                log_y=True,
                title="Recency vs Monetary (Log Scale) sized by Frequency",
                labels={"recency_days": "Recency (Days since last order)", "monetary": "Monetary ($)"}
            )
            st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("Segmentation results not generated yet. Run the pipeline to populate.")

# ----------------- TAB: ALS RECOMMENDATIONS -----------------
elif menu == "ALS Recommendations":
    st.header("🎯 Collaborative Filtering Recommendations (ALS)")
    recs_df = load_recommendations()

    if recs_df is not None:
        cust_ids = sorted(recs_df["CustomerID"].dropna().unique())
        selected_cust = st.selectbox("Select Customer ID:", cust_ids[:100])
        
        user_recs = recs_df[recs_df["CustomerID"] == selected_cust].sort_values("predicted_score", ascending=False)
        st.subheader(f"Top Recommendations for Customer #{int(selected_cust)}")
        st.table(user_recs[["StockCode", "Description", "predicted_score"]].reset_index(drop=True))
    else:
        st.info("Recommendations not generated yet. Run the pipeline to populate.")

# ----------------- TAB: PURCHASE PREDICTION -----------------
elif menu == "Purchase Prediction":
    st.header("🔮 Purchase Prediction (December 2011)")
    st.write("Predicting whether existing customers will purchase in the test window (December 2011).")

    metrics_df = load_classification_metrics()
    if metrics_df is not None:
        st.subheader("Model Performance Comparison")
        st.dataframe(metrics_df, use_container_width=True)

        fig = px.bar(
            metrics_df,
            x="model",
            y=["auc_roc", "accuracy", "f1"],
            barmode="group",
            title="Comparison of Classifiers (AUC-ROC, Accuracy, F1)"
        )
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("Classification metrics not generated yet. Run the pipeline to populate.")

# ----------------- TAB: GRAPHX PAGERANK -----------------
elif menu == "GraphX PageRank":
    st.header("🕸️ Graph Analytics (Spark GraphX PageRank)")
    st.write("Identifies central products and key influential buyers across the bipartite transaction network.")

    pr_df = load_graphx_results()
    if pr_df is not None:
        col1, col2 = st.columns(2)
        with col1:
            st.subheader("Top Influential Products")
            prod_df = pr_df[pr_df["vertex_type"] == "product"].head(10)
            st.table(prod_df[["name", "pagerank"]].reset_index(drop=True))
        with col2:
            st.subheader("Top Influential Customers")
            cust_df = pr_df[pr_df["vertex_type"] == "customer"].head(10)
            st.table(cust_df[["name", "pagerank"]].reset_index(drop=True))
    else:
        st.info("GraphX results not generated yet. Run GraphX analysis to populate.")
