#!/bin/bash
# INT315 E-Commerce Recommendation System — Full Pipeline Runner
set -euo pipefail

export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
export SPARK_HOME=/opt/spark
export PATH=$SPARK_HOME/bin:$JAVA_HOME/bin:$PATH

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

VENV="$SCRIPT_DIR/venv"
if [ ! -d "$VENV" ]; then
    echo "ERROR: venv not found at $VENV. Run: python3 -m venv venv && source venv/bin/activate && pip install -r requirements.txt"
    exit 1
fi
source "$VENV/bin/activate"

echo "=================================================="
echo "INT315 E-Commerce Recommendation System Pipeline"
echo "=================================================="
echo "JAVA_HOME: $JAVA_HOME"
echo "SPARK_HOME: $SPARK_HOME"
echo "Python: $(python3 --version)"
echo ""

STEP=${1:-all}

run_step() {
    local name="$1"
    local script="$2"
    echo "--- Running: $name ---"
    python3 "$script" && echo "✅ $name PASSED" || echo "❌ $name FAILED"
}

case "$STEP" in
  ingest)      run_step "Data Ingestion"      src/data_ingestion.py ;;
  preprocess)  run_step "Preprocessing"       src/preprocessing.py ;;
  features)    run_step "Feature Engineering" src/feature_engineering.py ;;
  recommend)   run_step "Recommendations"     src/recommendation.py ;;
  segment)     run_step "Segmentation"        src/customer_segmentation.py ;;
  predict)     run_step "Prediction"          src/purchase_prediction.py ;;
  pipeline)    run_step "Full Pipeline"       src/run_pipeline.py ;;
  dashboard)   cd dashboard && streamlit run app.py ;;
  all)
    run_step "Full Pipeline" src/run_pipeline.py
    echo ""
    echo "Pipeline complete. Start dashboard with: bash run_project.sh dashboard"
    ;;
  *)
    echo "Usage: $0 [ingest|preprocess|features|recommend|segment|predict|pipeline|dashboard|all]"
    exit 1
    ;;
esac
