#!/bin/bash
# INT315 MILESTONE 2 - Complete Environment Setup Script
# Run as: bash /home/tapis/INT315_PROJECT/run_milestone2_setup.sh
# This script requires sudo for Spark conf files. Run from WSL Ubuntu.

set -e
LOGFILE=/home/tapis/INT315_PROJECT/milestone2_output.log
exec > >(tee -a "$LOGFILE") 2>&1

echo "============================================="
echo "INT315 MILESTONE 2 - Environment Setup"
echo "Started: $(date)"
echo "============================================="

# ============================================================
# TASK 1: Configure Spark environment
# ============================================================
echo ""
echo "=== TASK 1: Configure Spark environment ==="

echo "Creating /opt/spark/conf/spark-env.sh ..."
sudo tee /opt/spark/conf/spark-env.sh > /dev/null << 'ENVEOF'
#!/bin/bash
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
export SPARK_HOME=/opt/spark
export PYSPARK_PYTHON=python3
export SPARK_MASTER_HOST=127.0.0.1
export SPARK_WORKER_MEMORY=1g
export SPARK_WORKER_CORES=2
ENVEOF
sudo chmod +x /opt/spark/conf/spark-env.sh
echo "TASK1: spark-env.sh created OK"

echo "Creating /opt/spark/conf/spark-defaults.conf ..."
sudo tee /opt/spark/conf/spark-defaults.conf > /dev/null << 'DEFEOF'
spark.driver.extraJavaOptions   --add-opens java.base/sun.nio.ch=ALL-UNNAMED --add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.lang.reflect=ALL-UNNAMED --add-opens java.base/java.io=ALL-UNNAMED --add-opens java.base/java.util=ALL-UNNAMED
spark.executor.extraJavaOptions --add-opens java.base/sun.nio.ch=ALL-UNNAMED --add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.lang.reflect=ALL-UNNAMED --add-opens java.base/java.io=ALL-UNNAMED --add-opens java.base/java.util=ALL-UNNAMED
spark.driver.memory             1g
spark.executor.memory           1g
spark.sql.shuffle.partitions    8
spark.default.parallelism       8
DEFEOF
echo "TASK1: spark-defaults.conf created OK"

echo "Creating /opt/spark/conf/workers ..."
sudo tee /opt/spark/conf/workers > /dev/null << 'WRKEOF'
localhost
WRKEOF
echo "TASK1: workers created OK"
echo "=== TASK 1 COMPLETE ==="

# ============================================================
# TASK 2: Create venv and install Python dependencies
# ============================================================
echo ""
echo "=== TASK 2: Create venv and install Python dependencies ==="
cd /home/tapis/INT315_PROJECT

echo "Creating Python virtual environment..."
python3 -m venv venv
source venv/bin/activate
echo "Upgrading pip..."
pip install --upgrade pip --quiet

echo "Installing Python packages..."
pip install pyspark==3.5.9 pandas openpyxl streamlit plotly scikit-learn numpy matplotlib seaborn xlrd requests
echo "TASK2: All packages installed"
echo "=== TASK 2 COMPLETE ==="

# ============================================================
# TASK 3: Install sbt
# ============================================================
echo ""
echo "=== TASK 3: Install sbt for Scala GraphX ==="

echo "Adding sbt apt repository..."
echo "deb https://repo.scala-sbt.org/scalasbt/debian all main" | sudo tee /etc/apt/sources.list.d/sbt.list

echo "Fetching sbt GPG key..."
if curl -sL "https://keyserver.ubuntu.com/pks/lookup?op=get&search=0x2EE0EA64E40A89B84B2DF73499E82A75642AC823" | sudo apt-key add - 2>/dev/null; then
    echo "GPG key added"
    echo "Running apt-get update and installing sbt..."
    sudo apt-get update -qq && sudo apt-get install -y sbt
    echo "TASK3: sbt installed via apt"
    sbt --version
else
    echo "GPG key failed, trying direct deb download..."
    curl -sL https://github.com/sbt/sbt/releases/download/v1.9.9/sbt-1.9.9.tgz -o /tmp/sbt.tgz
    sudo tar -xzf /tmp/sbt.tgz -C /usr/local/
    sudo ln -sf /usr/local/sbt/bin/sbt /usr/local/bin/sbt
    echo "TASK3: sbt installed via tarball"
    sbt --version || echo "TASK3: sbt version check failed"
fi
echo "=== TASK 3 COMPLETE ==="

# ============================================================
# TASK 4: Run Spark test
# ============================================================
echo ""
echo "=== TASK 4: Run Spark test ==="
source /home/tapis/INT315_PROJECT/venv/bin/activate

cat > /tmp/spark_test.py << 'PYEOF'
import os
os.environ['JAVA_HOME'] = '/usr/lib/jvm/java-21-openjdk-amd64'
os.environ['SPARK_HOME'] = '/opt/spark'
from pyspark.sql import SparkSession
spark = SparkSession.builder \
    .appName("SparkTest") \
    .master("local[2]") \
    .config("spark.driver.memory", "1g") \
    .getOrCreate()
data = [("Alice", 1), ("Bob", 2), ("Carol", 3)]
df = spark.createDataFrame(data, ["name", "value"])
df.show()
count = df.count()
print(f"SUCCESS: Row count = {count}")
spark.stop()
PYEOF

JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 SPARK_HOME=/opt/spark python3 /tmp/spark_test.py
SPARK_EXIT=$?
if [ $SPARK_EXIT -eq 0 ]; then
    echo "TASK4: Spark test PASSED"
else
    echo "TASK4: Spark test FAILED with exit code $SPARK_EXIT"
fi
echo "=== TASK 4 COMPLETE ==="

# ============================================================
# TASK 5: Create requirements.txt
# ============================================================
echo ""
echo "=== TASK 5: Create requirements.txt ==="
source /home/tapis/INT315_PROJECT/venv/bin/activate
pip freeze > /home/tapis/INT315_PROJECT/requirements.txt
echo "TASK5: requirements.txt created"
wc -l /home/tapis/INT315_PROJECT/requirements.txt
echo "=== TASK 5 COMPLETE ==="

echo ""
echo "============================================="
echo "INT315 MILESTONE 2 - Setup Complete"
echo "Finished: $(date)"
echo "============================================="
echo "Log saved to: $LOGFILE"
