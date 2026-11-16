#!/bin/bash
set -e

echo "=== TASK 1: Configure Spark environment ==="

# Create spark-env.sh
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
echo "spark-env.sh created"

# Create spark-defaults.conf
sudo tee /opt/spark/conf/spark-defaults.conf > /dev/null << 'DEFEOF'
spark.driver.extraJavaOptions   --add-opens java.base/sun.nio.ch=ALL-UNNAMED --add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.lang.reflect=ALL-UNNAMED --add-opens java.base/java.io=ALL-UNNAMED --add-opens java.base/java.util=ALL-UNNAMED
spark.executor.extraJavaOptions --add-opens java.base/sun.nio.ch=ALL-UNNAMED --add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.lang.reflect=ALL-UNNAMED --add-opens java.base/java.io=ALL-UNNAMED --add-opens java.base/java.util=ALL-UNNAMED
spark.driver.memory             1g
spark.executor.memory           1g
spark.sql.shuffle.partitions    8
spark.default.parallelism       8
DEFEOF
echo "spark-defaults.conf created"

# Create workers file
sudo tee /opt/spark/conf/workers > /dev/null << 'WRKEOF'
localhost
WRKEOF
echo "workers created"

echo "=== TASK 1 COMPLETE ==="

echo "=== TASK 2: Create venv and install Python dependencies ==="
cd /home/tapis/INT315_PROJECT
python3 -m venv venv
source venv/bin/activate
pip install --upgrade pip
pip install pyspark==3.5.9 pandas openpyxl streamlit plotly scikit-learn numpy matplotlib seaborn xlrd requests
echo "=== TASK 2 COMPLETE ==="

echo "=== TASK 5: Create requirements.txt ==="
source /home/tapis/INT315_PROJECT/venv/bin/activate
pip freeze > /home/tapis/INT315_PROJECT/requirements.txt
echo "requirements.txt created"
echo "=== TASK 5 COMPLETE ==="

echo "=== ALL TASKS DONE ==="
