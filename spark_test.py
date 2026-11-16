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
