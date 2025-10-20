from pyspark.sql import SparkSession
import sys
import os

spark = (
    SparkSession.builder
    .appName("show_parquet")
    .master("local[*]")
    .getOrCreate()
)

# Path inside the container where the compose mounts the host `./data` directory
path = "/app/data/diarios"

if not os.path.exists(path):
    print(f"Path does not exist inside container: {path}")
    sys.exit(1)

# find parquet files
parquet_files = []
for root, dirs, files in os.walk(path):
    for f in files:
        if f.endswith('.parquet') or f.endswith('.parquet.snappy') or f.endswith('.snappy.parquet'):
            parquet_files.append(os.path.join(root, f))

if not parquet_files:
    print("No parquet files found under", path)
    sys.exit(0)

print("Found parquet files:")
for p in parquet_files:
    print(p)

# read with spark
try:
    df = spark.read.parquet(path)
    print("Schema:")
    df.printSchema()
    print("Showing up to 50 rows:")
    df.show(50, truncate=False)
except Exception as e:
    print("Error reading parquet with Spark:", e)
    sys.exit(2)
