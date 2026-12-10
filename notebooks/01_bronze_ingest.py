# %% [markdown]
# # 01 · Bronze: land raw exports as Delta tables
# Raw files are loaded as-is (every column a string) with lineage columns, so
# nothing is lost and any later fix can be replayed from Bronze.

# %%
import sys
from pathlib import Path

sys.path.insert(0, str(Path.cwd().parent / "src") if Path.cwd().name == "notebooks" else "src")

from pyspark.sql import functions as F

from lakehouse import get_spark, raw_path, write_delta

spark = get_spark()

SOURCES = {
    "orders": ("csv", "orders.csv"),
    "order_lines": ("json", "order_lines.jsonl"),
    "products": ("csv", "products.csv"),
    "customers": ("csv", "customers.csv"),
    "returns": ("csv", "returns.csv"),
}

# %%
counts = {}
for table, (fmt, file_name) in SOURCES.items():
    reader = spark.read.option("header", True).option("inferSchema", False) if fmt == "csv" else spark.read
    df = reader.format(fmt).load(raw_path(file_name))
    df = df.select([F.col(c).cast("string").alias(c) for c in df.columns])  # Bronze keeps raw text
    df = df.withColumn("_source_file", F.lit(file_name)).withColumn("_ingested_at", F.current_timestamp())
    write_delta(df, "bronze", table)
    counts[table] = df.count()

print("Bronze row counts:", counts)
