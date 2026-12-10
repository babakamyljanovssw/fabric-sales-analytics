# %% [markdown]
# # 02 · Silver: clean, type and validate
# - parse two date formats coming from two source systems
# - map 10 inconsistent channel labels to 3 channels
# - remove duplicate order rows from re-sent export batches
# - move invalid lines (negative quantity) to a quarantine table
# - keep a data-quality log of every rule

# %%
import sys
from pathlib import Path

sys.path.insert(0, str(Path.cwd().parent / "src") if Path.cwd().name == "notebooks" else "src")

from pyspark.sql import Window
from pyspark.sql import functions as F

from lakehouse import get_spark, read_delta, write_delta

spark = get_spark()
dq = []  # (rule, table, rows_affected)

# %% Orders
orders_raw = read_delta(spark, "bronze", "orders")
channel_map = {
    "online": "Online", "web": "Online",
    "store": "Retail Store", "retail": "Retail Store",
    "marketplace": "Marketplace", "amazon mp": "Marketplace",
}
mapping = F.create_map(*[F.lit(x) for kv in channel_map.items() for x in kv])

orders = (
    orders_raw
    .withColumn("order_date", F.coalesce(F.to_date("order_date", "yyyy-MM-dd"), F.to_date("order_date", "dd/MM/yyyy")))
    .withColumn("channel", mapping[F.lower(F.trim("channel"))])
    .withColumn("store_code", F.upper(F.trim("store_code")))
    .withColumn("is_cancelled", F.col("status") == F.lit("Cancelled"))
    .drop("_source_file", "_ingested_at")
)
unmapped = orders.filter(F.col("channel").isNull() | F.col("order_date").isNull()).count()
assert unmapped == 0, f"{unmapped} orders with unknown channel or unparseable date"

before = orders.count()
orders = orders.dropDuplicates(["order_id"])
dq.append(("remove duplicate orders", "orders", before - orders.count()))
write_delta(orders, "silver", "orders")

# %% Order lines
lines = (
    read_delta(spark, "bronze", "order_lines")
    .select(
        "order_id",
        F.col("line_no").cast("int").alias("line_no"),
        "sku",
        F.col("qty").cast("int").alias("qty"),
        F.col("unit_price").cast("decimal(12,2)").alias("unit_price"),
        F.col("discount_pct").cast("decimal(5,4)").alias("discount_pct"),
    )
    .dropDuplicates(["order_id", "line_no"])
)
bad = lines.filter((F.col("qty") <= 0) | F.col("unit_price").isNull())
dq.append(("quarantine lines with qty <= 0", "order_lines", bad.count()))
write_delta(bad.withColumn("dq_reason", F.lit("non-positive quantity")), "silver", "order_lines_quarantine")
write_delta(lines.subtract(bad), "silver", "order_lines")

# %% Products, customers, returns
products = read_delta(spark, "bronze", "products").select(
    "sku", F.trim("product_name").alias("product_name"), "category", "subcategory",
    F.col("unit_cost").cast("decimal(12,2)").alias("unit_cost"),
    F.col("list_price").cast("decimal(12,2)").alias("list_price"),
    F.to_date("launch_date").alias("launch_date"),
)
write_delta(products, "silver", "products")

customers = read_delta(spark, "bronze", "customers").select(
    "customer_id", F.to_date("signup_date").alias("signup_date"), "country", "region", "segment"
)
write_delta(customers, "silver", "customers")

returns = read_delta(spark, "bronze", "returns").select(
    "order_id", "sku", F.to_date("return_date").alias("return_date"), F.col("qty").cast("int").alias("qty"), "reason"
)
orphans = returns.join(read_delta(spark, "silver", "order_lines"), ["order_id", "sku"], "left_anti")
dq.append(("drop returns without a matching sale", "returns", orphans.count()))
write_delta(returns.join(orphans, ["order_id", "sku", "return_date", "qty", "reason"], "left_anti"), "silver", "returns")

# %% Data-quality log
dq_df = spark.createDataFrame(dq, "rule string, table string, rows_affected long").withColumn("run_at", F.current_timestamp())
write_delta(dq_df, "silver", "dq_log")
dq_df.show(truncate=False)
