# %% [markdown]
# # 03 · Gold: star schema for the Power BI semantic model
# Facts at order-line grain plus conformed dimensions with integer surrogate keys.
#
# | Table | Grain |
# |---|---|
# | fact_sales | one row per completed order line |
# | fact_returns | one row per returned item |
# | dim_date | one row per calendar day |
# | dim_product, dim_customer, dim_channel | one row per member |

# %%
import sys
from pathlib import Path

sys.path.insert(0, str(Path.cwd().parent / "src") if Path.cwd().name == "notebooks" else "src")

from pyspark.sql import Window
from pyspark.sql import functions as F

from lakehouse import get_spark, read_delta, write_delta

spark = get_spark()
orders = read_delta(spark, "silver", "orders")
lines = read_delta(spark, "silver", "order_lines")
products = read_delta(spark, "silver", "products")
customers = read_delta(spark, "silver", "customers")
returns = read_delta(spark, "silver", "returns")

# %% dim_date
dim_date = (
    spark.sql("SELECT explode(sequence(to_date('2024-01-01'), to_date('2025-12-31'), interval 1 day)) AS date")
    .withColumn("date_key", F.date_format("date", "yyyyMMdd").cast("int"))
    .withColumn("year", F.year("date"))
    .withColumn("quarter", F.concat(F.lit("Q"), F.quarter("date")))
    .withColumn("month_number", F.month("date"))
    .withColumn("month_name", F.date_format("date", "MMM"))
    .withColumn("year_month", F.date_format("date", "yyyy-MM"))
    .withColumn("weekday_number", F.dayofweek("date"))
    .withColumn("weekday_name", F.date_format("date", "EEE"))
    .withColumn("is_weekend", F.dayofweek("date").isin(1, 7))
)
write_delta(dim_date, "gold", "dim_date")

# %% dim_product
w = Window.orderBy("category", "subcategory", "product_name")
dim_product = (
    products.withColumn("product_key", F.row_number().over(w))
    .withColumn("is_new_2025", F.year("launch_date") == 2025)
    .withColumn("price_band", F.when(F.col("list_price") < 50, "Under $50")
                .when(F.col("list_price") < 150, "$50-149")
                .when(F.col("list_price") < 300, "$150-299").otherwise("$300+"))
)
write_delta(dim_product, "gold", "dim_product")

# %% dim_channel
dim_channel = spark.createDataFrame(
    [(1, "Online", "Direct"), (2, "Retail Store", "Direct"), (3, "Marketplace", "Partner")],
    "channel_key int, channel string, channel_type string",
)
write_delta(dim_channel, "gold", "dim_channel")

# %% dim_customer (with first-order cohort)
completed = orders.filter(~F.col("is_cancelled"))
first_order = completed.groupBy("customer_id").agg(F.min("order_date").alias("first_order_date"))
dim_customer = (
    customers.join(first_order, "customer_id", "inner")
    .withColumn("customer_key", F.row_number().over(Window.orderBy("customer_id")))
    .withColumn("cohort_year", F.year("first_order_date"))
)
write_delta(dim_customer, "gold", "dim_customer")

# %% fact_sales
fact_sales = (
    lines.join(completed, "order_id")
    .join(dim_product.select("sku", "product_key", "unit_cost"), "sku")
    .join(dim_customer.select("customer_id", "customer_key"), "customer_id")
    .join(dim_channel.select("channel", "channel_key"), "channel")
    .select(
        "order_id", "line_no",
        F.date_format("order_date", "yyyyMMdd").cast("int").alias("date_key"),
        "customer_key", "product_key", "channel_key", "store_code", "qty",
        (F.col("qty") * F.col("unit_price")).cast("decimal(14,2)").alias("gross_amount"),
        (F.col("qty") * F.col("unit_price") * F.col("discount_pct")).cast("decimal(14,2)").alias("discount_amount"),
        (F.col("qty") * F.col("unit_price") * (1 - F.col("discount_pct"))).cast("decimal(14,2)").alias("net_revenue"),
        (F.col("qty") * F.col("unit_cost")).cast("decimal(14,2)").alias("cogs"),
    )
    .withColumn("gross_margin", (F.col("net_revenue") - F.col("cogs")).cast("decimal(14,2)"))
)
write_delta(fact_sales, "gold", "fact_sales")

# %% fact_returns (refund at the net price paid)
fact_returns = (
    returns.join(lines.select("order_id", "sku", "unit_price", "discount_pct"), ["order_id", "sku"])
    .join(completed.select("order_id", "customer_id", "channel"), "order_id")
    .join(dim_product.select("sku", "product_key"), "sku")
    .join(dim_customer.select("customer_id", "customer_key"), "customer_id")
    .join(dim_channel.select("channel", "channel_key"), "channel")
    .select(
        "order_id",
        F.date_format("return_date", "yyyyMMdd").cast("int").alias("date_key"),
        "customer_key", "product_key", "channel_key", "qty", "reason",
        (F.col("qty") * F.col("unit_price") * (1 - F.col("discount_pct"))).cast("decimal(14,2)").alias("refund_amount"),
    )
)
write_delta(fact_returns, "gold", "fact_returns")

# %% Row counts and a reconciliation check
for t in ["dim_date", "dim_product", "dim_channel", "dim_customer", "fact_sales", "fact_returns"]:
    print(t, read_delta(spark, "gold", t).count())

silver_net = lines.join(completed, "order_id").agg(F.sum(F.col("qty") * F.col("unit_price") * (1 - F.col("discount_pct")))).first()[0]
gold_net = read_delta(spark, "gold", "fact_sales").agg(F.sum("net_revenue")).first()[0]
assert abs(float(silver_net) - float(gold_net)) < 1, (silver_net, gold_net)
print(f"Reconciled net revenue: {float(gold_net):,.2f}")
