"""Small helper so the same notebook code runs in Microsoft Fabric and locally.

In a Fabric notebook `spark` already exists and tables live in the attached
Lakehouse. Locally we start Spark with Delta Lake and keep tables under data/.
"""
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
IN_FABRIC = "FABRIC_RUNTIME" in os.environ or Path("/lakehouse/default").exists()


def get_spark():
    from pyspark.sql import SparkSession

    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    from delta import configure_spark_with_delta_pip

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)  # workers use the same Python as the driver

    builder = (
        SparkSession.builder.appName("fabric-sales-analytics")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def raw_path(name: str) -> str:
    """Raw files: Lakehouse Files/bronze in Fabric, data/bronze locally."""
    return f"Files/bronze/{name}" if IN_FABRIC else str(ROOT / "data" / "bronze" / name)


def table_path(layer: str, name: str) -> str:
    """Delta tables: Lakehouse Tables in Fabric, data/<layer> locally."""
    return f"Tables/{layer}_{name}" if IN_FABRIC else str(ROOT / "data" / layer / name)


def write_delta(df, layer: str, name: str):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(table_path(layer, name))
    return df


def read_delta(spark, layer: str, name: str):
    return spark.read.format("delta").load(table_path(layer, name))
