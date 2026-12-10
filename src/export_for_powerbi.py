"""Export the Gold star schema to an Excel workbook (one Excel table per model table).

In Fabric the semantic model reads the Gold Delta tables directly (Direct Lake).
This workbook lets the same model be built in any Power BI workspace without a
Fabric capacity: upload it to the service, or open it in Power BI Desktop.
"""
import csv
from pathlib import Path

from openpyxl import Workbook
from pyspark.sql import functions as F
from openpyxl.utils import get_column_letter
from openpyxl.worksheet.table import Table, TableStyleInfo

from lakehouse import ROOT, get_spark, read_delta

OUT = ROOT / "powerbi" / "sales_analytics_gold.xlsx"

TABLES = {
    # model table name: (gold table, columns)
    "Sales": ("fact_sales", ["order_id", "line_no", "order_date", "date_key", "customer_key", "product_key", "channel_key", "store_code",
                             "qty", "gross_amount", "discount_amount", "net_revenue", "cogs", "gross_margin"]),
    "Returns": ("fact_returns", ["order_id", "return_date", "date_key", "customer_key", "product_key", "channel_key", "qty", "reason", "refund_amount"]),
    "Calendar": ("dim_date", ["date_key", "date", "year", "quarter", "month_number", "month_name", "year_month",
                              "weekday_number", "weekday_name", "is_weekend"]),
    "Product": ("dim_product", ["product_key", "sku", "product_name", "category", "subcategory", "price_band",
                                "list_price", "unit_cost", "launch_date", "is_new_2025"]),
    "Customer": ("dim_customer", ["customer_key", "customer_id", "country", "region", "segment", "signup_date",
                                  "first_order_date", "cohort_year"]),
    "Channel": ("dim_channel", ["channel_key", "channel", "channel_type"]),
}


def main():
    spark = get_spark()
    wb = Workbook()
    wb.remove(wb.active)
    for name, (gold, cols) in TABLES.items():
        df = read_delta(spark, "gold", gold)
        for dcol in ("order_date", "return_date"):  # real date column so the relationship to Calendar is on a date
            if dcol in cols:
                df = df.withColumn(dcol, F.to_date(F.col("date_key").cast("string"), "yyyyMMdd"))
        pdf = df.select(*cols).orderBy(cols[0]).toPandas()
        for c in pdf.columns:  # decimals -> float so Excel stores numbers
            if pdf[c].dtype == object and len(pdf) and type(pdf[c].iloc[0]).__name__ == "Decimal":
                pdf[c] = pdf[c].astype(float)
        ws = wb.create_sheet(name)
        ws.append(cols)
        for row in pdf.itertuples(index=False):
            ws.append(list(row))
        ref = f"A1:{get_column_letter(len(cols))}{len(pdf) + 1}"
        t = Table(displayName=name, ref=ref)
        t.tableStyleInfo = TableStyleInfo(name="TableStyleLight9", showRowStripes=True)
        ws.add_table(t)
        print(f"{name}: {len(pdf)} rows")
    OUT.parent.mkdir(parents=True, exist_ok=True)
    wb.save(OUT)
    csv_dir = ROOT / "data" / "gold_csv"  # same tables as CSV, used by the TMDL model's Power Query partitions
    csv_dir.mkdir(parents=True, exist_ok=True)
    for ws in wb.worksheets:
        with open(csv_dir / f"{ws.title}.csv", "w", newline="") as f:
            w = csv.writer(f)
            for row in ws.iter_rows(values_only=True):
                w.writerow(["" if v is None else (v.isoformat() if hasattr(v, "isoformat") else v) for v in row])
    print(f"Wrote {OUT} ({OUT.stat().st_size / 1e6:.1f} MB)")


if __name__ == "__main__":
    main()
