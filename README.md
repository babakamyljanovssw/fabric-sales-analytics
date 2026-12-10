# Outdoor Retail Sales Analytics: Fabric lakehouse to Power BI

An end-to-end analytics build for a fictional outdoor-gear retailer. Messy raw exports land in a **medallion lakehouse** (Bronze, Silver, Gold) built with **PySpark and Delta Lake**. The Gold star schema feeds a **Power BI semantic model** with DAX measures and a two-page report.

The notebooks run as-is in a **Microsoft Fabric** lakehouse, where paths resolve to `Files/` and `Tables/`. They also run locally on Spark with Delta.

![Executive overview](docs/screenshots/01-executive-overview.png)

![Product and customer insight](docs/screenshots/02-product-customer-insight.png)

## Architecture

```mermaid
flowchart LR
    A[Raw exports<br/>CSV / JSON<br/>2 source systems] --> B[Bronze<br/>raw strings + lineage]
    B --> C[Silver<br/>typed, cleaned,<br/>deduplicated + DQ log]
    C --> D[Gold<br/>star schema<br/>Delta tables]
    D --> E[Semantic model<br/>relationships + DAX]
    E --> F[Power BI report]
```

| Layer | Notebook | What it does |
|---|---|---|
| Bronze | `notebooks/01_bronze_ingest.py` | Lands every source file as raw strings. Adds `_source_file` and `_ingested_at` lineage columns. |
| Silver | `notebooks/02_silver_clean.py` | Parses two date formats and maps 10 channel labels to 3. Removes re-sent duplicate orders and quarantines invalid lines. Writes a data-quality log. |
| Gold | `notebooks/03_gold_star_schema.py` | Builds the conformed dimensions and the Sales and Returns facts, with surrogate keys. Asserts that Gold revenue reconciles to Silver. |
| Serve | `src/export_for_powerbi.py` | Publishes the Gold tables for the semantic model, as an Excel workbook and as CSVs. |

### Data quality results (Silver)

| Rule | Rows |
|---|---|
| Duplicate orders removed (re-sent export batches) | 146 |
| Order lines quarantined (negative quantity) | 114 |
| Orphan returns (no matching sale) | 0 |

The pipeline reconciles **Gold net revenue to Silver to the cent** (12,546,617.24).

## Semantic model

The model is a star schema: two fact tables and four dimensions, with many-to-one, single-direction relationships.

```mermaid
erDiagram
    Calendar ||--o{ Sales : date_key
    Product  ||--o{ Sales : product_key
    Customer ||--o{ Sales : customer_key
    Channel  ||--o{ Sales : channel_key
    Calendar ||--o{ Returns : date_key
    Product  ||--o{ Returns : product_key
    Customer ||--o{ Returns : customer_key
    Channel  ||--o{ Returns : channel_key
```

- `Calendar` is marked as the date table, which enables the time-intelligence measures.
- Key columns are hidden, and month and weekday names sort by their numbers.
- The model definition is in TMDL under [`powerbi/SalesAnalytics.SemanticModel`](powerbi/SalesAnalytics.SemanticModel). It can be opened in Power BI Desktop (PBIP) or deployed to a Fabric workspace.

### DAX measures

There are 21 measures, in display folders. The full list is in [`powerbi/measures.dax`](powerbi/measures.dax).

| Folder | Measures |
|---|---|
| Sales | Revenue, Gross Sales, Discounts, Discount %, Orders, Units, Avg Order Value, Customers |
| Profit | Total COGS, Gross Margin, Gross Margin % |
| Returns | Refunds, Return Rate %, Revenue After Returns |
| Time intelligence | Revenue LY, Revenue YoY %, Revenue YTD, Gross Margin % LY, Gross Margin % Change |
| Customers | New Customers (uses `TREATAS` on first order date), Revenue per Customer |
| Ranking | Product Revenue Rank (`RANKX` over `ALLSELECTED`, so it ranks within the current filter, such as category) |

## Report

| Page | Shows |
|---|---|
| Executive overview | KPI cards (Revenue, YoY %, Gross Margin %, Orders, Avg Order Value, Return Rate %), monthly revenue against last year, and revenue by category, channel and region. Also YoY growth by subcategory. |
| Product & customer insight | A product league table with margin, return rate and rank. Also refunds by reason, new customers by month, and revenue per customer by segment. |

The year slicer is synced across both pages. In 2025 the data shows revenue of $6.96M (+24.5% YoY) at a 44.1% gross margin.

## Run it locally

You need Python 3.11 and Java 17.

```bash
python -m venv .venv && .venv/bin/pip install -r requirements.txt
./run_pipeline.sh
```

This generates the raw data with a fixed seed, so every run is reproducible. It then runs Bronze, Silver and Gold and writes `powerbi/sales_analytics_gold.xlsx` plus `data/gold_csv/`.

**In Microsoft Fabric:** upload the notebooks to a workspace with a lakehouse attached and run them in order. `src/lakehouse.py` detects Fabric and switches to `Files/bronze` and `Tables/<layer>_<name>`.

## About the data

All data is synthetic. It covers 36 products in 5 categories, 9,000 customers across 3 regions and 3 segments, about 29,500 orders and about 2,700 returns, from 2024 to 2025. Mixed date formats, inconsistent channel labels, duplicates and bad rows were added on purpose so that the cleaning steps have real work to do.
