# FinTech Market & FX Lakehouse — Databricks PySpark & Delta Lake



An end-to-end **Databricks Unity Catalog** Medallion Lakehouse that ingests live multi-currency foreign exchange rates ([Frankfurter FX API](https://frankfurter.dev/)) and 24/7 digital asset market data ([CoinGecko Demo API](https://www.coingecko.com/en/api)) via **PySpark**, resolves banking-day vs. 24/7 calendar mismatches using **Last Observation Carried Forward (LOCF)** weekend forward-filling, enforces **idempotent Delta `MERGE INTO`** upserts with **Liquid Clustering**, validates outputs with **5 fail-loud PySpark Data Quality gates**, and serves a published **Databricks AI/BI Dashboard** — all on **$0 Databricks Free Edition** compute.



## Architecture & Orchestration



```mermaid

flowchart LR

    FX["Frankfurter FX API<br/>(USD -> CAD, EUR, GBP, JPY, CHF)<br/>256 ECB Business Days"] --> B["01_bronze_ingestion<br/>Unity Catalog Volume + 3 Raw Delta Tables<br/>(32.6s)"]

    CG["CoinGecko Demo API<br/>(BTC, ETH, SOL, XRP, ADA)<br/>366 Daily Points × 5 Assets"] --> B

    B --> S["02_silver_cleaning<br/>PySpark from_json · Calendar Spine + LOCF<br/>Idempotent Delta MERGE INTO (32.7s)"]

    S --> G["03_gold_analytics<br/>Multi-Currency Valuation · 7d/30d Volatility<br/>Liquid Clustering (20.4s)"]

    G --> DQ["04_dq_checks<br/>5 Fail-Loud PySpark Assertions<br/>(9.6s)"]

    DQ --> BI["Databricks AI/BI Dashboard<br/>30d Volatility · Multi-Currency Trend · Risk/Return"]

```



### Verified 4-Task Databricks Serverless Workflow (`1m 37s` End-to-End)
![images/workflow_dag.png](images/workflow_dag.png)







### FinTech Multi-Currency & Risk Monitor Dashboard
![images/fintech_dashboard.png](images/fintech_dashboard.png)







## Medallion Data Model & Verified Row Counts



| Layer | Unity Catalog Table | Grain | Key Engineering Patterns | Verified Rows |

| :--- | :--- | :--- | :--- | ---: |

| **Bronze** | `bronze.fx_rates_raw` | 1 raw JSON payload / run | Immutable raw JSON landing in Unity Catalog Volume (`/Volumes/fintech_market/bronze/raw_api/`) + Delta table | 256 FX days |

| **Bronze** | `bronze.crypto_markets_raw` | 1 market snapshot / run | Rate-limited REST ingestion with exponential backoff (`429`/`5xx`) | 5 assets |

| **Bronze** | `bronze.crypto_history_raw` | 1 JSON payload / asset / run | 365-day historical prices, market caps, and 24h volumes | 5 × 366 pts |

| **Silver** | `silver.crypto_assets` | 1 row per asset | `F.from_json` parsing, `DECIMAL(18,6)` / `DECIMAL(20,2)` casting, Delta `MERGE INTO` | 5 |

| **Silver** | `silver.crypto_daily_prices` | 1 row per `(asset_id, price_date)` | `F.arrays_zip` + `F.explode`, intraday deduplication (`row_number() == 1`), `CLUSTER BY (asset_id, price_date)` | 1,825 |

| **Silver** | `silver.fx_rates_daily` | 1 row per `(rate_date, target_currency)` | Continuous calendar spine + `F.last(..., ignorenulls=True)` LOCF forward-fill (**550 weekend/holiday rows filled**) | 1,825 |

| **Gold** | `gold.fact_asset_daily_multicurrency` | 1 row per `(asset_id, price_date)` | Multi-currency conversion (`USD`, `CAD`, `EUR`, `GBP`), daily % return, 7d/30d moving averages, 7d/30d rolling volatility, 30d drawdown | 1,825 |

| **Gold** | `gold.asset_risk_return_summary` | 1 row per asset | 365-day total return, annualized volatility (`stddev × √365`), return-to-risk ratio, max 30d drawdown, basket market-cap share | 5 |



## Automated Fail-Loud Data Quality Gates (`04_dq_checks`)



Every Workflow run executes 5 fail-loud PySpark assertions that raise a `RuntimeError` on any violation:



| Gate | Validation Rule | Verified Result |

| :--- | :--- | :--- |

| `silver_crypto_unique_pk` | Zero duplicate `(asset_id, price_date)` keys in `silver.crypto_daily_prices` | `PASS` (1,825 total / 1,825 distinct) |

| `silver_fx_zero_gaps` | Zero null or `<= 0` FX rates after LOCF weekend forward-fill | `PASS` (0 invalid rows) |

| `gold_daily_reconciliation` | Exact `1:1` Silver-to-Gold row match & zero null CAD/EUR/GBP prices | `PASS` (1,825 = 1,825, 0 nulls) |

| `gold_fx_conversion_accuracy` | Exact `DECIMAL` check: `ABS(price_cad - ROUND(price_usd * usd_to_cad, 4)) <= 0.01` | `PASS` (0 drift rows) |

| `gold_basket_share_completeness` | All 5 assets present & market-cap shares sum to ~100% | `PASS` (5 assets, 99.99%) |



## Key Engineering Decisions

- **Solving the Banking-Day vs. 24/7 Calendar Mismatch:** ECB FX rates publish only on weekdays (~256 days/year), whereas crypto trades 365 days/year. A naive `INNER JOIN` drops ~28% of weekend trading days. Generating a continuous calendar spine and applying **LOCF (`F.last(..., ignorenulls=True)`)** forward-fills all **550 weekend/holiday currency rows** while flagging them via `is_forward_filled = true`.

- **Idempotent Delta `MERGE INTO` + Liquid Clustering:** Silver tables upsert on composite business keys (`(asset_id, price_date)` and `(rate_date, target_currency)`) with `clusterBy`, guaranteeing re-runs never create duplicate rows.

- **Exact Financial Precision:** All prices, FX rates, market caps, and converted multi-currency valuations use `DECIMAL(18,6)` / `DECIMAL(18,4)` / `DECIMAL(20,2)` instead of floating-point `DOUBLE` to eliminate rounding drift.

- **Zero-Secret Git Hygiene:** CoinGecko Demo API credentials are passed via Databricks Job Parameters / Widgets (`coingecko_api_key`) rather than hardcoded in notebooks.



## Repository Structure



```text

fintech-market-fx-databricks-lakehouse/

├── images/

│   ├── workflow_dag.png          # 4-task Databricks Serverless Workflow run (1m 37s)

│   └── fintech_dashboard.png     # Published Databricks AI/BI Dashboard

├── 01_bronze_ingestion.py        # Multi-API ingestion -> Unity Catalog Volume & Bronze Delta

├── 02_silver_cleaning.py         # PySpark JSON parsing, LOCF FX forward-fill & Delta MERGE

├── 03_gold_analytics.py          # Multi-currency valuations, 7d/30d rolling volatility & risk summary

├── 04_dq_checks.py               # 5 fail-loud PySpark Data Quality assertions

└── README.md

```



## Quickstart (Databricks Free Edition)



### 1. Prerequisites

- A Databricks Free Edition workspace with **Unity Catalog** and **Serverless** compute.

- A free Demo API key from [CoinGecko API](https://www.coingecko.com/en/api) ([Frankfurter FX API](https://frankfurter.dev/) requires no key).



### 2. Create Unity Catalog Objects

Run once in the Databricks SQL Editor:

```sql

CREATE CATALOG IF NOT EXISTS fintech_market;

CREATE SCHEMA  IF NOT EXISTS fintech_market.bronze;

CREATE SCHEMA  IF NOT EXISTS fintech_market.silver;

CREATE SCHEMA  IF NOT EXISTS fintech_market.gold;

CREATE VOLUME  IF NOT EXISTS fintech_market.bronze.raw_api;

```



### 3. Import & Run the Pipeline

1. In Databricks, add this repo via **Workspace → Create → Git folder** (`https://github.com/Najmdeen/fintech-market-fx-databricks-lakehouse.git`).

2. Create a 4-task **Databricks Workflow** on Serverless compute (`01_bronze_ingestion` → `02_silver_cleaning` → `03_gold_analytics` → `04_dq_checks`), passing `coingecko_api_key` as a Job Parameter on Task 1.

3. Trigger **Run now** to populate Bronze, Silver, and Gold Delta tables and verify all 5 Data Quality gates.



---



*Built by [Najeemdeen Lamidi](https://github.com/Najmdeen)*

