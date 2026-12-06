
# E-Commerce Data Pipeline (Medallion Architecture)

End-to-end data engineering pipeline that integrates the **Olist Brazilian E-Commerce dataset (Kaggle)** with a **Mock Orders/Customers API** and a **Currency Exchange API (Frankfurter)**, orchestrated by **Apache Airflow**, loaded into **SQL Server** using Bronze → Silver → Gold layers.


## Architecture

```mermaid
flowchart LR
    A[Olist CSV<br/>9 tables] --> B
    C[Mock API<br/>FastAPI + Faker] --> B
    D[Frankfurter API<br/>USD/EUR rates] --> B
    P[Producer] --> R[Redpanda] --> K[Consumer] --> B
    B[(Bronze<br/>raw)] --> S[(Silver<br/>cleaned + quarantine)]
    S --> G[(Gold<br/>Star Schema)]
    G --> M[Dashboard<br/>Metabase]
    AF{{Airflow}} -.orchestrates.-> B
    AF -.-> S
    AF -.-> G
```

## Dashboard

![E-Commerce Analytics Dashboard](docs/dashboard.png)

## Tech Stack

| Tool | Usage |
|------|-------|
| Docker Compose | Runs all services |
| SQL Server 2022 | Data warehouse (`ecommerce_dw`) |
| Apache Airflow 2.9.3 | Orchestration |
| FastAPI + Faker | Mock API |
| Python (pandas, SQLAlchemy, pyodbc) | ETL |

## Pipeline Layers

| DAG | Layer | Description |
|-----|-------|-------------|
| `dag_01` | Bronze | Loads 9 Olist CSV tables (~1.4M rows) |
| `dag_02` | Bronze | Incremental load from Mock API using a watermark |
| `dag_03` | Bronze | Daily USD/EUR exchange rates |
| `dag_04` | Silver | Cleaning, deduplication, quarantine (`silver.rejected_rows`), FX gap filling |
| `dag_05` | Gold | Star schema: `fact_orders` + `dim_customer/product/seller/date/currency` |
| `dag_06` | Quality | 7 data quality checks |
| `dag_00_master` | Master | Runs everything in order |

## Key Numbers

- 149,441 total customers in gold.dim_customer (50,009 rows in bronze.api_customers)
- 209,717 total rows in gold.fact_orders (100,014 rows in bronze.api_orders, order dates from 2016-09-04 to 2026-08-09 via date_key)
- 2,933 invalid records rejected into quarantine (silver.rejected_rows)
- Dimension counts: 32,951 products (gold.dim_product), 3,095 sellers (gold.dim_seller), 4,018 dates (gold.dim_date)
- Prices converted to USD/EUR using the rate at order time

## Design Decisions

- **EGP is not supported** by the Frankfurter API, so USD and EUR are used.
- **Rates after 2018-10-31**: the last available rate is applied for later orders.
- **Incremental loading**: watermark on `updated_at`, so only new/changed records are loaded.
- **Dirty data on purpose**: the Mock API injects ~4% bad records (negative price, null customer, invalid date, inconsistent status) plus duplicates, to demonstrate the Silver layer.

## How to Run

1. Download the Olist dataset from Kaggle and put the CSV files in `data/`.
2. Create your env file: `cp .env.example .env` and set real values.
3. Start everything:

```bash
docker compose up -d
```

4. Open Airflow at http://localhost:8080 (`admin` / `admin`) and trigger `dag_00_master`.

| Service | URL / Port |
|---------|-----------|
| Airflow | http://localhost:8080 |
| Mock API | http://localhost:8000/docs |
| SQL Server | `localhost:14330` (inside Docker: `sqlserver:1433`) |

To stop without losing data: `docker compose stop`

## Demo: Incremental Load

```bash
curl -X POST "http://localhost:8000/simulate/new-orders?n=[number of order]"
```

Then run `dag_00_master` and check:

```sql
SELECT COUNT(*) FROM gold.fact_orders;
```

## Author

Yousef Ahmed, Data Engineering Diploma graduation project.

## Streaming Demo

```bash
docker compose -f docker-compose.yml -f docker-compose.streaming.yml up -d redpanda
python3 stream/consumer.py   # terminal 1
python3 stream/producer.py   # terminal 2 (stop it before running the DAGs)
```
![E-Commerce Analytics Dashboard](docs/dashboard_after_stream.png)
## Azure Data Lake Storage Gen2 (Raw Archive)

Raw snapshots from project data sources are archived in Azure Data Lake Storage Gen2 (`ecommerc`) partitioned by run date (`YYYY-MM-DD`) via `datalake/upload_raw.py`:

* **`raw-olist/<YYYY-MM-DD>/`**: Raw Olist CSV datasets.
* **`raw-api/<YYYY-MM-DD>/`**: Extracted JSON payloads for `customers` and `orders`.
* **`raw-fx/<YYYY-MM-DD>/`**: Raw snapshot of `bronze.fx_rates` from SQL Server.

### Execution & Lifecycle
* Export `AZURE_STORAGE_CONNECTION_STRING` in the shell environment before running `python3 datalake/upload_raw.py` (never hardcode keys in repository files).
* Cloud storage resources can be provisioned on demand for testing or presentation preparation and torn down afterward to manage cost and security.
