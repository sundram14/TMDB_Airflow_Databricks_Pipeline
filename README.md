Markdown
# TMDB End-to-End Automated Data Pipeline

An automated batch data engineering pipeline implementing the **Medallion Architecture (Bronze → Silver → Gold)**. Built with **Apache Airflow**, **AWS S3**, **Databricks (PySpark)**, and **Power BI**, the pipeline ingests daily top-rated movie data from the TMDB API, processes and models it in the cloud, and updates an interactive analytics dashboard.

---

## Architecture

```text
TMDB REST API
      │
      ▼
Apache Airflow (Docker Compose / WSL2)
  ├── Task 1: fetch_and_upload_tmdb_to_s3 (PythonOperator)
  └── Task 2: trigger_databricks_silver_gold (DatabricksRunNowOperator)
      │
      ▼
AWS S3 Data Lake (Bronze: Raw JSON)
      │
      ▼
Databricks Serverless Compute & PySpark (tmdb_bronze_to_gold_job)
  ├── Silver Layer: Cleaned, flattened, and deduplicated Parquet datasets
  └── Gold Layer: Analytics-ready tables (gold_movies, gold_movie_genres)
      │
      ▼
Microsoft Power BI Dashboard (KPIs, Trends & Interactive Slicers)
```

---

## Tech Stack

| Layer | Technologies |
| :--- | :--- |
| **Orchestration** | Apache Airflow (CeleryExecutor, PostgreSQL 13, Redis 7.2) |
| **Containerization** | Docker, Docker Compose, Windows WSL2 |
| **Storage (Data Lake)** | AWS S3 |
| **Data Processing** | Databricks, Apache Spark (PySpark) |
| **Visualization & BI** | Microsoft Power BI, DAX |
| **Language & Libraries** | Python, Requests, Boto3 |

---

## Medallion Architecture Workflow

1. **Bronze Layer (Ingestion):**
   Airflow runs `fetch_and_upload_tmdb_to_s3` to pull top-rated movie records from the TMDB API and store dated raw JSON snapshots in AWS S3.
2. **Silver Layer (Cleaning & Standardization):**
   Airflow triggers `tmdb_bronze_to_gold_job` on Databricks via `DatabricksRunNowOperator`. PySpark reads raw JSON files, handles nulls and duplicates, flattens nested genre arrays, enforces data types, and writes structured Parquet tables.
3. **Gold Layer (Analytics Modeling):**
   Curated business tables (`gold_movies` and `gold_movie_genres`) are created with `snapshot_date`, decade groupings, and rating categories (`Average`, `Good`, `Great`, `Masterpiece`) for fast BI reporting.

---

## Power BI Dashboard Highlights

* **Executive KPIs:** Total Movies (`10K`), Average Rating (`6.82`), Total Votes (`22M`), and dynamic pipeline freshness tracking via DAX:
  ```dax
  Last Pipeline Run = FORMAT(MAX(gold_movies[snapshot_date]), "dd MMM yyyy")
  ```
* **Interactive Analytics:**
  * Genre-based movie distribution bar chart and multi-select genre slicer
  * Decade-wise trend comparing movie volume against average ratings
  * Rating category breakdown donut chart (`Good`, `Great`, `Average`, `Masterpiece`)
  * Searchable movie catalogue table (`title`, `release_year`, `original_language`, `vote_average`, `vote_count`, `popularity`)

---

## Repository Structure

```text
tmdb_airflow_pipeline/
├── dags/
│   └── tmdb_to_s3_dag.py                        # Airflow DAG (tmdb_to_s3_pipeline)
├── databricks_notebook/
│   └── tmdb_s3_to_gold_pipeline.ipynb           # PySpark Bronze → Silver → Gold transformations
├── dashboard/
│   └── tmdb_dashboard.pbix                      # Power BI report connected to Gold tables
├── Dockerfile                                   # Custom Airflow image with required providers
├── docker-compose.yaml                          # Multi-container Airflow, Postgres & Redis setup
├── requirements.txt                             # Python dependencies
└── .gitignore                                   # Excludes .env, logs/, and local cache files
```

---

## Local Setup & Execution

### Prerequisites
* Docker Desktop (with WSL2 enabled on Windows)
* TMDB API Key
* AWS Account with an S3 Bucket and IAM credentials
* Databricks Workspace & Personal Access Token

### Steps

1. **Clone the repository**
   ```bash
   git clone [https://github.com/sundram14/](https://github.com/sundram14/)<your-repo-name>.git
   cd TMDB_Airflow_Databricks_Pipeline
   ```

2. **Create a `.env` file**
   Add your local Airflow UID and TMDB API credentials in a `.env` file at the project root (ignored by Git via `.gitignore`).

3. **Start the Airflow stack**
   ```bash
   docker compose up -d
   ```

4. **Configure Airflow Connections**
   Open the Airflow UI at `http://localhost:8085` and add the following connections under **Admin → Connections**:
   * `aws_default` — AWS Access Key ID, Secret Access Key, and Region
   * `databricks_default` — Databricks Workspace Host and Personal Access Token

5. **Run the pipeline & refresh dashboard**
   * Unpause and trigger `tmdb_to_s3_pipeline` in the Airflow UI.
   * Once both tasks succeed, open `dashboard/tmdb_dashboard.pbix` in Power BI Desktop and click **Home → Refresh** to view the latest snapshot.

---

## Author

**Sundram Kumar Thakur** — [GitHub](https://github.com/sundram14)
