# 🚀 GitHub Data Pipeline (ETL) Orchestrated by Apache Airflow

## 🧩 Project Overview

This is an **end-to-end Data Engineering project** designed to build a reliable and scalable **ETL (Extract, Transform, Load)** pipeline.  
It focuses on collecting trending repository data related to **Data Engineering**, **Python**, and **MLOps** from the **GitHub API** and storing the structured results in a **MySQL Data Warehouse**.

The pipeline is fully orchestrated using **Apache Airflow on Docker**, emphasizing performance optimization (**Bulk Loading**) and automated **Data Quality (DQ)** checks.

---

## 🎯 Key Achievements & Technologies

| Feature | Technology / Technique | Highlight |
|----------|------------------------|------------|
| **Orchestration** | Apache Airflow 2+ | Used to define and schedule the DAG, managing data flow via XComs. |
| **Performance** | `MySqlHook.executemany` | Implemented Bulk Loading for high-speed insertion into MySQL, significantly reducing load time. |
| **Data Quality** | `SQLValueCheckOperator`, `SQLThresholdCheckOperator` | Automated checks for data integrity (e.g., `NOT NULL` on `id`) and completeness (minimum row count > 50). |
| **Transformation** | Pandas | Cleans raw JSON data, handles missing values, and performs feature engineering (e.g., calculating `star_fork_ratio`). |
| **Data Modeling** | `SQLExecuteQueryOperator` | Aggregates cleaned data into a summary table (`github_language_summary`) optimized for BI analysis. |
| **Environment** | Docker, Docker Compose | Full environment setup including Airflow (Scheduler, Webserver) and MySQL database. |

---

## 🏗️ Architecture and Data Flow (ELT)

The pipeline is implemented as an **Airflow Directed Acyclic Graph (DAG)** with the following sequence:

1. **Extract (`extract_github_repos`)**  
   Fetches repository data from the GitHub API and saves the raw JSON data to `/temp_data`.

2. **Transform (`transform_data`)**  
   Reads the raw JSON, uses Pandas for cleaning, type conversion, and feature engineering.  
   Saves the cleaned data as CSV to `/temp_data`.

3. **Load (`load_to_mysql`)**  
   Performs a high-performance Bulk Load of the transformed CSV data into the `github_repositories` table in MySQL.

4. **Data Quality Checks**
   - `check_min_row_count`: Validates data volume using `SQLThresholdCheckOperator`.  
   - `check_for_null_ids`: Validates data integrity using `SQLValueCheckOperator`.

5. **Data Modeling (`create_aggregate_table`)**  
   Executes an SQL query to aggregate and create a permanent summary table for analysis.

---

## 💾 Project Setup (Using Docker Compose)

### 🧱 Prerequisites

- Docker and Docker Compose installed.
- A **GitHub Personal Access Token** with `public_repo` scope.

---

### 1. Configuration (`.env` file)

Create a file named `.env` in the project root directory and fill in your credentials.  
This file is ignored by Git for security.

```ini
# .env file content

# GitHub Token (Required for higher rate limits)
GITHUB_TOKEN=your_personal_github_token_here

# MySQL Configuration (Used for Airflow Connections)
MYSQL_HOST=mysql_db
MYSQL_DATABASE=github_data_warehouse
MYSQL_USER=dockeruser
MYSQL_PASSWORD=your_secure_mysql_password
```

---

### 2. Run the Environment

Build the Docker image and start the Airflow and MySQL services:

```bash
docker-compose up -d --build
```

---

### 3. Setup Airflow Connection

You must configure the **MySQL Connection** in the Airflow UI (`http://localhost:8080`) before running the DAG:

| Field | Value |
|--------|--------|
| **Conn Id** | `mysql_github_conn` |
| **Host** | `mysql_db` (Matches the service name in `docker-compose.yaml`) |
| **Schema** | `github_data_warehouse` |
| **Login** | `dockeruser` |
| **Password** | Your defined password from the `.env` file |

---

### 4. Run the DAG

1. Access the Airflow UI at [http://localhost:8080](http://localhost:8080)  
2. Find the DAG named **`github_etl_pipeline`**  
3. Set the DAG to **On**  
4. Manually trigger the DAG to start the data extraction process  

---

## 📁 Repository Structure

```
github_etl_pipeline/
├── dags/
│   └── github_etl_dag.py     # Airflow DAG definition
├── scripts/
│   ├── extract.py            # GitHub API extraction logic
│   ├── transform.py          # Pandas cleaning and feature engineering
│   └── load.py               # MySQL Bulk Loading logic
├── config/
│   ├── settings.py           # Public settings (reads from .env)
│   └── schema.py             # Data schema and required columns
├── .env                      # PRIVATE: Credentials (Ignored by Git)
├── .gitignore                # Defines files/folders to be excluded
├── docker-compose.yaml       # Defines Airflow and MySQL services
└── README.md                 # Project documentation (this file)
```

---

## 🧠 Notes

- The `.env` file must never be committed to GitHub (already listed in `.gitignore`).  
- Use **Airflow Variables** or **Connections** for sensitive credentials if deploying to production.  
- Designed for **local orchestration**, but can be easily extended to cloud platforms (AWS, GCP, etc.).

---

## 🌟 Future Improvements

- Migrate MySQL to **Amazon RDS** or **Google Cloud SQL**
- Integrate **dbt** for data modeling
- Deploy Airflow to **AWS ECS / MWAA**
- Add visualization layer (e.g., **Streamlit** or **Metabase**)

---

✅ **Author:** *Akari*  
📆 **Version:** 1.0  
📚 **Tags:** `#DataEngineering` `#ApacheAirflow` `#ETL` `#Docker` `#MySQL` `#GitHubAPI`
