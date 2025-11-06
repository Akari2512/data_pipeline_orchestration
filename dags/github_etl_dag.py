from __future__ import annotations

import pendulum
from airflow.models.dag import DAG 
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLValueCheckOperator, SQLThresholdCheckOperator, SQLExecuteQueryOperator

# 1. Import các hàm ETL từ scripts
from scripts.extract import fetch_and_save_repos
from scripts.transform import transform_data
from scripts.load import load_data_to_mysql

# 2. Định nghĩa các tham số cho DAG
default_args = {
    "owner" : "airflow",
    "depends_on_past" : False,
    "email" : "quangng2512@gmail.com",
    "email_on_failure" : False,
    "email_on_retry" : False,
    "retries" : 1,
}

# 3. Định nghĩa DAG
with DAG(
    dag_id = "github_etl_pipeline",
    default_args = default_args,
    description = "Pipeline thu thập và tải dữ liệu Github Repositories liên quan đến Data Engineer.",
    start_date = pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule = "0 0 * * *", # Chạy mỗi ngày vào lúc 00:00 UTC
    catchup = False,
    tags = ["etl", "github", "data_engineer"],
) as dag:
    # 4. Định nghĩa các task

    # Task 1: Extraction (hàm fetch_and_save_repos)
    # Sử dụng Xcom để đẩy đường dẫn file dữ liệu thô (raw_data_path)
        extract_task = PythonOperator(
            task_id = "extract_github_repos",
            python_callable = fetch_and_save_repos,
        )

    # Task 2: Transform (hàm transform_data)
    # Hàm này sử dụng pull để kéo dữ liệu thô về và push để đẩy đường dẫn CSV sau khi transform (transform_data_path)
        transform_task = PythonOperator(
            task_id = "transform_data",
            python_callable = transform_data,
        )

    # Task 3: Load (hàm load_data_to_mysql)
    # Hàm này sử dụng pull để kéo dữ liệu đã transform về và load vào MySQL trên Docker
        # Tạo bảng chuẩn bị cho bulk load
        create_table_task = SQLExecuteQueryOperator(
             task_id='create_table_if_not_exists',
             conn_id='mysql_github_conn',
             sql = [
                  """CREATE TABLE IF NOT EXISTS github_repositories(
                  id BIGINT NOT NULL,
                  name VARCHAR(255),
                  owner_login VARCHAR(50),
                  stargazers_count INT,
                  language VARCHAR(255),
                  created_at DATETIME,
                  updated_at DATETIME,
                  description TEXT,
                  url VARCHAR(255),
                  star_fork_ratio FLOAT,
                  PRIMARY KEY (id)
                  );
                  """
             ]
        )

        load_task = PythonOperator(
            task_id = "load_to_mysql",
            python_callable = load_data_to_mysql
        )

    # Task 4: Kiểm tra chất lượng dữ liệu 

    # Kiểm tra số lượng bản ghi tối thiểu
        check_min_row_count = SQLThresholdCheckOperator(
            task_id = "check_min_row_count",
            conn_id="mysql_github_conn",
            sql="SELECT COUNT(*) FROM github_repositories",
            min_threshold=50,
            max_threshold=999999999,
        )
    
    # Kiểm tra NULL/Tính duy nhất
        check_null_id = SQLValueCheckOperator(
             task_id = "check_for_null_ids",
             conn_id="mysql_github_conn",
             sql="SELECT COUNT(*) FROM github_repositories WHERE id IS NULL OR id = ''",
             pass_value=0,
        )

    # Data Modeling - Tạo bảng summary (dựa theo language và số stargazer)
        create_aggregate_table = SQLExecuteQueryOperator(
             task_id = "create_aggregate_table",
             conn_id= "mysql_github_conn",

             sql = [
                  """
                  /*Xóa bảng nếu đã tồn tại*/
                  DROP TABLE IF EXISTS github_language_summary;
                  
                  /*Tạo lại bảng tổng hợp*/
                  CREATE TABLE github_language_summary AS
                  SELECT 
                    language,
                    COUNT(id) AS total_repos,
                    SUM(stargazers_count) AS total_stars_count
                  FROM github_repositories
                  WHERE language IS NOT NULL AND language != 'N/A'
                  GROUP BY 1
                  ORDER BY total_stars_count DESC"""
             ],
             autocommit=True,
             trigger_rule='all_success'
        )


    # 5. Thiết lập thứ tự thực hiện của các task
        # Luồng 1: ETL cơ bản
        extract_task >> transform_task >> create_table_task >> load_task >> [check_min_row_count, check_null_id] >> create_aggregate_table