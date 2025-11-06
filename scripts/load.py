import logging
import os
import pandas as pd
from airflow.providers.mysql.hooks.mysql import MySqlHook 

logging.basicConfig(level=logging.INFO)

try:
    from config import settings
except ImportError:
    logging.error("Không thể import settings.py.")

TABLE_NAME = "github_repositories"
MYSQL_CONN_ID = "mysql_github_conn"

# 1. Định nghĩa hàm load
def load_data_to_mysql(ti):
    """
    Tải dữ liệu vào MySQL bằng kỹ thuật Bulk Loading (MySqlHook + executemany).
    """
    # 1. Kéo đường dẫn file đã transform từ Xcom
    transformed_data_path = ti.xcom_pull(task_ids="transform_data", key="return_value")
    
    if not transformed_data_path or not os.path.exists(transformed_data_path):
        raise FileNotFoundError(f"Không tìm thấy file path: {transformed_data_path}")
    
    # 2. Đọc dữ liệu từ file CSV
    df = pd.read_csv(transformed_data_path)

    # Lọc các cột dữ liệu cần thiết (CHẮC CHẮN PHẢI KHỚP VỚI CREATE TABLE)
    COLUMNS = [
        'id',
        'name',
        'owner_login',
        'stargazers_count',
        'fork_count', 
        'language',
        'created_at',
        'updated_at',
        'description',
        'url', 
        'star_fork_ratio'
    ]
    
    missing_cols = [col for col in COLUMNS if col not in df.columns]
    if missing_cols:
        logging.warning(f"Cảnh báo: Các cột sau bị thiếu trong DataFrame: {missing_cols}.")

    df_selected = df[COLUMNS]

    # 3. Chuyển từ dạng DataFrame sang List of tuples
    data_to_load = [tuple(x) for x in df_selected.values]

    # 4. Chuẩn bị câu lệnh INSERT
    placeholders = ', '.join(['%s'] * len(COLUMNS))
    column_names = ', '.join(COLUMNS)
    sql_insert = f"INSERT IGNORE INTO {TABLE_NAME} ({column_names}) VALUES ({placeholders})"

    # 5. Thực thi bulk loading
    mysql_hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)

    with mysql_hook.get_conn() as conn:
        with conn.cursor() as cursor:
            cursor.executemany(sql_insert, data_to_load)
            conn.commit()

    logging.info(f"Bulk Load thành công: {len(data_to_load)} bản ghi được tải vào {TABLE_NAME}.")
    return transformed_data_path