import json
import os 
import logging
import pandas as pd
import datetime
from config.schema import REPOISITORY_SCHEMA, REQUIRED_COLUMNS

# Cấu hình Logging
logging.basicConfig(level=logging.INFO)

# 1. Định nghĩa hàm chính của transform.py
def transform_data(**kwargs):
    """
    Đọc dữ liệu thô từ file JSON, làm sạch và lưu lại dưới dạng CSV.
    """
    ti = kwargs.get("ti")

    # 2. Đọc đường dẫn file thô từ Xcom 
    # Lấy đường dẫn thô từ Task Extraction
    raw_file_path = ti.xcom_pull(task_ids='extract_github_repos', key='return_value')

    if not raw_file_path:
        logging.error("Không tìm thấy đường dẫn file thô từ Xcom. Dừng quá trình transform.")
        return None
    
    logging.info(f"Đang đọc dữ liệu thô từ : {raw_file_path}")

    # 3. Đọc dữ liệu JSON
    try:
        # Đọc file JSON và chuyển đổi trực tiếp thành DataFrame
        df = pd.read_json(raw_file_path)
    except Exception as e:
        logging.error(f"Lỗi khi đọc file JSON: {e}")
        ti.xcom_push(key='transformed_data_path', value="")
        return
    
    # 4. Logic chuyển đổi
    logging.info(f"Tổng số bản ghi ban đầu : {len(df)}")

    # 4.1. Đổi tên cột để chuẩn bị cho ingest sau này
    df_transformed = df[[col for col in REPOISITORY_SCHEMA.keys() if col in df.columns]].copy()
    
    # 4.2. Xử lý giá trị thiếu
    df_transformed['description'] = df_transformed['description'].fillna("No description")
    df_transformed['language'] = df_transformed['language'].fillna('N/A')

    # 4.3. Chuyển đổi kiểu dữ liệu ngày tháng thành định dạng ISO
    for col, dtype in REPOISITORY_SCHEMA.items():
        if col in df_transformed.columns:
            if 'datetime' in dtype:
                df_transformed[col] = pd.to_datetime(df_transformed[col], errors='coerce')
            elif 'int' in dtype or 'float' in dtype:
                df_transformed[col] = pd.to_numeric(df_transformed[col], errors='coerce')

    # 4.4. Tạo thêm cột tỉ lệ star/fork
    if 'stargazers_count' in df_transformed.columns and 'fork_count' in df_transformed.columns:
        df_transformed['star_fork_ratio'] = df_transformed.apply(
            lambda row: row['stargazers_count'] / row['fork_count'] if row['fork_count'] > 0 else row['stargazers_count'], axis=1
        )
    
    #  4.5. Kiểm tra ràng buộc NULL
    df_transformed.dropna(subset=REQUIRED_COLUMNS, inplace=True)

    logging.info(f'Hoàn tất chuyển đổi {len(df_transformed)} bản ghi.')

    # 5. Lưu trữ dữ liệu đã transform vào file CSV
    temp_dir = "/opt/airflow/temp_data"
    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    transformed_file_path = os.path.join(temp_dir, f"github_repos_transformed_{timestamp}.csv")

    df_transformed.to_csv(transformed_file_path, index=False, encoding='utf-8')
    logging.info(f"Dữ liệu chuyển đổi được lưu trữ tại: {transformed_file_path}")

    return transformed_file_path

    # 6. Lưu đường dẫn file CSV vào Xcom
   #ti.xcom_push(key='transformed_data_path', value=transformed_file_path)