from github import Github 
import json
import logging 
import os
import datetime 

# Cấu hình Logging 
logging.basicConfig(level=logging.INFO)

# 1. Import cấu hình từ settings.py
try:
    from config import settings
except ImportError:
    logging.error("Không thể import settings.py. Vui lòng kiểm tra lại cấu trúc thư mục.")
    # Dùng giá trị thay thế
    class MockSettings:
        GITHUB_TOKEN = os.getenv("GITHUB_TOKEN", "YOUR_FALLBACK_TOKEN")
        DEFAULT_SEACRH_QUERIES = ['data engineer language:python']
    settings = MockSettings()

# 2. Định nghĩa hàm chính cho Airflow
def fetch_and_save_repos(**kwargs):
    """
    Hàm chính dược dùng để thu thập dữ liệu từ Github và lưu trữ vào file JSON tạm thời.
    """

    # Sử dụng 'ti' (Task Instance) từ kwargs
    ti = kwargs.get('ti')

    # Lưu trữ dữ liệu vào folder tạm thời
    temp_dir = os.path.join(os.getcwd(), 'temp_data')

    # Tạo folder nếu chưa có
    os.makedirs(temp_dir, exist_ok=True)

    # Tên file sử dụng timestamp để đảm bảo tính duy nhất
    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    temp_file_path = os.path.join(temp_dir, f"github_repos_{timestamp}.json")

    if settings.GITHUB_TOKEN is None or settings.GITHUB_TOKEN == "YOUR_FALLBACK_TOKEN":
        logging.error("Github token không được cấu hình. Dừng quá trình thu thập.")
        ti.xcom_push(key='raw_data_path', value="")
        return
    
    try:
        g = Github(settings.GITHUB_TOKEN)
        all_repositories = []

        for query in settings.DEFAULT_SEARCH_QUERIES:
            logging.info(f"Đang tìm kiếm repositories với truy vấn: '{query}'")
            repositories = g.search_repositories(query)

            count = 0
            for repo in repositories:
                repo_data = {
                    'id': repo.id,
                    'name': repo.name,
                    'owner_login': repo.owner.login,
                    'stargazers_count': repo.stargazers_count,
                    'fork_count': repo.forks_count,
                    'language': repo.language,
                    'created_at': repo.created_at.isoformat(),
                    'updated_at': repo.updated_at.isoformat(),
                    'description': repo.description,
                    'url': repo.html_url
                }
                all_repositories.append(repo_data)
                count += 1

                # Giới hạn tìm kiếm tối đa 100 kết quả cho 1 truy vấn
                if count >= 100:
                    break

            logging.info(f"Thu thập {count} repositories cho truy vấn '{query}'.")

        with open(temp_file_path, 'w', encoding='utf-8') as f:
            json.dump(all_repositories, f, ensure_ascii=False, indent=4)

        logging.info(f"Hoàn tất thu thập {len(all_repositories)} repositories.")
        logging.info(f"Dữ liệu thô được lưu tại: {temp_file_path}")

        return temp_file_path

    except Exception as e:
        logging.error(f"Lỗi xảy ra trong quá trình gọi Github API: {e}")
        return None 
        raise
