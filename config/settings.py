import os
from dotenv import load_dotenv

load_dotenv()

DEFAULT_SEARCH_QUERIES = [
    "data engineer language:python stars:>100 created:>2023-01-01",
    "airflow OR spark OR kafka OR dbt language:python",
]

GITHUB_TOKEN = os.getenv("GITHUB_TOKEN")
GITHUB_API_URL = "https://api.github.com"
MAX_REPOS_PER_QUERY = 100

if GITHUB_TOKEN is None:
    print("WARNING: Github token not found. You may encounter rate limiting issues.")

MYSQL_HOST = os.getenv("MYSQL_HOST", "mysql_db")
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "github_data_warehouse")
MYSQL_USER = os.getenv("MYSQL_USER", "dockeruser")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD")
