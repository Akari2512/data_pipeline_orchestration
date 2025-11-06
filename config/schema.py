# Định nghĩa schema dùng cho bước Transform
# Kiểu dữ liệu tương ứng với Pandas 
REPOISITORY_SCHEMA = {
    'id' : 'int',
    'name' : 'str',
    'owner_login' : 'str',
    'stargazers_count' : 'int',
    'fork_count' : 'int',
    'language' : 'object',
    'created_at' : 'datetime64[ns]',
    'updated_at' : 'datetim64[ns]',
    'description' : 'object',
    'url' : 'object',
    'star_fork_ratio' : 'float64'
}

# Định nghĩa schema dùng cho Loading
SQL_SCHEMA_DEFINITION = {
    'id' : 'BIGINT PRIMARY KEY',
    'name' : 'VARCHAR(255)',
    'owner_login' : 'VARCHAR(100)',
    'stargazers_count' : "INT",
    'fork_count' : 'INT',
    'language' : 'VARCHAR(50)',
    'created_at' : 'DATETIME',
    'updated_at' : 'DATETIME',
    'description' : 'TEXT',
    'url' : 'VARCHAR(255)',
    'star_fork_ratio' : 'FLOAT'
}

# Danh sách các cột bắt buộc không được NULL
REQUIRED_COLUMNS = ['id', 'name', 'owner_login', 'stargazers_count']