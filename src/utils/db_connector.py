import os
from urllib.parse import quote_plus
from sqlalchemy import create_engine
from dotenv import load_dotenv

# Tải file .env từ thư mục gốc
load_dotenv()

def get_sql_server_engine():
    """
    Khởi tạo SQLAlchemy engine kết nối SQL Server qua ODBC Driver 17
    """
    server = os.getenv("SQL_SERVER_HOST", "localhost")
    port = os.getenv("SQL_SERVER_PORT", "1433")
    database = os.getenv("DW_POSTGRES_DB", "ecommerce_dw")
    
    # Lấy tài khoản sa (ưu tiên lấy biến môi trường, mặc định là sa)
    user = os.getenv("SQL_SERVER_USER") or os.getenv("DW_POSTGRES_USER") or "sa"
    password = os.getenv("SQL_SERVER_PASSWORD") or os.getenv("DW_POSTGRES_PASSWORD") or "YourStrong@Passw0rd"
    driver = os.getenv("SQL_SERVER_DRIVER", "ODBC Driver 17 for SQL Server")

    # Tạo chuỗi kết nối tường minh
    connection_string = (
        f"DRIVER={{{driver}}};"
        f"SERVER={server},{port};"
        f"DATABASE={database};"
        f"UID={user};"
        f"PWD={password};"
        f"TrustServerCertificate=yes;"
    )

    params = quote_plus(connection_string)
    engine = create_engine(
        f"mssql+pyodbc:///?odbc_connect={params}",
        fast_executemany=True
    )
    return engine