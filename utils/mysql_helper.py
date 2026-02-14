"""MySQL 工具函数：连接、读表、列出表等。"""

import logging
from typing import Optional

import pymysql
import pandas as pd

from config import settings

logger = logging.getLogger(__name__)


def get_mysql_connection() -> pymysql.connections.Connection:
    """获取 MySQL 连接"""
    conn = pymysql.connect(
        host=settings.mysql_host,
        port=settings.mysql_port,
        user=settings.mysql_user,
        password=settings.mysql_password,
        database=settings.mysql_db,
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
    )
    logger.info("已连接 MySQL: %s:%s/%s", settings.mysql_host, settings.mysql_port, settings.mysql_db)
    return conn


def read_mysql_table(table_name: str, sql: Optional[str] = None) -> pd.DataFrame:
    """
    从 MySQL 读取一张表，返回 DataFrame。

    Args:
        table_name: 表名（仅用于日志和默认 SQL）
        sql: 自定义 SQL，如果不传则默认 SELECT * FROM table_name
    """
    conn = get_mysql_connection()
    try:
        # 查看行数
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
            row_count = cur.fetchone()["cnt"]
            logger.info("表 %s 共 %s 行", table_name, row_count)

        # 查看表结构
        with conn.cursor() as cur:
            cur.execute(f"DESCRIBE {table_name}")
            columns = cur.fetchall()
            logger.info("表结构:")
            for col in columns:
                logger.info(
                    "  %-30s %-20s %s",
                    col["Field"], col["Type"],
                    "NULL" if col["Null"] == "YES" else "NOT NULL",
                )

        # 读取数据
        query = sql or f"SELECT * FROM {table_name}"
        logger.info("执行 SQL: %s", query)
        df = pd.read_sql(query, conn)
        logger.info("读取完成, 共 %s 行 %s 列", len(df), len(df.columns))
        return df
    finally:
        conn.close()


def list_mysql_tables() -> list[str]:
    """返回当前数据库的所有表名列表"""
    conn = get_mysql_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = %s",
                (settings.mysql_db,),
            )
            rows = cur.fetchall()
        return sorted([row["table_name"] for row in rows])
    finally:
        conn.close()


def preprocess_for_bq(df: pd.DataFrame) -> pd.DataFrame:
    """预处理 DataFrame，使其兼容 BigQuery 类型"""
    df = df.copy()
    for col in df.columns:
        # bytes → str
        if df[col].dtype == object:
            df[col] = df[col].apply(lambda x: x.decode("utf-8") if isinstance(x, bytes) else x)
        # timedelta → str (MySQL TIME 类型)
        if df[col].dtype == "timedelta64[ns]":
            df[col] = df[col].astype(str)
    return df
