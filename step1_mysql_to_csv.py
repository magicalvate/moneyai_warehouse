"""Step 1: 从 MySQL 导出 trade_pay_order 到本地 CSV + schema 元数据。"""

import csv
import json
import logging
import os
from datetime import date, datetime, time
from pathlib import Path
from typing import Any

import pymysql

from config import settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

DATA_DIR = Path(os.getenv("DATA_DIR", "data"))
TABLE_NAME = os.getenv("SYNC_TABLE", "trade_pay_order")


def get_mysql_schema(conn: pymysql.connections.Connection, table_name: str) -> list[dict]:
    with conn.cursor(pymysql.cursors.DictCursor) as cur:
        cur.execute(f"DESCRIBE {table_name}")
        rows = cur.fetchall()
    return [
        {
            "name": col["Field"],
            "mysql_type": col["Type"],
            "nullable": col["Null"] == "YES",
            "key": col["Key"],
            "default": col["Default"],
        }
        for col in rows
    ]


def merge_schema(existing_schema: list[dict], latest_schema: list[dict]) -> tuple[list[dict], bool]:
    """合并 schema：更新结构字段，保留 description 等人工补充字段。"""
    existing_map = {col["name"]: col for col in existing_schema}
    updated = False
    merged = []

    for col in latest_schema:
        if col["name"] in existing_map:
            old = existing_map[col["name"]]
            changed = (
                old.get("mysql_type") != col["mysql_type"]
                or old.get("nullable") != col["nullable"]
                or old.get("key") != col["key"]
                or old.get("default") != col["default"]
            )
            if changed:
                logger.info("列 %s 结构变更: %s -> %s", col["name"], old.get("mysql_type"), col["mysql_type"])
                updated = True
            merged.append({**old, **col})
        else:
            logger.info("新增列: %s (%s)", col["name"], col["mysql_type"])
            merged.append(col)
            updated = True

    latest_names = {col["name"] for col in latest_schema}
    for old in existing_schema:
        if old["name"] not in latest_names:
            logger.info("列已删除: %s", old["name"])
            updated = True

    return merged, updated


def format_cell(value: Any) -> str:
    """将 MySQL 原始值转成 CSV 文本，确保不丢精度。"""
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, date):
        return value.strftime("%Y-%m-%d")
    if isinstance(value, time):
        return value.strftime("%H:%M:%S")
    return str(value)


def export_mysql_to_csv(conn: pymysql.connections.Connection, table_name: str, csv_path: Path) -> int:
    """流式导出 MySQL 到 CSV，避免 pandas/pyarrow 导致的 decimal 精度问题。"""
    with conn.cursor() as cur, csv_path.open("w", encoding="utf-8-sig", newline="") as f:
        cur.execute(f"SELECT * FROM {table_name}")
        columns = [d[0] for d in cur.description]
        writer = csv.writer(f)
        writer.writerow(columns)

        total_rows = 0
        while True:
            rows = cur.fetchmany(5000)
            if not rows:
                break
            for row in rows:
                writer.writerow([format_cell(v) for v in row])
            total_rows += len(rows)
            if total_rows % 50000 == 0:
                logger.info("已导出 %s 行...", total_rows)
    return total_rows


def main() -> None:
    logger.info("=" * 60)
    logger.info("Step 1: MySQL %s -> 本地 CSV + schema", TABLE_NAME)
    logger.info("=" * 60)

    DATA_DIR.mkdir(exist_ok=True)
    csv_path = DATA_DIR / f"{TABLE_NAME}.csv"
    schema_path = DATA_DIR / f"{TABLE_NAME}_schema.json"

    conn = pymysql.connect(
        host=settings.mysql_host,
        port=settings.mysql_port,
        user=settings.mysql_user,
        password=settings.mysql_password,
        database=settings.mysql_db,
        charset="utf8mb4",
        connect_timeout=30,
    )

    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {TABLE_NAME}")
            row_count = cur.fetchone()[0]
            logger.info("表 %s 共 %s 行", TABLE_NAME, row_count)

        latest_schema = get_mysql_schema(conn, TABLE_NAME)
        logger.info("表结构列数: %s", len(latest_schema))

        exported = export_mysql_to_csv(conn, TABLE_NAME, csv_path)
        logger.info("CSV 导出完成: %s (共 %s 行)", csv_path, exported)
    finally:
        conn.close()

    if schema_path.exists():
        existing_schema = json.loads(schema_path.read_text(encoding="utf-8"))
        merged_schema, changed = merge_schema(existing_schema, latest_schema)
        if changed:
            schema_path.write_text(json.dumps(merged_schema, ensure_ascii=False, indent=2), encoding="utf-8")
            logger.info("schema 已更新: %s", schema_path)
        else:
            logger.info("schema 无变化，保留现有文件: %s", schema_path)
    else:
        schema_path.write_text(json.dumps(latest_schema, ensure_ascii=False, indent=2), encoding="utf-8")
        logger.info("已生成 schema: %s", schema_path)

    logger.info("=" * 60)
    logger.info("Step 1 完成! 下一步运行: python step2_csv_to_bq.py")
    logger.info("=" * 60)


if __name__ == "__main__":
    main()
