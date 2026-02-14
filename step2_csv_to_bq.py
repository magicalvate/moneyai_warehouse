"""Step 2: 读取本地 CSV + schema 元数据，直接上传到 BigQuery（不走 pandas/pyarrow）。"""

import json
import logging
import os
import re
import sys
from pathlib import Path

from google.cloud import bigquery

from config import settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

DATA_DIR = Path(os.getenv("DATA_DIR", "data"))
TABLE_NAME = os.getenv("SYNC_TABLE", "trade_pay_order")


def mysql_type_to_bq(mysql_type: str) -> str:
    t = mysql_type.lower().strip()

    if re.match(r"tinyint\(1\)", t):
        return "BOOLEAN"
    if re.match(r"(tiny|small|medium)?int", t) or "bigint" in t:
        return "INTEGER"

    m = re.match(r"(decimal|numeric)\((\d+),\s*(\d+)\)", t)
    if m:
        precision = int(m.group(2))
        scale = int(m.group(3))
        if precision > 38 or scale > 9:
            return "BIGNUMERIC"
        return "NUMERIC"
    if "decimal" in t or "numeric" in t:
        return "NUMERIC"

    if "float" in t or "double" in t:
        return "FLOAT64"
    if t == "date":
        return "DATE"
    if t == "time":
        return "TIME"
    if "datetime" in t:
        return "DATETIME"
    if "timestamp" in t:
        return "TIMESTAMP"
    if t == "year":
        return "INTEGER"
    if any(k in t for k in ["char", "varchar", "text", "tinytext", "mediumtext", "longtext", "enum", "set"]):
        return "STRING"
    if any(k in t for k in ["blob", "binary", "varbinary"]):
        return "BYTES"
    if t == "json":
        return "JSON"
    return "STRING"


def build_bq_schema(mysql_schema: list[dict]) -> list[bigquery.SchemaField]:
    bq_schema = []
    for col in mysql_schema:
        bq_type = mysql_type_to_bq(col["mysql_type"])
        mode = "NULLABLE" if col.get("nullable", True) else "REQUIRED"
        description = col.get("description")
        field = bigquery.SchemaField(col["name"], bq_type, mode=mode, description=description)
        bq_schema.append(field)
        logger.info("  %-30s %-24s -> %-12s %s", col["name"], col["mysql_type"], bq_type, mode)
    return bq_schema


def should_force_update_desc() -> bool:
    return os.getenv("FORCE_UPDATE_BQ_DESCRIPTION", "").strip().lower() in {"1", "true", "yes", "y", "on"}


def sync_bq_field_descriptions(
    client: bigquery.Client,
    table_id: str,
    mysql_schema: list[dict],
    *,
    force_update: bool = False,
) -> None:
    local_desc_map = {
        col["name"]: (col.get("description") or "").strip()
        for col in mysql_schema
        if (col.get("description") or "").strip()
    }
    if not local_desc_map:
        logger.info("本地 schema 未提供字段描述，跳过 BigQuery 描述同步")
        return

    table = client.get_table(table_id)
    updated = 0
    new_schema: list[bigquery.SchemaField] = []
    for field in table.schema:
        local_desc = local_desc_map.get(field.name)
        if not local_desc:
            new_schema.append(field)
            continue

        current_desc = (field.description or "").strip()
        should_update = force_update or (not current_desc)
        if not should_update:
            new_schema.append(field)
            continue

        api = field.to_api_repr()
        api["description"] = local_desc
        new_schema.append(bigquery.SchemaField.from_api_repr(api))
        if current_desc != local_desc:
            updated += 1

    if updated == 0:
        logger.info("BigQuery 字段描述无需更新（force_update=%s）", force_update)
        return

    table.schema = new_schema
    client.update_table(table, ["schema"])
    logger.info("BigQuery 字段描述已更新: %s 个字段（force_update=%s）", updated, force_update)


def upload_csv_to_bq(
    csv_path: Path,
    table_name: str,
    bq_schema: list[bigquery.SchemaField],
    mysql_schema: list[dict],
) -> str:
    project = settings.bq_project
    if not project:
        logger.error("请先设置 BQ_PROJECT 环境变量")
        sys.exit(1)

    client = bigquery.Client(project=project, location=settings.bq_location)
    dataset_id = f"{project}.{settings.bq_ods_dataset}"

    dataset = bigquery.Dataset(dataset_id)
    dataset.location = settings.bq_location
    client.create_dataset(dataset, exists_ok=True)
    logger.info("已确认数据集存在: %s", dataset_id)

    table_id = f"{dataset_id}.{table_name}"
    logger.info("开始上传 CSV 到 BigQuery: %s", table_id)

    job_config = bigquery.LoadJobConfig(
        schema=bq_schema,
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        field_delimiter=",",
        quote_character='"',
        allow_quoted_newlines=True,
        encoding="UTF-8",
    )

    with csv_path.open("rb") as f:
        job = client.load_table_from_file(f, table_id, job_config=job_config)
    job.result()

    sync_bq_field_descriptions(
        client,
        table_id,
        mysql_schema,
        force_update=should_force_update_desc(),
    )

    table = client.get_table(table_id)
    logger.info("上传完成! 表 %s 当前行数: %s", table_id, table.num_rows)
    return table_id


def main() -> None:
    csv_path = DATA_DIR / f"{TABLE_NAME}.csv"
    schema_path = DATA_DIR / f"{TABLE_NAME}_schema.json"

    if not csv_path.exists():
        logger.error("CSV 文件不存在: %s", csv_path)
        logger.error("请先运行: python step1_mysql_to_csv.py")
        sys.exit(1)
    if not schema_path.exists():
        logger.error("schema 文件不存在: %s", schema_path)
        logger.error("请先运行: python step1_mysql_to_csv.py")
        sys.exit(1)

    logger.info("=" * 60)
    logger.info("Step 2: 本地 CSV -> BigQuery ods.%s（不走 pyarrow）", TABLE_NAME)
    logger.info("=" * 60)

    mysql_schema = json.loads(schema_path.read_text(encoding="utf-8"))
    logger.info("加载 schema: %s 列", len(mysql_schema))
    bq_schema = build_bq_schema(mysql_schema)

    upload_csv_to_bq(csv_path, TABLE_NAME, bq_schema, mysql_schema)

    csv_path.unlink()
    logger.info("已删除 CSV 缓存: %s", csv_path)
    logger.info("保留 schema 文件: %s", schema_path)

    logger.info("=" * 60)
    logger.info("Step 2 完成! 数据已上传到 BigQuery")
    logger.info("=" * 60)


if __name__ == "__main__":
    main()
