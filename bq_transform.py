import logging
from pathlib import Path
from typing import Optional

from google.cloud import bigquery

from config import settings


logger = logging.getLogger(__name__)


def run_transform(
    staging_table_id: str,
    target_table_id: Optional[str] = None,
    sql_path: Optional[str] = None,
) -> str:
    client = bigquery.Client(project=settings.bq_project, location=settings.bq_location)

    target_table_id = target_table_id or f"{client.project}.{settings.bq_target_dataset}.{settings.bq_target_table}"
    sql_path = sql_path or settings.bq_transform_sql_path

    sql_template = Path(sql_path).read_text(encoding="utf-8")
    sql = sql_template.format(staging_table=staging_table_id, target_table=target_table_id)

    logger.info("执行离线 SQL 分析并落表: %s", target_table_id)
    job = client.query(sql)
    job.result()
    return target_table_id

