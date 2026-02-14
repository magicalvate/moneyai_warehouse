"""BigQuery 工具函数：连接、查询、上传、读表等。"""

import logging
from typing import Optional

import pandas as pd
from google.cloud import bigquery

from config import settings

logger = logging.getLogger(__name__)


def get_bq_client() -> bigquery.Client:
    """获取 BigQuery 客户端"""
    client = bigquery.Client(
        project=settings.bq_project,
        location=settings.bq_location,
    )
    logger.info("已连接 BigQuery: project=%s, location=%s", client.project, client.location)
    return client


def ensure_dataset(client: bigquery.Client, dataset_name: str) -> str:
    """确保 dataset 存在，返回完整 dataset_id"""
    dataset_id = f"{client.project}.{dataset_name}"
    try:
        client.get_dataset(dataset_id)
        logger.info("数据集已存在: %s", dataset_id)
    except Exception:
        dataset = bigquery.Dataset(dataset_id)
        dataset.location = client.location
        client.create_dataset(dataset)
        logger.info("创建数据集: %s", dataset_id)
    return dataset_id


def query_bq(sql: str) -> pd.DataFrame:
    """执行任意 BigQuery SQL，返回 DataFrame"""
    client = get_bq_client()
    logger.info("执行 BigQuery SQL:\n%s", sql)
    job = client.query(sql)
    df = job.result().to_dataframe()
    logger.info("查询完成, 共 %s 行 %s 列", len(df), len(df.columns))
    return df


def read_bq_table(
    table_name: str,
    dataset: Optional[str] = None,
    limit: Optional[int] = None,
    where: Optional[str] = None,
    columns: Optional[list[str]] = None,
) -> pd.DataFrame:
    """
    从 BigQuery 读取指定表，返回 DataFrame。

    Args:
        table_name: 表名，例如 "trade_pay_order"
        dataset: 数据集名称，默认使用 BQ_DATASET 环境变量 (ods)
        limit: 限制返回行数
        where: WHERE 条件，例如 "status = 'paid'"
        columns: 指定列名列表，默认 SELECT *
    """
    client = get_bq_client()
    ds = dataset or settings.bq_ods_dataset
    table_id = f"`{client.project}.{ds}.{table_name}`"

    cols = ", ".join(columns) if columns else "*"
    sql = f"SELECT {cols} FROM {table_id}"
    if where:
        sql += f" WHERE {where}"
    if limit:
        sql += f" LIMIT {limit}"

    logger.info("从 BigQuery 读取表: %s", table_id)
    job = client.query(sql)
    df = job.result().to_dataframe()
    logger.info("读取完成, 共 %s 行 %s 列", len(df), len(df.columns))
    return df


def upload_to_bq(
    df: pd.DataFrame,
    table_name: str,
    dataset: Optional[str] = None,
    write_disposition: str = "WRITE_TRUNCATE",
) -> str:
    """
    将 DataFrame 上传到 BigQuery。

    Args:
        df: 要上传的数据
        table_name: 目标表名
        dataset: 数据集名称，默认使用 ods
        write_disposition: 写入模式 WRITE_TRUNCATE(覆盖) / WRITE_APPEND(追加)

    Returns:
        完整的 table_id
    """
    client = get_bq_client()
    ds = dataset or settings.bq_ods_dataset
    dataset_id = ensure_dataset(client, ds)
    table_id = f"{dataset_id}.{table_name}"

    logger.info("开始上传到 BigQuery: %s (%s 行)", table_id, len(df))
    job_config = bigquery.LoadJobConfig(
        write_disposition=write_disposition,
        autodetect=True,
    )
    job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
    job.result()

    dest_table = client.get_table(table_id)
    logger.info("上传完成! BigQuery 表 %s 现在有 %s 行", table_id, dest_table.num_rows)
    return table_id
