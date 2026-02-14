"""COS ORC -> BigQuery 增量样本同步（默认30条）并写入字段描述。"""

from __future__ import annotations

import argparse
import json
import os
import tempfile
import time
from pathlib import Path
from urllib.parse import urlparse

import boto3
from botocore.config import Config
from dotenv import load_dotenv
from google.cloud import bigquery
import pandas as pd
import pyarrow.orc as orc

load_dotenv()


def _build_s3_client():
    endpoint = os.getenv("COS_ENDPOINT") or os.getenv("TOS_ENDPOINT")
    access_key = os.getenv("COS_SECRET_ID") or os.getenv("COS_ACCESS_KEY") or os.getenv("TOS_ACCESS_KEY")
    secret_key = os.getenv("COS_SECRET_KEY") or os.getenv("TOS_SECRET_KEY")
    region = os.getenv("COS_REGION") or os.getenv("TOS_REGION", "auto")
    if not endpoint or not access_key or not secret_key:
        raise RuntimeError("缺少 COS/TOS 凭证")
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name=region,
        config=Config(signature_version="s3v4", s3={"addressing_style": "virtual"}),
    )


def _list_partition_keys(client, uri_prefix: str, dt: str) -> tuple[str, list[str], str]:
    parsed = urlparse(uri_prefix)
    if parsed.scheme not in {"cos", "tos", "s3"}:
        raise ValueError("仅支持 cos:// / tos:// / s3://")
    bucket = parsed.netloc
    prefix = parsed.path.lstrip("/").rstrip("/") + f"/dt={dt}/"

    keys: list[str] = []
    token = None
    while True:
        kwargs = {"Bucket": bucket, "Prefix": prefix, "MaxKeys": 1000}
        if token:
            kwargs["ContinuationToken"] = token
        resp = client.list_objects_v2(**kwargs)
        keys.extend([x["Key"] for x in resp.get("Contents", []) if not x["Key"].endswith("/")])
        if not resp.get("IsTruncated"):
            break
        token = resp.get("NextContinuationToken")
    return bucket, keys, prefix


def _sample_orc_to_df(client, bucket: str, keys: list[str], sample_rows: int) -> pd.DataFrame:
    dfs: list[pd.DataFrame] = []
    left = sample_rows
    with tempfile.TemporaryDirectory(prefix="sample_orc_") as tmp:
        tmp_dir = Path(tmp)
        for key in keys:
            if left <= 0:
                break
            local = tmp_dir / Path(key).name
            client.download_file(bucket, key, str(local))
            try:
                table = orc.ORCFile(str(local)).read()
            except Exception:
                continue
            if table.num_rows == 0:
                continue
            df = table.to_pandas().head(left)
            dfs.append(df)
            left -= len(df)
    if not dfs:
        raise RuntimeError("未读取到有效 ORC 数据")
    return pd.concat(dfs, ignore_index=True)


def _normalize_df(df: pd.DataFrame) -> pd.DataFrame:
    if "server_time" in df.columns:
        df["server_time"] = pd.to_datetime(df["server_time"], errors="coerce")
        df["event_date"] = df["server_time"].dt.date
    elif "server_time_day_ch" in df.columns:
        df["event_date"] = pd.to_datetime(df["server_time_day_ch"], errors="coerce").dt.date
    else:
        raise RuntimeError("缺少 server_time / server_time_day_ch，无法生成分区字段 event_date")

    # 保持分区字段类型正确，其他 object 列转为 string，减少类型推断失败
    for col in df.columns:
        if col not in {"event_date", "server_time"} and str(df[col].dtype) == "object":
            df[col] = df[col].astype("string")
    df["event_date"] = pd.to_datetime(df["event_date"], errors="coerce").dt.date
    return df


def _apply_descriptions(client: bigquery.Client, table_id: str, dict_path: Path) -> None:
    if not dict_path.exists():
        print(f"[WARN] 字段字典不存在，跳过描述写入: {dict_path}")
        return
    mapping = {x["name"]: x.get("description", "") for x in json.loads(dict_path.read_text(encoding="utf-8"))}
    table = client.get_table(table_id)
    changed = 0
    new_schema = []
    for f in table.schema:
        new_desc = mapping.get(f.name, f.description)
        api = f.to_api_repr()
        api["description"] = new_desc
        new_schema.append(bigquery.SchemaField.from_api_repr(api))
        changed += int(new_desc != f.description)
    table.schema = new_schema
    client.update_table(table, ["schema"])
    print(f"[INFO] schema description updated: {changed} fields")


def main() -> None:
    start = time.perf_counter()
    parser = argparse.ArgumentParser()
    parser.add_argument("--source-uri-prefix", required=True)
    parser.add_argument("--dt", required=True)
    parser.add_argument("--bq-table", required=True)
    parser.add_argument("--bq-dataset", default=os.getenv("BQ_DATASET", "ods"))
    parser.add_argument("--sample-rows", type=int, default=30)
    parser.add_argument("--dict-path", default="jobs/tencent_tos_to_bigquery/user_trace_ai_field_dictionary.json")
    args = parser.parse_args()

    project = os.getenv("BQ_PROJECT")
    if not project:
        raise RuntimeError("请先设置 BQ_PROJECT")
    location = os.getenv("BQ_LOCATION", "US")

    store = _build_s3_client()
    bucket, keys, prefix = _list_partition_keys(store, args.source_uri_prefix, args.dt)
    if not keys:
        raise RuntimeError(f"未找到分区文件: {args.source_uri_prefix.rstrip('/')}/dt={args.dt}/")
    print(f"[INFO] files={len(keys)} in {bucket}/{prefix}")

    df = _normalize_df(_sample_orc_to_df(store, bucket, keys, args.sample_rows))
    print(f"[INFO] sampled rows={len(df)}")

    client = bigquery.Client(project=project, location=location)
    dataset_id = f"{project}.{args.bq_dataset}"
    client.create_dataset(bigquery.Dataset(dataset_id), exists_ok=True)
    table_id = f"{dataset_id}.{args.bq_table}"

    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,  # 增量写入
        autodetect=True,
        time_partitioning=bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.DAY, field="event_date"),
    )
    client.load_table_from_dataframe(df, table_id, job_config=job_config).result()
    _apply_descriptions(client, table_id, Path(args.dict_path))

    total_rows = client.get_table(table_id).num_rows
    elapsed = time.perf_counter() - start
    print(f"[DONE] table={table_id}, uploaded={len(df)}, total_rows={total_rows}, elapsed={elapsed:.2f}s")


if __name__ == "__main__":
    main()
