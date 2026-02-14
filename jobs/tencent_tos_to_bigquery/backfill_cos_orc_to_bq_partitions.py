"""按日期范围将 COS ORC 分区回灌到 BigQuery 分区表。

特点：
- 日期范围回灌（默认：当年1月1日 -> 昨天）
- 每天一个分区（event_date），可重复执行（默认先删再写）
- 单日聚合成一次 load job，避免过多 table update rate limit
"""

from __future__ import annotations

import argparse
import json
import os
import tempfile
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse

import boto3
from botocore.config import Config
from dotenv import load_dotenv
from google.cloud import bigquery
import pandas as pd
import pyarrow.orc as orc

load_dotenv()


def parse_uri(uri: str) -> tuple[str, str]:
    p = urlparse(uri)
    if p.scheme not in {"cos", "tos", "s3"}:
        raise ValueError("仅支持 cos:// / tos:// / s3://")
    return p.netloc, p.path.lstrip("/")


def date_range(start_d: date, end_d: date):
    cur = start_d
    while cur <= end_d:
        yield cur
        cur += timedelta(days=1)


def create_store_client():
    endpoint = os.getenv("COS_ENDPOINT") or os.getenv("TOS_ENDPOINT")
    ak = os.getenv("COS_SECRET_ID") or os.getenv("COS_ACCESS_KEY") or os.getenv("TOS_ACCESS_KEY")
    sk = os.getenv("COS_SECRET_KEY") or os.getenv("TOS_SECRET_KEY")
    region = os.getenv("COS_REGION") or os.getenv("TOS_REGION", "auto")
    if not endpoint or not ak or not sk:
        raise RuntimeError("缺少 COS/TOS 凭证")
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=ak,
        aws_secret_access_key=sk,
        region_name=region,
        config=Config(signature_version="s3v4", s3={"addressing_style": "virtual"}),
    )


def list_keys(client, bucket: str, prefix: str) -> list[str]:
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
    return keys


def read_day_df(client, bucket: str, keys: list[str], dt_value: date) -> pd.DataFrame:
    dfs: list[pd.DataFrame] = []
    with tempfile.TemporaryDirectory(prefix=f"backfill_{dt_value}_") as td:
        tmp = Path(td)
        for key in keys:
            fp = tmp / Path(key).name
            client.download_file(bucket, key, str(fp))
            try:
                table = orc.ORCFile(str(fp)).read()
            except Exception:
                continue
            if table.num_rows == 0:
                continue
            dfs.append(table.to_pandas())
    if not dfs:
        return pd.DataFrame()

    df = pd.concat(dfs, ignore_index=True)
    # 显式分区列：按 COS 分区日期落 event_date，方便后续留存按天口径
    df["event_date"] = pd.to_datetime(str(dt_value)).date()

    # 避免 pyarrow 对 object 列推断失败
    for c in df.columns:
        if c == "event_date":
            continue
        if str(df[c].dtype) == "object":
            df[c] = df[c].astype("string")
    df["event_date"] = pd.to_datetime(df["event_date"], errors="coerce").dt.date
    return df


def apply_descriptions(client: bigquery.Client, table_id: str, dict_path: Path) -> None:
    if not dict_path.exists():
        print(f"[WARN] dict not found, skip descriptions: {dict_path}")
        return
    mapping = {x["name"]: x.get("description", "") for x in json.loads(dict_path.read_text(encoding="utf-8"))}
    table = client.get_table(table_id)
    changed = 0
    new_schema = []
    for f in table.schema:
        desc = mapping.get(f.name, f.description)
        api = f.to_api_repr()
        api["description"] = desc
        new_schema.append(bigquery.SchemaField.from_api_repr(api))
        changed += int(desc != f.description)
    table.schema = new_schema
    client.update_table(table, ["schema"])
    print(f"[INFO] description updated fields={changed}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source-uri-prefix", required=True)
    parser.add_argument("--bq-table", default="user_trace_ai_inc")
    parser.add_argument("--bq-dataset", default=os.getenv("BQ_DATASET", "ods"))
    parser.add_argument("--start-date", default=None, help="yyyy-mm-dd，默认当年1月1日")
    parser.add_argument("--end-date", default=None, help="yyyy-mm-dd，默认昨天")
    parser.add_argument("--dict-path", default="jobs/tencent_tos_to_bigquery/user_trace_ai_field_dictionary.json")
    parser.add_argument("--replace-partition", dest="replace_partition", action="store_true", help="先删再写当日分区")
    parser.add_argument("--no-replace-partition", dest="replace_partition", action="store_false", help="仅追加，不删除分区")
    parser.set_defaults(replace_partition=True)
    args = parser.parse_args()

    project = os.getenv("BQ_PROJECT")
    if not project:
        raise RuntimeError("请先设置 BQ_PROJECT")
    location = os.getenv("BQ_LOCATION", "US")

    today_sh = (datetime.utcnow() + timedelta(hours=8)).date()
    start_d = date(today_sh.year, 1, 1) if not args.start_date else datetime.strptime(args.start_date, "%Y-%m-%d").date()
    end_d = (today_sh - timedelta(days=1)) if not args.end_date else datetime.strptime(args.end_date, "%Y-%m-%d").date()
    if start_d > end_d:
        raise ValueError("start-date 不能晚于 end-date")

    bucket, base_prefix = parse_uri(args.source_uri_prefix)
    client = create_store_client()
    bq = bigquery.Client(project=project, location=location)

    dataset_id = f"{project}.{args.bq_dataset}"
    bq.create_dataset(bigquery.Dataset(dataset_id), exists_ok=True)
    table_id = f"{dataset_id}.{args.bq_table}"

    total_rows = 0
    total_days = 0
    t0 = time.perf_counter()

    for d in date_range(start_d, end_d):
        dt = d.isoformat()
        prefix = base_prefix.rstrip("/") + f"/dt={dt}/"
        keys = list_keys(client, bucket, prefix)
        print(f"[DAY] {dt} keys={len(keys)}")
        if not keys:
            continue

        df = read_day_df(client, bucket, keys, d)
        if df.empty:
            print(f"[DAY] {dt} no valid ORC rows")
            continue

        if args.replace_partition:
            bq.query(f"DELETE FROM `{table_id}` WHERE event_date = DATE '{dt}'").result()

        job_config = bigquery.LoadJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            autodetect=True,
            time_partitioning=bigquery.TimePartitioning(
                type_=bigquery.TimePartitioningType.DAY,
                field="event_date",
            ),
        )
        bq.load_table_from_dataframe(df, table_id, job_config=job_config).result()
        print(f"[DAY] {dt} loaded rows={len(df)}")
        total_rows += len(df)
        total_days += 1

    apply_descriptions(bq, table_id, Path(args.dict_path))

    elapsed = time.perf_counter() - t0
    table = bq.get_table(table_id)
    print(
        f"[DONE] table={table_id}, days_loaded={total_days}, rows_loaded={total_rows}, "
        f"table_rows={table.num_rows}, elapsed={elapsed:.2f}s"
    )


if __name__ == "__main__":
    main()
